using System.Net;
using System.Net.Http.Json;
using Fleet.Core.Domain;
using Fleet.Infrastructure.Postgres;
using Fleet.Infrastructure.Redis;
using Microsoft.Extensions.Logging.Abstractions;

namespace Fleet.Tests.Integration;

public class SpatialTests(InfraFixture infra)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static LocationPoint Point(int id, DateTimeOffset at, double lat, double lon) => new(id, at, lat, lon, 40, 90);

    private async Task StoreAsync(params LocationPoint[] points) =>
        await new PostgresHistoryWriter(infra.DataSource)
            .WriteAsync([new IngestBatch(Guid.NewGuid(), DateTimeOffset.UtcNow, points)], Ct);

    [Fact]
    public async Task Live_nearby_is_sorted_limited_and_skips_silent_vehicles()
    {
        // Iceland: far away from the coordinates other tests use.
        var store = new RedisHotStateStore(infra.Redis);
        var now = DateTimeOffset.UtcNow;
        await store.UpsertLatestAsync(
        [
            Point(410_001, now, 64.000, -18.02),                   // ~975 m
            Point(410_002, now, 64.000, -18.01),                   // ~490 m
            Point(410_003, now, 64.000, -18.10),                   // ~4.9 km, outside
            Point(410_004, now.AddMinutes(-30), 64.000, -18.0),    // closest, but silent
        ]);
        var center = new GeoCoordinate(64, -18);
        var active = now.AddMinutes(-10);

        var both = await store.GetNearbyAsync(center, 2000, active, 10);
        Assert.Equal([410_002, 410_001], both.Select(v => v.Position.VehicleId));
        Assert.InRange(both[0].DistanceMeters, 470, 510);

        // The silent vehicle must not use up the limit.
        Assert.Equal(410_002, Assert.Single(await store.GetNearbyAsync(center, 2000, active, 1)).Position.VehicleId);

        // And it comes back as soon as it reports again.
        await store.UpsertLatestAsync([Point(410_004, now, 64.000, -18.0)]);
        Assert.Equal(410_004, (await store.GetNearbyAsync(center, 2000, active, 10))[0].Position.VehicleId);
    }

    [Fact]
    public async Task History_near_a_point_respects_radius_and_time_window()
    {
        var t = DateTimeOffset.UtcNow.AddHours(-5);
        await StoreAsync(
            Point(420_001, t, 65.000, -18.01), Point(420_001, t.AddMinutes(1), 65.000, -18.005), // both inside
            Point(420_002, t, 65.000, -18.10),                                                     // too far
            Point(420_003, t.AddHours(2), 65.000, -18.00));                                        // too late

        var visits = await new SpatialHistoryQueries(infra.DataSource).VehiclesNearAsync(
            new GeoCoordinate(65, -18), 1000, t.AddMinutes(-5), t.AddMinutes(5), 100, Ct);

        var visit = Assert.Single(visits);
        Assert.Equal((420_001, 2L), (visit.VehicleId, visit.Points));
        Assert.Equal(TimeSpan.FromMinutes(1), visit.LastSeen - visit.FirstSeen);
        Assert.InRange(visit.ClosestMeters!.Value, 225, 245);
    }

    [Fact]
    public async Task History_in_a_geofence_uses_the_exact_polygon_even_with_long_edges()
    {
        // An L shape 4 degrees wide. Its bounding box covers the notch, and its southern edge is long enough for
        // a great-circle arc to bulge well north of the 60th parallel.
        var area = GeofenceStore.TryBuildPolygon(
            [new(60, -30), new(60, -26), new(61, -26), new(61, -29), new(62, -29), new(62, -30)])!;
        var fence = await new GeofenceStore(infra.DataSource).CreateAsync("L", area, Ct);

        var t = DateTimeOffset.UtcNow.AddHours(-6);
        await StoreAsync(
            Point(430_001, t, 60.0005, -28),  // just above the middle of the southern edge: inside
            Point(430_002, t, 61.5, -27),     // in the notch: outside
            Point(430_003, t, 61.5, -29.5));  // in the upright part: inside

        var visits = await new SpatialHistoryQueries(infra.DataSource)
            .VehiclesInGeofenceAsync(fence.Id, t.AddMinutes(-1), t.AddMinutes(1), 100, Ct);

        Assert.Equal([430_001, 430_003], visits.Select(v => v.VehicleId));
    }

    [Fact]
    public async Task Endpoints_validate_input_and_round_trip_a_geofence()
    {
        await using var app = new TestApp(infra);
        var client = app.CreateClient();

        var bowtie = new { name = "bad", polygon = new[] { P(0, 0), P(1, 1), P(0, 1), P(1, 0) } };
        Assert.Equal(HttpStatusCode.BadRequest,
            (await client.PostAsJsonAsync("/api/v1/geofences", bowtie, Ct)).StatusCode);

        var created = await client.PostAsJsonAsync("/api/v1/geofences",
            new { name = "ok", polygon = new[] { P(0, 0), P(0, 1), P(1, 1) } }, Ct);
        Assert.Equal(HttpStatusCode.Created, created.StatusCode);
        var fence = await client.GetFromJsonAsync<Geofence>(created.Headers.Location, Ct);
        Assert.Equal(4, fence!.Polygon.Count); // the ring was closed

        Assert.Equal(HttpStatusCode.BadRequest,
            (await client.GetAsync("/api/v1/vehicles/nearby?lat=52&lon=13&radiusMeters=NaN", Ct)).StatusCode);
        Assert.Equal(HttpStatusCode.OK,
            (await client.GetAsync("/api/v1/vehicles/nearby?lat=52&lon=13&radiusMeters=500", Ct)).StatusCode);

        var to = Uri.EscapeDataString(DateTimeOffset.UtcNow.ToString("O"));
        var tooOld = Uri.EscapeDataString(DateTimeOffset.UtcNow.AddDays(-8).ToString("O"));
        var hourAgo = Uri.EscapeDataString(DateTimeOffset.UtcNow.AddHours(-1).ToString("O"));
        Assert.Equal(HttpStatusCode.BadRequest, (await client.GetAsync(
            $"/api/v1/history/nearby?lat=52&lon=13&radiusMeters=500&from={tooOld}&to={to}", Ct)).StatusCode);
        Assert.Equal(HttpStatusCode.OK, (await client.GetAsync(
            $"/api/v1/history/nearby?lat=52&lon=13&radiusMeters=500&from={hourAgo}&to={to}", Ct)).StatusCode);
        Assert.Equal(HttpStatusCode.OK, (await client.GetAsync(
            $"/api/v1/geofences/{fence.Id}/history?from={hourAgo}&to={to}", Ct)).StatusCode);

        static object P(double lat, double lon) => new { lat, lon };
    }
}
