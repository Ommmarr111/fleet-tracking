using System.Net;
using System.Net.Http.Json;
using Fleet.Api.Trips;
using Fleet.Core.Domain;

namespace Fleet.Tests.Integration;

public sealed class TripTests(InfraFixture infra) : IAsyncDisposable
{
    private readonly TestApp _app = new(infra);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public ValueTask DisposeAsync() => _app.DisposeAsync();

    /// <summary>Roughly 1 km square around 50 N, 10 E.</summary>
    private static async Task<Geofence> CreateFenceAsync(HttpClient client)
    {
        var response = await client.PostAsJsonAsync("/api/v1/geofences", new
        {
            name = "depot",
            polygon = new[]
            {
                new { lat = 49.995, lon = 9.993 }, new { lat = 49.995, lon = 10.007 },
                new { lat = 50.005, lon = 10.007 }, new { lat = 50.005, lon = 9.993 },
            },
        }, Ct);
        response.EnsureSuccessStatusCode();
        return (await response.Content.ReadFromJsonAsync<Geofence>(Ct))!;
    }

    private async Task PingAsync(HttpClient client, int vehicleId, double lat, double speedKmh)
    {
        var batchId = Guid.NewGuid();
        var response = await TestApp.IngestAsync(client, batchId, vehicleId, DateTimeOffset.UtcNow, lat, 10.0, speedKmh, Ct);
        response.EnsureSuccessStatusCode();
        await TestApp.EventuallyAsync(async () => await infra.CountAsync(
            "SELECT count(*) FROM location_history WHERE batch_id = @b", ("b", batchId)) == 1, "the ping is stored", Ct);
    }

    private static Task<HttpResponseMessage> StartAsync(HttpClient client, int vehicleId, long fenceId) =>
        client.PostAsJsonAsync("/api/v1/trips", new { vehicleId, destinationGeofenceId = fenceId }, Ct);

    [Fact]
    public async Task Trip_gets_an_estimate_then_arrives_and_records_the_difference()
    {
        var client = _app.CreateClient();
        var counters = _app.CaptureCounters();
        var fence = await CreateFenceAsync(client);
        const int vehicle = 510_001;

        // About 11.1 km north of the fence's northern edge, averaging 60 km/h: roughly 11 minutes away.
        await PingAsync(client, vehicle, 50.105, 50);
        await PingAsync(client, vehicle, 50.105, 70);

        var started = await StartAsync(client, vehicle, fence.Id);
        Assert.Equal(HttpStatusCode.Created, started.StatusCode);
        var trip = (await started.Content.ReadFromJsonAsync<Trip>(Ct))!;
        Assert.NotNull(trip.InitialEstimatedArrivalAt);
        Assert.Equal(HttpStatusCode.Conflict, (await StartAsync(client, vehicle, fence.Id)).StatusCode);

        var url = $"/api/v1/trips/{trip.Id}";
        var eta = (await client.GetFromJsonAsync<TripEta>($"{url}/eta", Ct))!;
        Assert.Equal("en_route", eta.Status);
        Assert.Equal(60, eta.SpeedKmh!.Value, 3);
        Assert.InRange(eta.DistanceMeters!.Value, 11_000, 11_250);
        Assert.InRange((eta.EstimatedArrivalAt!.Value - eta.PositionAt!.Value).TotalMinutes, 11, 11.3);

        // Outside the fence: not an arrival. Inside: arrival.
        await PingAsync(client, vehicle, 50.0055, 60);
        Assert.Equal(TripStatus.Active, (await client.GetFromJsonAsync<Trip>(url, Ct))!.Status);
        await PingAsync(client, vehicle, 50.0, 20);

        Trip? arrived = null;
        await TestApp.EventuallyAsync(async () =>
            (arrived = await client.GetFromJsonAsync<Trip>(url, Ct))!.Status == TripStatus.Arrived, "the trip arrives", Ct);
        Assert.InRange(arrived!.EtaErrorSeconds!.Value, -12 * 60, -9 * 60); // the test drove about 11 minutes too fast

        // The cached estimate is dropped on arrival instead of lingering until its TTL.
        await TestApp.EventuallyAsync(async () =>
            (await client.GetFromJsonAsync<TripEta>($"{url}/eta", Ct))!.Status == "arrived", "the ETA shows arrival", Ct);
        Assert.Equal(1, counters("fleet.trips.arrived"));
    }

    [Fact]
    public async Task Eta_is_cached_and_a_stopped_vehicle_uses_the_speed_floor()
    {
        var client = _app.CreateClient();
        var fence = await CreateFenceAsync(client);
        const int vehicle = 510_002;
        await PingAsync(client, vehicle, 50.105, 0);
        var trip = (await (await StartAsync(client, vehicle, fence.Id)).Content.ReadFromJsonAsync<Trip>(Ct))!;

        var first = await client.GetFromJsonAsync<TripEta>($"/api/v1/trips/{trip.Id}/eta", Ct);
        Assert.Equal(5, first!.SpeedKmh);

        await PingAsync(client, vehicle, 50.05, 80);
        Assert.Equal(first, await client.GetFromJsonAsync<TripEta>($"/api/v1/trips/{trip.Id}/eta", Ct));

        var ttl = await infra.Redis.GetDatabase().KeyTimeToLiveAsync($"trip:{trip.Id}:eta");
        Assert.InRange(ttl!.Value.TotalSeconds, 0, 10);
    }

    [Fact]
    public async Task Vehicle_without_a_position_has_no_eta_and_a_cancelled_trip_frees_it()
    {
        var client = _app.CreateClient();
        var fence = await CreateFenceAsync(client);
        const int vehicle = 510_003;
        var trip = (await (await StartAsync(client, vehicle, fence.Id)).Content.ReadFromJsonAsync<Trip>(Ct))!;
        Assert.Null(trip.InitialEstimatedArrivalAt);

        var eta = await client.GetFromJsonAsync<TripEta>($"/api/v1/trips/{trip.Id}/eta", Ct);
        Assert.Equal("no_recent_position", eta!.Status);

        var cancelUrl = $"/api/v1/trips/{trip.Id}/cancel";
        Assert.Equal(HttpStatusCode.OK, (await client.PostAsync(cancelUrl, null, Ct)).StatusCode);
        Assert.Equal(HttpStatusCode.Conflict, (await client.PostAsync(cancelUrl, null, Ct)).StatusCode);
        Assert.Equal(HttpStatusCode.Created, (await StartAsync(client, vehicle, fence.Id)).StatusCode);

        Assert.Equal(HttpStatusCode.NotFound, (await client.GetAsync("/api/v1/trips/999999/eta", Ct)).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await StartAsync(client, 510_004, 999_999)).StatusCode);
    }
}
