using Fleet.Api.Realtime;
using Fleet.Core.Abstractions;
using Fleet.Core.Domain;
using Fleet.Core.Ingestion;
using Fleet.Infrastructure.Postgres;

namespace Fleet.Api.Spatial;

public sealed record CreateGeofenceRequest(string? Name, List<GeoCoordinate>? Polygon);

public static class SpatialEndpoints
{
    private const double MaxRadiusMeters = 50_000;
    private const int MaxResults = 500;
    private const int MaxVertices = 1000;
    private static readonly TimeSpan MaxHistoryWindow = TimeSpan.FromDays(7);

    public static IEndpointRouteBuilder MapSpatialEndpoints(this IEndpointRouteBuilder app)
    {
        // Right now: Redis GEO.
        app.MapGet("/api/v1/vehicles/nearby", async (
            double lat, double lon, double radiusMeters, int? limit, IHotStateStore hotState, TimeProvider time) =>
        {
            var errors = new Dictionary<string, string[]>();
            CheckCircle(errors, lat, lon, radiusMeters);
            CheckLimit(errors, limit);
            if (errors.Count > 0)
                return Results.ValidationProblem(errors);

            return Results.Ok(await hotState.GetNearbyAsync(new GeoCoordinate(lat, lon), radiusMeters,
                time.GetUtcNow() - FleetHub.ActiveWindow, limit ?? 100));
        });

        // The past: PostGIS.
        app.MapGet("/api/v1/history/nearby", async (
            double lat, double lon, double radiusMeters, DateTimeOffset from, DateTimeOffset to, int? limit,
            SpatialHistoryQueries history, CancellationToken ct) =>
        {
            var errors = new Dictionary<string, string[]>();
            CheckCircle(errors, lat, lon, radiusMeters);
            CheckWindow(errors, from, to);
            CheckLimit(errors, limit);
            if (errors.Count > 0)
                return Results.ValidationProblem(errors);

            return Results.Ok(await history.VehiclesNearAsync(
                new GeoCoordinate(lat, lon), radiusMeters, from, to, limit ?? 100, ct));
        });

        app.MapPost("/api/v1/geofences", async (
            CreateGeofenceRequest request, GeofenceStore geofences, CancellationToken ct) =>
        {
            var errors = new Dictionary<string, string[]>();
            if (string.IsNullOrWhiteSpace(request.Name) || request.Name.Length > 100)
                errors["name"] = ["name is required, at most 100 characters."];

            var vertices = request.Polygon ?? [];
            var polygon = vertices.Count <= MaxVertices && vertices.All(v => IsCoordinate(v.Lat, v.Lon))
                ? GeofenceStore.TryBuildPolygon(vertices)
                : null;
            if (polygon is null)
                errors["polygon"] =
                    [$"polygon must be a simple, non-self-intersecting ring of 3 to {MaxVertices} valid coordinates."];

            if (errors.Count > 0)
                return Results.ValidationProblem(errors);

            var geofence = await geofences.CreateAsync(request.Name!, polygon!, ct);
            return Results.Created($"/api/v1/geofences/{geofence.Id}", geofence);
        });

        app.MapGet("/api/v1/geofences", (GeofenceStore geofences, CancellationToken ct) =>
            geofences.ListAsync(100, ct));

        app.MapGet("/api/v1/geofences/{id:long}", async (long id, GeofenceStore geofences, CancellationToken ct) =>
            await geofences.GetAsync(id, ct) is { } geofence ? Results.Ok(geofence) : Results.NotFound());

        app.MapGet("/api/v1/geofences/{id:long}/history", async (
            long id, DateTimeOffset from, DateTimeOffset to, int? limit,
            GeofenceStore geofences, SpatialHistoryQueries history, CancellationToken ct) =>
        {
            var errors = new Dictionary<string, string[]>();
            CheckWindow(errors, from, to);
            CheckLimit(errors, limit);
            if (errors.Count > 0)
                return Results.ValidationProblem(errors);

            if (await geofences.GetAsync(id, ct) is null)
                return Results.NotFound();
            return Results.Ok(await history.VehiclesInGeofenceAsync(id, from, to, limit ?? 100, ct));
        });

        return app;
    }

    // Written so that NaN fails too.
    private static bool IsCoordinate(double lat, double lon) =>
        Math.Abs(lat) <= BatchValidator.MaxAbsLatitude && Math.Abs(lon) <= 180;

    private static void CheckCircle(Dictionary<string, string[]> errors, double lat, double lon, double radiusMeters)
    {
        if (!IsCoordinate(lat, lon))
            errors["location"] = [$"lat must be within ±{BatchValidator.MaxAbsLatitude} and lon within ±180."];
        if (!(radiusMeters > 0 && radiusMeters <= MaxRadiusMeters))
            errors["radiusMeters"] = [$"radiusMeters must be greater than 0 and at most {MaxRadiusMeters}."];
    }

    private static void CheckWindow(Dictionary<string, string[]> errors, DateTimeOffset from, DateTimeOffset to)
    {
        if (to <= from || to - from > MaxHistoryWindow)
            errors["to"] = [$"to must be after from, and the window at most {MaxHistoryWindow.TotalDays:0} days."];
    }

    private static void CheckLimit(Dictionary<string, string[]> errors, int? limit)
    {
        if (limit is < 1 or > MaxResults)
            errors["limit"] = [$"limit must be within 1..{MaxResults}."];
    }
}
