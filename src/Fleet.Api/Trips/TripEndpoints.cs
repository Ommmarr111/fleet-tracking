using Fleet.Infrastructure.Postgres;

namespace Fleet.Api.Trips;

public sealed record StartTripRequest(int VehicleId, long DestinationGeofenceId);

public static class TripEndpoints
{
    public static IEndpointRouteBuilder MapTripEndpoints(this IEndpointRouteBuilder app)
    {
        var group = app.MapGroup("/api/v1/trips");

        group.MapPost("/", async (
            StartTripRequest request, GeofenceStore geofences, TripService trips, CancellationToken ct) =>
        {
            if (request.VehicleId <= 0)
                return Results.ValidationProblem(new Dictionary<string, string[]>
                    { ["vehicleId"] = ["vehicleId must be positive."] });

            if (await geofences.GetAsync(request.DestinationGeofenceId, ct) is null)
                return Results.ValidationProblem(new Dictionary<string, string[]>
                    { ["destinationGeofenceId"] = ["Geofence not found."] });

            var trip = await trips.StartAsync(request.VehicleId, request.DestinationGeofenceId, ct);
            return trip is null
                ? Results.Problem(statusCode: StatusCodes.Status409Conflict, title: "Vehicle already has an active trip")
                : Results.Created($"/api/v1/trips/{trip.Id}", trip);
        });

        group.MapGet("/", (TripStore trips, CancellationToken ct, bool activeOnly = false) =>
            trips.ListAsync(100, activeOnly, ct));

        group.MapGet("/{id:long}", async (long id, TripStore trips, CancellationToken ct) =>
            await trips.GetAsync(id, ct) is { } trip ? Results.Ok(trip) : Results.NotFound());

        group.MapGet("/{id:long}/eta", async (long id, TripService trips, CancellationToken ct) =>
            await trips.GetEtaAsync(id, ct) is { } eta ? Results.Ok(eta) : Results.NotFound());

        group.MapPost("/{id:long}/cancel", async (long id, TripStore store, TripService trips, CancellationToken ct) =>
        {
            if (await trips.CancelAsync(id, ct) is { } cancelled)
                return Results.Ok(cancelled);
            return await store.GetAsync(id, ct) is null
                ? Results.NotFound()
                : Results.Problem(statusCode: StatusCodes.Status409Conflict, title: "Trip is not active");
        });

        return app;
    }
}
