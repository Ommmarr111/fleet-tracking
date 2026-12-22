using Fleet.Api.Telemetry;
using Fleet.Core.Domain;
using Fleet.Core.Eta;
using Fleet.Infrastructure.Postgres;
using Fleet.Infrastructure.Redis;
using Microsoft.Extensions.Options;

namespace Fleet.Api.Trips;

/// <param name="Status">en_route, no_recent_position, arrived or cancelled. Estimates are set only for en_route.</param>
public sealed record TripEta(
    long TripId,
    string Status,
    DateTimeOffset ComputedAt,
    DateTimeOffset? EstimatedArrivalAt = null,
    double? DistanceMeters = null,
    double? SpeedKmh = null,
    DateTimeOffset? PositionAt = null,
    DateTimeOffset? ArrivedAt = null);

public sealed class TripService(
    TripStore trips,
    RedisEtaCache cache,
    IOptions<EtaOptions> options,
    TimeProvider time,
    FleetMetrics metrics,
    ILogger<TripService> logger)
{
    private readonly EtaOptions _options = options.Value;

    /// <summary>
    /// Starts a trip and records the first estimate if the vehicle's position is known. Otherwise the first
    /// later ETA request records it. Returns null if the vehicle already has an active trip.
    /// </summary>
    public async Task<Trip?> StartAsync(int vehicleId, long geofenceId, CancellationToken ct)
    {
        var trip = await trips.CreateAsync(vehicleId, geofenceId, time.GetUtcNow(), ct);
        if (trip is null)
            return null;

        await GetEtaAsync(trip.Id, ct);
        return await trips.GetAsync(trip.Id, ct);
    }

    public async Task<Trip?> CancelAsync(long tripId, CancellationToken ct)
    {
        var trip = await trips.CancelAsync(tripId, ct);
        if (trip is not null)
            await cache.RemoveAsync(tripId);
        return trip;
    }

    /// <summary>Returns null if the trip doesn't exist.</summary>
    public async Task<TripEta?> GetEtaAsync(long tripId, CancellationToken ct)
    {
        if (await cache.GetAsync<TripEta>(tripId) is { } cached)
        {
            metrics.EtaRequest(cacheHit: true);
            return cached;
        }

        metrics.EtaRequest(cacheHit: false);
        var now = time.GetUtcNow();
        var inputs = await trips.GetEtaInputsAsync(tripId, now.AddMinutes(-_options.SpeedWindowMinutes), ct);
        if (inputs is null)
            return null;

        if (inputs.Trip.Status != TripStatus.Active)
            return new TripEta(tripId, inputs.Trip.Status, now, ArrivedAt: inputs.Trip.ArrivedAt);

        if (inputs is not { PositionAt: { } positionAt, DistanceMeters: { } distance })
            return new TripEta(tripId, "no_recent_position", now);

        var (duration, speed) = EtaCalculator.Estimate(
            distance, inputs.AverageSpeedKmh, _options.MinSpeedKmh, _options.DefaultSpeedKmh);

        // Counted from when the vehicle was at that position, but never in the past.
        var arrival = positionAt + duration;
        if (arrival < now)
            arrival = now;

        if (inputs.Trip.InitialEstimatedArrivalAt is null)
            await trips.SetInitialEstimateAsync(tripId, arrival, ct);

        var eta = new TripEta(tripId, "en_route", now, arrival, distance, speed, positionAt);
        await cache.SetAsync(tripId, eta, TimeSpan.FromSeconds(_options.CacheTtlSeconds));
        return eta;
    }

    /// <summary>
    /// Called after a history flush. Never throws: arrival tracking must not affect persistence. If a check is
    /// lost, the next ping inside the geofence completes the trip, slightly late.
    /// </summary>
    public async Task DetectArrivalsAsync(IReadOnlyList<LocationPoint> points)
    {
        try
        {
            foreach (var trip in await trips.MarkArrivalsAsync(points, CancellationToken.None))
            {
                metrics.TripArrived(trip.EtaErrorSeconds);
                logger.LogInformation("Trip {TripId} arrived at {ArrivedAt}, {Error} s off the first estimate",
                    trip.Id, trip.ArrivedAt, trip.EtaErrorSeconds);
                await cache.RemoveAsync(trip.Id);
            }
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Arrival detection failed for {Points} points", points.Count);
        }
    }
}
