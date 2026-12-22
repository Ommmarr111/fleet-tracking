using Fleet.Core.Domain;
using Npgsql;
using NpgsqlTypes;

namespace Fleet.Infrastructure.Postgres;

/// <summary>What an ETA is computed from. The position fields are null if the vehicle hasn't reported recently.</summary>
public sealed record EtaInputs(
    Trip Trip, DateTimeOffset? PositionAt, double? DistanceMeters, double? AverageSpeedKmh);

public sealed class TripStore(NpgsqlDataSource dataSource)
{
    private const string TripColumns =
        "t.id, t.vehicle_id, t.destination_geofence_id, t.status, t.started_at, t.initial_estimated_arrival_at, t.arrived_at";

    /// <summary>Returns null if the vehicle already has an active trip.</summary>
    public async Task<Trip?> CreateAsync(int vehicleId, long geofenceId, DateTimeOffset startedAt, CancellationToken ct)
    {
        await using var cmd = dataSource.CreateCommand($"""
            INSERT INTO trips AS t (vehicle_id, destination_geofence_id, started_at)
            VALUES (@vehicle, @geofence, @started)
            ON CONFLICT (vehicle_id) WHERE status = 'active' DO NOTHING
            RETURNING {TripColumns}
            """);
        cmd.Parameters.AddWithValue("vehicle", vehicleId);
        cmd.Parameters.AddWithValue("geofence", geofenceId);
        cmd.Parameters.AddWithValue("started", startedAt.UtcDateTime);
        return (await ReadTripsAsync(cmd, ct)).SingleOrDefault();
    }

    public async Task<Trip?> GetAsync(long id, CancellationToken ct)
    {
        await using var cmd = dataSource.CreateCommand($"SELECT {TripColumns} FROM trips t WHERE t.id = @id");
        cmd.Parameters.AddWithValue("id", id);
        return (await ReadTripsAsync(cmd, ct)).SingleOrDefault();
    }

    /// <summary>Newest first.</summary>
    public async Task<IReadOnlyList<Trip>> ListAsync(int limit, bool activeOnly, CancellationToken ct)
    {
        await using var cmd = dataSource.CreateCommand($"""
            SELECT {TripColumns} FROM trips t WHERE t.status = 'active' OR NOT @activeOnly ORDER BY t.id DESC LIMIT @limit
            """);
        cmd.Parameters.AddWithValue("activeOnly", activeOnly);
        cmd.Parameters.AddWithValue("limit", limit);
        return await ReadTripsAsync(cmd, ct);
    }

    /// <summary>Returns null if the trip doesn't exist or is no longer active.</summary>
    public async Task<Trip?> CancelAsync(long id, CancellationToken ct)
    {
        await using var cmd = dataSource.CreateCommand(
            $"UPDATE trips t SET status = 'cancelled' WHERE t.id = @id AND t.status = 'active' RETURNING {TripColumns}");
        cmd.Parameters.AddWithValue("id", id);
        return (await ReadTripsAsync(cmd, ct)).SingleOrDefault();
    }

    /// <summary>
    /// Latest position, average speed since <paramref name="since"/>, and distance to the edge of the destination
    /// (0 inside it), because entering the geofence is what counts as arriving.
    /// </summary>
    public async Task<EtaInputs?> GetEtaInputsAsync(long tripId, DateTimeOffset since, CancellationToken ct)
    {
        await using var cmd = dataSource.CreateCommand($"""
            SELECT {TripColumns}, latest.recorded_at, ST_Distance(g.area::geography, latest.location), recent.speed
            FROM trips t
            JOIN geofences g ON g.id = t.destination_geofence_id
            LEFT JOIN LATERAL (
                SELECT h.recorded_at, h.location FROM location_history h
                WHERE h.vehicle_id = t.vehicle_id AND h.recorded_at >= @since
                ORDER BY h.recorded_at DESC LIMIT 1) AS latest ON true
            LEFT JOIN LATERAL (
                SELECT avg(h.speed_kmh) AS speed FROM location_history h
                WHERE h.vehicle_id = t.vehicle_id AND h.recorded_at >= @since) AS recent ON true
            WHERE t.id = @id
            """);
        cmd.Parameters.AddWithValue("id", tripId);
        cmd.Parameters.AddWithValue("since", since.UtcDateTime);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct))
            return null;

        return new EtaInputs(ReadTrip(reader), ReadTime(reader, 7),
            reader.IsDBNull(8) ? null : reader.GetDouble(8),
            reader.IsDBNull(9) ? null : reader.GetDouble(9));
    }

    /// <summary>Only the first estimate sticks; later calls do nothing.</summary>
    public async Task SetInitialEstimateAsync(long tripId, DateTimeOffset estimatedArrival, CancellationToken ct)
    {
        await using var cmd = dataSource.CreateCommand("""
            UPDATE trips SET initial_estimated_arrival_at = @eta
            WHERE id = @id AND status = 'active' AND initial_estimated_arrival_at IS NULL
            """);
        cmd.Parameters.AddWithValue("id", tripId);
        cmd.Parameters.AddWithValue("eta", estimatedArrival.UtcDateTime);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// Completes every active trip that has one of these points inside its destination, using the earliest such
    /// point as arrival time. Safe to repeat and to run from several instances: a trip arrives only once.
    /// </summary>
    public async Task<IReadOnlyList<Trip>> MarkArrivalsAsync(IReadOnlyList<LocationPoint> points, CancellationToken ct)
    {
        if (points.Count == 0)
            return [];

        await using var cmd = dataSource.CreateCommand($"""
            WITH hits AS (
                SELECT a.id, min(p.recorded_at) AS arrived_at
                FROM unnest(@vehicles, @times, @lons, @lats) AS p (vehicle_id, recorded_at, lon, lat)
                JOIN trips a ON a.vehicle_id = p.vehicle_id AND a.status = 'active' AND p.recorded_at >= a.started_at
                JOIN geofences g ON g.id = a.destination_geofence_id
                WHERE ST_Contains(g.area, ST_SetSRID(ST_MakePoint(p.lon, p.lat), 4326))
                GROUP BY a.id)
            UPDATE trips t SET status = 'arrived', arrived_at = hits.arrived_at
            FROM hits
            WHERE t.id = hits.id AND t.status = 'active'
            RETURNING {TripColumns}
            """);
        // Runs on the history writer's loop, so it must not hold that up for long.
        cmd.CommandTimeout = 5;
        cmd.Parameters.AddWithValue("vehicles", NpgsqlDbType.Array | NpgsqlDbType.Integer,
            points.Select(p => p.VehicleId).ToArray());
        cmd.Parameters.AddWithValue("times", NpgsqlDbType.Array | NpgsqlDbType.TimestampTz,
            points.Select(p => p.RecordedAt.UtcDateTime).ToArray());
        cmd.Parameters.AddWithValue("lons", NpgsqlDbType.Array | NpgsqlDbType.Double,
            points.Select(p => p.Longitude).ToArray());
        cmd.Parameters.AddWithValue("lats", NpgsqlDbType.Array | NpgsqlDbType.Double,
            points.Select(p => p.Latitude).ToArray());
        return await ReadTripsAsync(cmd, ct);
    }

    private static async Task<List<Trip>> ReadTripsAsync(NpgsqlCommand cmd, CancellationToken ct)
    {
        var trips = new List<Trip>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
            trips.Add(ReadTrip(reader));
        return trips;
    }

    private static Trip ReadTrip(NpgsqlDataReader r) => new(r.GetInt64(0), r.GetInt32(1), r.GetInt64(2),
        r.GetString(3), r.GetFieldValue<DateTimeOffset>(4), ReadTime(r, 5), ReadTime(r, 6));

    private static DateTimeOffset? ReadTime(NpgsqlDataReader r, int ordinal) =>
        r.IsDBNull(ordinal) ? null : r.GetFieldValue<DateTimeOffset>(ordinal);
}
