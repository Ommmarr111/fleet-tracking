using Fleet.Core.Domain;
using Npgsql;

namespace Fleet.Infrastructure.Postgres;

/// <summary>
/// Spatial questions about the past. The time window prunes partitions and the GiST index narrows each remaining
/// one. "Who is nearby right now" is answered by Redis GEO instead.
/// </summary>
public sealed class SpatialHistoryQueries(NpgsqlDataSource dataSource)
{
    public async Task<IReadOnlyList<VehicleVisit>> VehiclesNearAsync(
        GeoCoordinate center, double radiusMeters, DateTimeOffset from, DateTimeOffset to, int limit,
        CancellationToken ct)
    {
        await using var cmd = dataSource.CreateCommand("""
            SELECT h.vehicle_id, min(h.recorded_at), max(h.recorded_at), count(*), min(ST_Distance(h.location, c.point))
            FROM (SELECT ST_SetSRID(ST_MakePoint(@lon, @lat), 4326)::geography AS point) AS c
            JOIN location_history h ON ST_DWithin(h.location, c.point, @radius)
            WHERE h.recorded_at >= @from AND h.recorded_at < @to
            GROUP BY h.vehicle_id
            ORDER BY 5, 1
            LIMIT @limit
            """);
        cmd.Parameters.AddWithValue("lat", center.Lat);
        cmd.Parameters.AddWithValue("lon", center.Lon);
        cmd.Parameters.AddWithValue("radius", radiusMeters);
        return await ReadAsync(cmd, from, to, limit, ct);
    }

    /// <summary>
    /// ST_Contains needs geometry but the index is on geography, so the index is used through an explicit
    /// bounding-box test (&amp;&amp;). Segmentizing first keeps that box true to the flat polygon: geography
    /// edges are great-circle arcs, which drift away from straight lat/lon edges when the edges are long.
    /// </summary>
    public async Task<IReadOnlyList<VehicleVisit>> VehiclesInGeofenceAsync(
        long geofenceId, DateTimeOffset from, DateTimeOffset to, int limit, CancellationToken ct)
    {
        await using var cmd = dataSource.CreateCommand("""
            SELECT h.vehicle_id, min(h.recorded_at), max(h.recorded_at), count(*), NULL::float8
            FROM geofences g
            JOIN location_history h ON h.location && ST_Segmentize(g.area, 0.05)::geography
                                   AND ST_Contains(g.area, h.location::geometry)
            WHERE g.id = @geofence AND h.recorded_at >= @from AND h.recorded_at < @to
            GROUP BY h.vehicle_id
            ORDER BY 2, 1
            LIMIT @limit
            """);
        cmd.Parameters.AddWithValue("geofence", geofenceId);
        return await ReadAsync(cmd, from, to, limit, ct);
    }

    private static async Task<IReadOnlyList<VehicleVisit>> ReadAsync(
        NpgsqlCommand cmd, DateTimeOffset from, DateTimeOffset to, int limit, CancellationToken ct)
    {
        cmd.Parameters.AddWithValue("from", from.UtcDateTime);
        cmd.Parameters.AddWithValue("to", to.UtcDateTime);
        cmd.Parameters.AddWithValue("limit", limit);

        var visits = new List<VehicleVisit>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            visits.Add(new VehicleVisit(reader.GetInt32(0), reader.GetFieldValue<DateTimeOffset>(1),
                reader.GetFieldValue<DateTimeOffset>(2), reader.GetInt64(3),
                reader.IsDBNull(4) ? null : reader.GetDouble(4)));
        }

        return visits;
    }
}
