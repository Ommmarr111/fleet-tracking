using Fleet.Core.Domain;
using NetTopologySuite;
using NetTopologySuite.Geometries;
using Npgsql;
using NpgsqlTypes;

namespace Fleet.Infrastructure.Postgres;

public sealed class GeofenceStore(NpgsqlDataSource dataSource)
{
    private static readonly GeometryFactory Wgs84 = NtsGeometryServices.Instance.CreateGeometryFactory(srid: 4326);

    /// <summary>Builds the polygon, closing the ring if needed. Returns null if it isn't a valid simple polygon.</summary>
    public static Polygon? TryBuildPolygon(IReadOnlyList<GeoCoordinate> vertices)
    {
        var ring = vertices.Select(v => new Coordinate(v.Lon, v.Lat)).ToList();
        if (ring.Count > 0 && !ring[0].Equals2D(ring[^1]))
            ring.Add(ring[0].Copy());
        if (ring.Count < 4)
            return null;

        var polygon = Wgs84.CreatePolygon(ring.ToArray());
        return polygon.IsValid && polygon.Area > 0 ? polygon : null;
    }

    public async Task<Geofence> CreateAsync(string name, Polygon area, CancellationToken ct)
    {
        await using var cmd = dataSource.CreateCommand(
            "INSERT INTO geofences (name, area) VALUES (@name, @area) RETURNING id");
        cmd.Parameters.AddWithValue("name", name);
        cmd.Parameters.AddWithValue("area", NpgsqlDbType.Geometry, area);
        var id = (long)(await cmd.ExecuteScalarAsync(ct))!;
        return new Geofence(id, name, Vertices(area));
    }

    public async Task<Geofence?> GetAsync(long id, CancellationToken ct)
    {
        await using var cmd = dataSource.CreateCommand("SELECT name, area FROM geofences WHERE id = @id");
        cmd.Parameters.AddWithValue("id", id);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        return await reader.ReadAsync(ct)
            ? new Geofence(id, reader.GetString(0), Vertices(reader.GetFieldValue<Polygon>(1)))
            : null;
    }

    /// <summary>Newest first.</summary>
    public async Task<IReadOnlyList<Geofence>> ListAsync(int limit, CancellationToken ct)
    {
        await using var cmd = dataSource.CreateCommand(
            "SELECT id, name, area FROM geofences ORDER BY id DESC LIMIT @limit");
        cmd.Parameters.AddWithValue("limit", limit);

        var geofences = new List<Geofence>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
            geofences.Add(new Geofence(reader.GetInt64(0), reader.GetString(1), Vertices(reader.GetFieldValue<Polygon>(2))));
        return geofences;
    }

    private static GeoCoordinate[] Vertices(Polygon area) =>
        area.ExteriorRing.Coordinates.Select(c => new GeoCoordinate(c.Y, c.X)).ToArray();
}
