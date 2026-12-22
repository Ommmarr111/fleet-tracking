using System.Globalization;
using Fleet.Core.Abstractions;
using Fleet.Core.Domain;
using StackExchange.Redis;

namespace Fleet.Infrastructure.Redis;

public sealed class RedisHotStateStore(IConnectionMultiplexer redis) : IHotStateStore
{
    // Applies the point only if it is newer than the stored one, and updates the position hash, the GEO index and
    // the last-seen set together. KEYS: pos hash, geo set, lastseen zset.
    // ARGV: ts ms, lat, lon, speed, heading, vehicle id (speed and heading are "" when unknown).
    private const string UpsertScript = """
        local cur = redis.call('HGET', KEYS[1], 'ts')
        if cur and tonumber(cur) >= tonumber(ARGV[1]) then return 0 end
        redis.call('HSET', KEYS[1], 'ts', ARGV[1], 'lat', ARGV[2], 'lon', ARGV[3], 'spd', ARGV[4], 'hdg', ARGV[5])
        redis.call('GEOADD', KEYS[2], ARGV[3], ARGV[2], ARGV[6])
        redis.call('ZADD', KEYS[3], ARGV[1], ARGV[6])
        return 1
        """;

    // A GEO set has no expiry, so silent vehicles would stay "nearby" forever and use up the result limit. Each
    // search first evicts some of them, atomically, so a vehicle that reports at the same moment isn't lost.
    // KEYS: geo set, lastseen zset. ARGV: active-since ms, lon, lat, radius m, limit.
    private const string NearbyScript = """
        local stale = redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', '(' .. ARGV[1], 'LIMIT', 0, 1000)
        if #stale > 0 then
            redis.call('ZREM', KEYS[1], unpack(stale))
            redis.call('ZREM', KEYS[2], unpack(stale))
        end
        return redis.call('GEOSEARCH', KEYS[1], 'FROMLONLAT', ARGV[2], ARGV[3], 'BYRADIUS', ARGV[4], 'm',
            'ASC', 'COUNT', ARGV[5], 'WITHDIST')
        """;

    public async Task<IReadOnlyList<LocationPoint>> UpsertLatestAsync(IReadOnlyList<LocationPoint> points)
    {
        if (points.Count == 0)
            return [];

        var db = redis.GetDatabase();

        // Fire everything before awaiting anything: StackExchange.Redis pipelines concurrent calls on one connection.
        var calls = new Task<RedisResult>[points.Count];
        for (var i = 0; i < points.Count; i++)
        {
            var p = points[i];
            calls[i] = db.ScriptEvaluateAsync(UpsertScript,
                [RedisKeys.VehiclePosition(p.VehicleId), RedisKeys.VehicleGeo, RedisKeys.VehicleLastSeen],
                [
                    p.RecordedAt.ToUnixTimeMilliseconds(),
                    // Shortest round-trip text ("13.321929"), not RedisValue's G17 ("13.321929000000001").
                    p.Latitude.ToString(CultureInfo.InvariantCulture),
                    p.Longitude.ToString(CultureInfo.InvariantCulture),
                    p.SpeedKmh is { } s ? s.ToString(CultureInfo.InvariantCulture) : RedisValue.EmptyString,
                    p.HeadingDeg is { } h ? h : RedisValue.EmptyString,
                    p.VehicleId,
                ]);
        }

        await Task.WhenAll(calls);

        var advanced = new List<LocationPoint>(points.Count);
        for (var i = 0; i < points.Count; i++)
        {
            if ((int)calls[i].Result == 1)
                advanced.Add(points[i]);
        }

        return advanced;
    }

    public async Task<IReadOnlyList<LocationPoint>> GetAsync(IReadOnlyCollection<int> vehicleIds)
    {
        if (vehicleIds.Count == 0)
            return [];

        var db = redis.GetDatabase();
        var ids = vehicleIds.ToArray();
        var reads = ids.Select(id => db.HashGetAllAsync(RedisKeys.VehiclePosition(id))).ToArray();
        await Task.WhenAll(reads);

        var result = new List<LocationPoint>(ids.Length);
        for (var i = 0; i < ids.Length; i++)
        {
            if (TryParse(ids[i], reads[i].Result, out var point))
                result.Add(point);
        }

        return result;
    }

    public async Task<IReadOnlyList<LocationPoint>> GetActiveAsync(DateTimeOffset since, int limit)
    {
        var members = await redis.GetDatabase().SortedSetRangeByScoreAsync(RedisKeys.VehicleLastSeen,
            start: since.ToUnixTimeMilliseconds(), stop: double.PositiveInfinity,
            order: Order.Descending, take: limit);

        return await GetAsync(members.Select(m => (int)m).ToArray());
    }

    public async Task<IReadOnlyList<NearbyVehicle>> GetNearbyAsync(
        GeoCoordinate center, double radiusMeters, DateTimeOffset activeSince, int limit)
    {
        var reply = await redis.GetDatabase().ScriptEvaluateAsync(NearbyScript,
            [RedisKeys.VehicleGeo, RedisKeys.VehicleLastSeen],
            [
                activeSince.ToUnixTimeMilliseconds(),
                center.Lon.ToString(CultureInfo.InvariantCulture),
                center.Lat.ToString(CultureInfo.InvariantCulture),
                radiusMeters.ToString("F3", CultureInfo.InvariantCulture),
                limit,
            ]);

        var distances = ((RedisResult[])reply!).ToDictionary(r => (int)r[0],
            r => double.Parse((string)r[1]!, CultureInfo.InvariantCulture));

        return (await GetAsync(distances.Keys))
            .Where(p => p.RecordedAt >= activeSince) // more stale vehicles than one search evicts
            .Select(p => new NearbyVehicle(p, distances[p.VehicleId]))
            .OrderBy(v => v.DistanceMeters)
            .ToArray();
    }

    private static bool TryParse(int vehicleId, HashEntry[] entries, out LocationPoint point)
    {
        point = default;
        if (entries.Length == 0)
            return false;

        var fields = entries.ToDictionary(e => e.Name.ToString(), e => e.Value.ToString());
        if (!fields.TryGetValue("ts", out var ts) || !fields.TryGetValue("lat", out var lat) ||
            !fields.TryGetValue("lon", out var lon))
            return false;

        point = new LocationPoint(
            vehicleId,
            DateTimeOffset.FromUnixTimeMilliseconds(long.Parse(ts, CultureInfo.InvariantCulture)),
            double.Parse(lat, CultureInfo.InvariantCulture),
            double.Parse(lon, CultureInfo.InvariantCulture),
            fields.TryGetValue("spd", out var spd) && spd.Length > 0
                ? float.Parse(spd, CultureInfo.InvariantCulture)
                : null,
            fields.TryGetValue("hdg", out var hdg) && hdg.Length > 0
                ? short.Parse(hdg, CultureInfo.InvariantCulture)
                : null);
        return true;
    }
}
