using StackExchange.Redis;

namespace Fleet.Infrastructure.Redis;

/// <summary>
/// Every Redis key the app uses lives here. The hot-state Lua script touches three keys at once, which
/// assumes a single Redis node. On Redis Cluster these keys would need a shared hash tag.
/// </summary>
public static class RedisKeys
{
    /// <summary>Hash: ts (unix ms), lat, lon, spd, hdg.</summary>
    public static RedisKey VehiclePosition(int vehicleId) => $"veh:{vehicleId}:pos";

    /// <summary>GEO set of every vehicle's latest position.</summary>
    public static readonly RedisKey VehicleGeo = "veh:geo";

    /// <summary>ZSET of vehicle id scored by last report time (unix ms).</summary>
    public static readonly RedisKey VehicleLastSeen = "veh:lastseen";

    /// <summary>JSON of the last computed ETA, with a short TTL.</summary>
    public static RedisKey TripEta(long tripId) => $"trip:{tripId}:eta";

    /// <summary>String "pending" | "done" with TTL.</summary>
    public static RedisKey IngestBatch(Guid batchId) => $"ingest:batch:{batchId:N}";
}
