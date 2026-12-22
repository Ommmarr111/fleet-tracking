using System.Text.Json;
using StackExchange.Redis;

namespace Fleet.Infrastructure.Redis;

/// <summary>Short-lived cache. If Redis is down, reads miss and writes are skipped, without waiting.</summary>
public sealed class RedisEtaCache(IConnectionMultiplexer redis, RedisCircuit circuit)
{
    public async Task<T?> GetAsync<T>(long tripId) where T : class
    {
        var (ok, json) = await circuit.TryAsync(() => redis.GetDatabase().StringGetAsync(RedisKeys.TripEta(tripId)));
        return ok && json.HasValue ? JsonSerializer.Deserialize<T>((string)json!) : null;
    }

    public Task SetAsync<T>(long tripId, T value, TimeSpan ttl) where T : class =>
        circuit.TryAsync(() => redis.GetDatabase()
            .StringSetAsync(RedisKeys.TripEta(tripId), JsonSerializer.Serialize(value), ttl));

    // If this doesn't reach Redis, the entry expires within its TTL anyway.
    public Task RemoveAsync(long tripId) =>
        circuit.TryAsync(() => redis.GetDatabase().KeyDeleteAsync(RedisKeys.TripEta(tripId)));
}
