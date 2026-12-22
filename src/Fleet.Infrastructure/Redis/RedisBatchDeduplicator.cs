using Fleet.Core.Abstractions;
using Microsoft.Extensions.Options;
using StackExchange.Redis;

namespace Fleet.Infrastructure.Redis;

public sealed class DedupOptions
{
    public const string Section = "Dedup";

    /// <summary>
    /// How long an accepted but uncommitted batch blocks retries. If the process crashes with the batch still
    /// buffered, the key expires and the client's retry is accepted again.
    /// </summary>
    public int PendingTtlSeconds { get; set; } = 30;

    public int CommittedTtlHours { get; set; } = 24;
}

/// <summary>Every call goes through the circuit, so a Redis outage costs dedup its fast path and nothing else.</summary>
public sealed class RedisBatchDeduplicator(
    IConnectionMultiplexer redis, IOptions<DedupOptions> options, RedisCircuit circuit) : IBatchDeduplicator
{
    // 0 = reserved, 1 = pending (in flight), 2 = done. SET NX and the follow-up GET run atomically.
    private const string ReserveScript = """
        if redis.call('SET', KEYS[1], 'pending', 'NX', 'EX', ARGV[1]) then return 0 end
        if redis.call('GET', KEYS[1]) == 'done' then return 2 end
        return 1
        """;

    // Runs on the flush loop and may cover thousands of ids, so it gets longer than a request does.
    private static readonly TimeSpan MarkTimeout = TimeSpan.FromMilliseconds(500);

    private readonly DedupOptions _options = options.Value;

    public async Task<BatchReservation> TryReserveAsync(Guid batchId, CancellationToken ct)
    {
        var (ok, result) = await circuit.TryAsync(() => redis.GetDatabase().ScriptEvaluateAsync(
            ReserveScript, [RedisKeys.IngestBatch(batchId)], [_options.PendingTtlSeconds]), ct: ct);

        if (!ok)
            return BatchReservation.Unavailable;

        return (int)result! switch
        {
            0 => BatchReservation.Reserved,
            2 => BatchReservation.AlreadyCommitted,
            _ => BatchReservation.InFlight,
        };
    }

    // If this doesn't reach Redis, the key expires after PendingTtlSeconds.
    public Task ReleaseAsync(Guid batchId) =>
        circuit.TryAsync(() => redis.GetDatabase().KeyDeleteAsync(RedisKeys.IngestBatch(batchId)));

    // If this doesn't reach Redis, a retry is stopped by the Postgres check instead.
    public Task MarkCommittedAsync(IReadOnlyCollection<Guid> batchIds)
    {
        if (batchIds.Count == 0)
            return Task.CompletedTask;

        var ttl = TimeSpan.FromHours(_options.CommittedTtlHours);
        return circuit.TryAsync(() =>
        {
            var db = redis.GetDatabase();
            return Task.WhenAll(batchIds.Select(id => db.StringSetAsync(RedisKeys.IngestBatch(id), "done", ttl)));
        }, MarkTimeout);
    }
}
