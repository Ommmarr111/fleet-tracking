using System.ComponentModel.DataAnnotations;
using System.Globalization;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;

namespace Fleet.Infrastructure.Postgres;

/// <summary>
/// Both periods must be longer than the accepted timestamp window (checked at startup). Otherwise dropped
/// partitions would be recreated, and a replayed batch could be stored twice after its id was pruned.
/// </summary>
public sealed class RetentionOptions
{
    public const string Section = "Retention";

    [Range(1, 3650)]
    public int HistoryDays { get; set; } = 30;

    [Range(1, 3650)]
    public int IngestBatchDays { get; set; } = 7;

    [Range(1, 1_000_000)]
    public int DeleteChunkSize { get; set; } = 10_000;
}

/// <summary>
/// Drops whole history partitions (instant, no vacuum debt) and prunes old idempotency rows in small chunks.
/// Every step is safe to repeat and to run from several instances.
/// </summary>
public sealed class RetentionJob(
    NpgsqlDataSource dataSource, IOptions<RetentionOptions> options, ILogger<RetentionJob> logger)
{
    private const string PartitionPrefix = "location_history_p";

    public async Task RunAsync(DateTimeOffset now, CancellationToken ct)
    {
        var o = options.Value;
        var firstDayToKeep = DateOnly.FromDateTime(now.UtcDateTime).AddDays(-o.HistoryDays);

        var dropped = await DropPartitionsBeforeAsync(firstDayToKeep, ct);

        // Strays in DEFAULT belong to no daily partition, so they need a real delete.
        var strays = await DeleteInChunksAsync("""
            DELETE FROM location_history_default WHERE ctid = ANY (ARRAY(
                SELECT ctid FROM location_history_default WHERE recorded_at < @cutoff LIMIT @chunk))
            """, firstDayToKeep.ToDateTime(TimeOnly.MinValue, DateTimeKind.Utc), ct);

        var batches = await DeleteInChunksAsync("""
            DELETE FROM ingest_batches WHERE batch_id = ANY (ARRAY(
                SELECT batch_id FROM ingest_batches WHERE committed_at < @cutoff ORDER BY committed_at LIMIT @chunk))
            """, now.AddDays(-o.IngestBatchDays).UtcDateTime, ct);

        if (dropped > 0 || strays > 0 || batches > 0)
            logger.LogInformation("Retention: dropped {Partitions} partitions, deleted {Strays} stray rows and {Batches} batch ids",
                dropped, strays, batches);
    }

    private async Task<int> DropPartitionsBeforeAsync(DateOnly firstDayToKeep, CancellationToken ct)
    {
        var names = new List<string>();
        await using (var cmd = dataSource.CreateCommand("""
            SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
            WHERE i.inhparent = 'location_history'::regclass ORDER BY c.relname
            """))
        await using (var reader = await cmd.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
                names.Add(reader.GetString(0));
        }

        var dropped = 0;
        foreach (var name in names)
        {
            if (!name.StartsWith(PartitionPrefix, StringComparison.Ordinal) ||
                !DateOnly.TryParseExact(name[PartitionPrefix.Length..], "yyyyMMdd", CultureInfo.InvariantCulture,
                    DateTimeStyles.None, out var day) ||
                day >= firstDayToKeep)
                continue;

            // DROP needs an exclusive lock on the parent, and while it waits every new write queues behind it.
            // lock_timeout bounds that wait; a partition that couldn't be dropped is retried on the next run.
            // (DETACH ... CONCURRENTLY would avoid the lock but isn't allowed with a DEFAULT partition.)
            await using var conn = await dataSource.OpenConnectionAsync(ct);
            await using var tx = await conn.BeginTransactionAsync(ct);
            await using var drop = new NpgsqlCommand(
                $"SET LOCAL lock_timeout = '2s'; DROP TABLE IF EXISTS \"{name}\"", conn, tx);
            try
            {
                await drop.ExecuteNonQueryAsync(ct);
                await tx.CommitAsync(ct);
                dropped++;
            }
            catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.LockNotAvailable)
            {
                logger.LogWarning("Partition {Partition} is busy; retrying on the next run", name);
            }
        }

        return dropped;
    }

    private async Task<long> DeleteInChunksAsync(string sql, DateTime cutoff, CancellationToken ct)
    {
        var chunk = options.Value.DeleteChunkSize;
        long total = 0;
        while (true)
        {
            await using var cmd = dataSource.CreateCommand(sql);
            cmd.Parameters.AddWithValue("cutoff", cutoff);
            cmd.Parameters.AddWithValue("chunk", chunk);
            var deleted = await cmd.ExecuteNonQueryAsync(ct);
            total += deleted;
            if (deleted < chunk)
                return total;
        }
    }
}
