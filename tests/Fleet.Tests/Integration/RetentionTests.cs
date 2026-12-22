using Fleet.Infrastructure.Postgres;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace Fleet.Tests.Integration;

public class RetentionTests(InfraFixture infra)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private Task<long> PartitionsAsync(DateOnly day) => infra.CountAsync(
        "SELECT count(*) FROM pg_class WHERE relname = @n", ("n", $"location_history_p{day:yyyyMMdd}"));

    private async Task ExecuteAsync(string sql, params (string Name, object Value)[] parameters)
    {
        await using var cmd = infra.DataSource.CreateCommand(sql);
        foreach (var (name, value) in parameters)
            cmd.Parameters.AddWithValue(name, value);
        await cmd.ExecuteNonQueryAsync(Ct);
    }

    [Fact]
    public async Task Drops_expired_partitions_and_prunes_strays_and_batch_ids()
    {
        var now = DateTimeOffset.UtcNow;
        var today = DateOnly.FromDateTime(now.UtcDateTime);
        var partitions = new PartitionMaintainer(infra.DataSource, NullLogger<PartitionMaintainer>.Instance);
        await partitions.EnsureRangeAsync(today.AddDays(-31), today.AddDays(-30), Ct);

        var stray = Guid.NewGuid();
        await ExecuteAsync("""
            INSERT INTO location_history (vehicle_id, recorded_at, received_at, location, batch_id)
            VALUES (31, @ts, now(), ST_MakePoint(13, 52)::geography, @b)
            """, ("ts", now.AddDays(-60).UtcDateTime), ("b", stray));

        Guid[] old = [Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid()];
        var recent = Guid.NewGuid();
        const string insertBatch =
            "INSERT INTO ingest_batches (batch_id, point_count, received_at, committed_at) VALUES (@b, 1, @ts, @ts)";
        foreach (var id in old)
            await ExecuteAsync(insertBatch, ("b", id), ("ts", now.AddDays(-8).UtcDateTime));
        await ExecuteAsync(insertBatch, ("b", recent), ("ts", now.AddDays(-6).UtcDateTime));

        // Chunk size 2 makes the prune loop more than once.
        await new RetentionJob(infra.DataSource, Options.Create(new RetentionOptions { DeleteChunkSize = 2 }),
            NullLogger<RetentionJob>.Instance).RunAsync(now, Ct);

        Assert.Equal(0, await PartitionsAsync(today.AddDays(-31)));
        Assert.Equal(1, await PartitionsAsync(today.AddDays(-30)));
        Assert.Equal(1, await PartitionsAsync(today));
        Assert.Equal(0, await infra.CountAsync("SELECT count(*) FROM location_history WHERE batch_id = @b", ("b", stray)));
        Assert.Equal(0, await infra.CountAsync("SELECT count(*) FROM ingest_batches WHERE batch_id = ANY (@b)", ("b", old)));
        Assert.Equal(1, await infra.CountAsync("SELECT count(*) FROM ingest_batches WHERE batch_id = @b", ("b", recent)));
    }

    [Fact]
    public async Task Every_partition_has_the_spatial_index_including_ones_created_after_the_migration()
    {
        Assert.Equal(0, await infra.CountAsync("""
            SELECT count(*) FROM pg_inherits i
            WHERE i.inhparent = 'location_history'::regclass AND NOT EXISTS (
                SELECT 1 FROM pg_index x JOIN pg_class c ON c.oid = x.indexrelid JOIN pg_am a ON a.oid = c.relam
                WHERE x.indrelid = i.inhrelid AND a.amname = 'gist' AND x.indisvalid)
            """));
    }

    [Fact]
    public async Task Startup_fails_when_retention_is_shorter_than_the_accepted_window()
    {
        await using var app = new TestApp(infra, ("Retention:IngestBatchDays", "3"));
        Assert.Throws<OptionsValidationException>(() => app.CreateClient());
    }
}
