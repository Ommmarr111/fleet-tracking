using System.Net;
using Fleet.Core.Domain;
using Fleet.Infrastructure.Postgres;
using Npgsql;

namespace Fleet.Tests.Integration;

public class IdempotencyTests(InfraFixture infra)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task With_redis_down_duplicates_are_skipped_by_postgres_and_not_counted_as_lost()
    {
        await using var app = new TestApp(infra, ("ConnectionStrings:Redis",
            "localhost:1,abortConnect=false,connectTimeout=200,syncTimeout=200,asyncTimeout=200"));
        var client = app.CreateClient();
        var counters = app.CaptureCounters();
        var batchId = Guid.NewGuid();
        var ts = DateTimeOffset.UtcNow;

        // Nothing in front of the buffer can recognise the duplicates: each one gets 202.
        for (var i = 1; i <= 3; i++)
        {
            var response = await TestApp.IngestAsync(client, batchId, 21, ts, 52.5, 13.4, 40, Ct);
            Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
            if (i == 1)
                await TestApp.EventuallyAsync(async () => await RowsAsync(batchId) == 1, "the first copy is stored", Ct);
        }

        await TestApp.EventuallyAsync(() => Task.FromResult(counters("fleet.persist.duplicate_batches") == 2),
            "both duplicates are skipped", Ct);
        Assert.Equal(1, await RowsAsync(batchId));
        Assert.Equal(0, counters("fleet.persist.failed_points"));
    }

    [Fact]
    public async Task Two_writers_racing_on_the_same_batches_store_each_once()
    {
        var writer = new PostgresHistoryWriter(infra.DataSource);
        var now = DateTimeOffset.UtcNow;
        var batches = Enumerable.Range(0, 20)
            .Select(_ => new IngestBatch(Guid.NewGuid(), now, [new LocationPoint(22, now, 52, 13, null, null)]))
            .ToArray();

        // Same order on purpose: opposite orders can deadlock, which the flush service retries as transient.
        var results = await Task.WhenAll(Enumerable.Range(0, 4).Select(_ => writer.WriteAsync(batches, Ct)));

        Assert.Equal(20, results.Sum(r => r.BatchesWritten));
        Assert.Equal(60, results.Sum(r => r.DuplicateBatches));
        Assert.Equal(20, await infra.CountAsync("SELECT count(*) FROM location_history WHERE batch_id = ANY (@ids)",
            ("ids", batches.Select(b => b.BatchId).ToArray())));
    }

    [Fact]
    public async Task A_failed_copy_rolls_back_the_batch_claim()
    {
        // A partition that rejects every row makes the COPY fail on the server, after both ids were claimed.
        var now = DateTimeOffset.UtcNow;
        var poisonedDay = now.AddDays(200);
        await using (var cmd = infra.DataSource.CreateCommand(
                         $"SELECT ensure_location_history_partition('{poisonedDay:yyyy-MM-dd}'); " +
                         $"ALTER TABLE location_history_p{poisonedDay:yyyyMMdd} ADD CHECK (false)"))
            await cmd.ExecuteNonQueryAsync(Ct);

        var good = new IngestBatch(Guid.NewGuid(), now, [new LocationPoint(23, now, 52, 13, null, null)]);
        var bad = new IngestBatch(Guid.NewGuid(), now, [new LocationPoint(23, poisonedDay, 52, 13, null, null)]);

        var error = await Assert.ThrowsAsync<PostgresException>(() =>
            new PostgresHistoryWriter(infra.DataSource).WriteAsync([good, bad], Ct));

        Assert.Equal(PostgresErrorCodes.CheckViolation, error.SqlState);
        Assert.Equal(0, await RowsAsync(good.BatchId));
        Assert.Equal(0, await infra.CountAsync("SELECT count(*) FROM ingest_batches WHERE batch_id = ANY (@ids)",
            ("ids", new[] { good.BatchId, bad.BatchId })));
    }

    private Task<long> RowsAsync
(Guid batchId) =>
        infra.CountAsync("SELECT count(*) FROM location_history WHERE batch_id = @b", ("b", batchId));
}
