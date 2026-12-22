using Fleet.Core.Abstractions;
using Fleet.Core.Domain;
using Fleet.Infrastructure.Postgres;
using Microsoft.Extensions.Logging.Abstractions;

namespace Fleet.Tests.Integration;

public class PostgresHistoryWriterTests(InfraFixture infra)
{
    private readonly PostgresHistoryWriter _writer = new(infra.DataSource);

    private static IngestBatch Batch(int points, DateTimeOffset? at = null, int vehicleId = 1)
    {
        var ts = at ?? DateTimeOffset.UtcNow;
        return new IngestBatch(Guid.NewGuid(), DateTimeOffset.UtcNow,
            Enumerable.Range(0, points)
                .Select(i => new LocationPoint(vehicleId, ts.AddSeconds(-i), 52.5 + i * 1e-4, 13.4, i % 2 == 0 ? 40f : null, 90))
                .ToArray());
    }

    private static (int, int, int) Counts(HistoryWriteResult r) =>
        (r.BatchesWritten, r.DuplicateBatches, r.PointsWritten);

    private Task<long> RowsFor(Guid batchId) =>
        infra.CountAsync("SELECT count(*) FROM location_history WHERE batch_id = @b", ("b", batchId));

    [Fact]
    public async Task Writes_all_points_of_new_batches()
    {
        var a = Batch(100);
        var b = Batch(50);

        var result = await _writer.WriteAsync([a, b], TestContext.Current.CancellationToken);

        Assert.Equal((2, 0, 150), Counts(result));
        Assert.Equal(100, await RowsFor(a.BatchId));
        Assert.Equal(50, await RowsFor(b.BatchId));
    }

    [Fact]
    public async Task Skips_batch_committed_in_an_earlier_flush()
    {
        var batch = Batch(10);
        await _writer.WriteAsync([batch], TestContext.Current.CancellationToken);

        var again = await _writer.WriteAsync([batch, Batch(5)], TestContext.Current.CancellationToken);

        Assert.Equal((1, 1, 5), Counts(again));
        Assert.Equal(10, await RowsFor(batch.BatchId));
    }

    [Fact]
    public async Task Writes_same_batch_once_when_duplicated_within_one_flush()
    {
        var batch = Batch(10);

        var result = await _writer.WriteAsync([batch, batch], TestContext.Current.CancellationToken);

        Assert.Equal((1, 1, 10), Counts(result));
        Assert.Equal(10, await RowsFor(batch.BatchId));
    }

    [Fact]
    public async Task Rows_land_in_their_daily_partition_and_outliers_in_default()
    {
        var today = Batch(1, DateTimeOffset.UtcNow);
        var farFuture = Batch(1, DateTimeOffset.UtcNow.AddDays(30)); // no partition exists for that day

        await _writer.WriteAsync([today, farFuture], TestContext.Current.CancellationToken);

        var todayPartition = $"location_history_p{DateTimeOffset.UtcNow:yyyyMMdd}";
        Assert.Equal(1, await infra.CountAsync(
            $"SELECT count(*) FROM {todayPartition} WHERE batch_id = @b", ("b", today.BatchId)));
        Assert.Equal(1, await infra.CountAsync(
            "SELECT count(*) FROM location_history_default WHERE batch_id = @b", ("b", farFuture.BatchId)));
    }

    [Fact]
    public async Task Stores_location_as_geography_with_lon_lat_order()
    {
        var batch = new IngestBatch(Guid.NewGuid(), DateTimeOffset.UtcNow,
            [new LocationPoint(7, DateTimeOffset.UtcNow, 52.52, 13.405, null, null)]);
        await _writer.WriteAsync([batch], TestContext.Current.CancellationToken);

        // ~1 km east of the point: within 1.5 km, not within 0.5 km. Proves lat/lon weren't swapped.
        const string sql = "SELECT count(*) FROM location_history WHERE batch_id = @b AND " +
                           "ST_DWithin(location, ST_MakePoint(13.42, 52.52)::geography, @m)";
        Assert.Equal(1, await infra.CountAsync(sql, ("b", batch.BatchId), ("m", 1500.0)));
        Assert.Equal(0, await infra.CountAsync(sql, ("b", batch.BatchId), ("m", 500.0)));
    }

    [Fact]
    public async Task Partition_creation_is_idempotent_and_covers_tomorrow()
    {
        var maintainer = new PartitionMaintainer(infra.DataSource, NullLogger<PartitionMaintainer>.Instance);

        var created = await maintainer.EnsureWindowAsync(DateTimeOffset.UtcNow, TimeSpan.FromHours(72),
            TestContext.Current.CancellationToken);

        Assert.Equal(0, created); // the fixture already created them
        var tomorrow = $"location_history_p{DateTimeOffset.UtcNow.AddDays(1):yyyyMMdd}";
        Assert.Equal(1, await infra.CountAsync("SELECT count(*) FROM pg_class WHERE relname = @n", ("n", tomorrow)));
    }
}
