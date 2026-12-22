using System.Diagnostics.Metrics;
using Fleet.Api.Ingestion;
using Fleet.Api.Telemetry;
using Fleet.Core.Domain;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

namespace Fleet.Tests.Unit;

public class IngestChannelsTests
{
    private static IngestChannels Create(int persist, int live)
    {
        var meters = new ServiceCollection().AddMetrics().BuildServiceProvider().GetRequiredService<IMeterFactory>();
        return new IngestChannels(
            Options.Create(new IngestionOptions { PersistChannelCapacity = persist, LiveChannelCapacity = live }),
            new FleetMetrics(meters, TimeProvider.System));
    }

    private static IngestBatch Batch() => new(Guid.NewGuid(), DateTimeOffset.UtcNow,
        [new LocationPoint(1, DateTimeOffset.UtcNow, 0, 0, null, null)]);

    [Fact]
    public async Task Persist_channel_refuses_after_timeout_instead_of_dropping_buffered_batches()
    {
        var channels = Create(persist: 2, live: 1);
        var first = Batch();
        var ct = TestContext.Current.CancellationToken;

        Assert.True(await channels.TryEnqueuePersistAsync(first, TimeSpan.Zero, ct));
        Assert.True(await channels.TryEnqueuePersistAsync(Batch(), TimeSpan.Zero, ct));
        Assert.False(await channels.TryEnqueuePersistAsync(Batch(), TimeSpan.FromMilliseconds(50), ct));

        // Everything that was accepted is still there, oldest first.
        Assert.True(channels.Persist.Reader.TryRead(out var head));
        Assert.Equal(first.BatchId, head.BatchId);
        Assert.Equal(1, channels.Persist.Reader.Count);
    }

    [Fact]
    public async Task Persist_channel_accepts_once_space_frees_up_within_timeout()
    {
        var channels = Create(persist: 1, live: 1);
        var ct = TestContext.Current.CancellationToken;
        await channels.TryEnqueuePersistAsync(Batch(), TimeSpan.Zero, ct);

        var pending = channels.TryEnqueuePersistAsync(Batch(), TimeSpan.FromSeconds(5), ct);
        channels.Persist.Reader.TryRead(out _);

        Assert.True(await pending);
    }

    [Fact]
    public async Task Persist_channel_refuses_after_shutdown_completes_it()
    {
        var channels = Create(persist: 10, live: 1);
        channels.Persist.Writer.TryComplete();

        Assert.False(await channels.TryEnqueuePersistAsync(Batch(), TimeSpan.FromMilliseconds(10),
            TestContext.Current.CancellationToken));
    }

    [Fact]
    public void Live_channel_drops_oldest_when_consumer_lags()
    {
        var channels = Create(persist: 1, live: 2);
        var batches = new[] { Batch(), Batch(), Batch() };

        foreach (var b in batches)
            Assert.True(channels.Live.Writer.TryWrite(b));

        channels.Live.Reader.TryRead(out var first);
        Assert.Equal(batches[1].BatchId, first!.BatchId);
    }
}
