using System.Threading.Channels;
using Fleet.Api.Telemetry;
using Fleet.Core.Domain;
using Microsoft.Extensions.Options;

namespace Fleet.Api.Ingestion;

/// <summary>
/// Two independent buffers, so a slow database never delays the live map, and a slow live consumer never
/// causes history to be dropped.
/// </summary>
public sealed class IngestChannels
{
    public IngestChannels(IOptions<IngestionOptions> options, FleetMetrics metrics)
    {
        var o = options.Value;

        // Persistence never drops: when full, producers wait and then get 503 (backpressure to the client).
        Persist = Channel.CreateBounded<IngestBatch>(new BoundedChannelOptions(o.PersistChannelCapacity)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleReader = true,
        });

        // Live fan-out is latest-wins: when the consumer lags, the oldest batches are dropped.
        Live = Channel.CreateBounded<IngestBatch>(new BoundedChannelOptions(o.LiveChannelCapacity)
            {
                FullMode = BoundedChannelFullMode.DropOldest,
                SingleReader = true,
            },
            dropped => metrics.LivePointsDropped(dropped.Points.Length));

        metrics.ObserveQueues(() => Persist.Reader.Count, () => Live.Reader.Count);
    }

    public Channel<IngestBatch> Persist { get; }

    public Channel<IngestBatch> Live { get; }

    /// <summary>
    /// Returns false if the persist buffer stayed full for the whole timeout, or is closed because the app
    /// is shutting down.
    /// </summary>
    public async ValueTask<bool> TryEnqueuePersistAsync(IngestBatch batch, TimeSpan timeout, CancellationToken ct)
    {
        if (Persist.Writer.TryWrite(batch))
            return true;

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        cts.CancelAfter(timeout);
        try
        {
            await Persist.Writer.WriteAsync(batch, cts.Token);
            return true;
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            return false; // timed out
        }
        catch (ChannelClosedException)
        {
            return false;
        }
    }
}
