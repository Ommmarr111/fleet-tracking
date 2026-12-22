using Fleet.Api.Realtime;
using Fleet.Api.Telemetry;
using Fleet.Core.Abstractions;
using Fleet.Core.Domain;
using Microsoft.Extensions.Options;

namespace Fleet.Api.Ingestion;

/// <summary>
/// Live path: hot state in Redis, then the buffer that LiveBroadcastService sends from. Best effort by design; history is the durable record.
/// Each drain keeps only the newest point per vehicle, so a backlog turns into one update per vehicle instead
/// of replaying stale positions to clients.
/// </summary>
public sealed class LiveFanoutService(
    IngestChannels channels,
    IHotStateStore hotState,
    LiveUpdateBuffer updates,
    IOptions<IngestionOptions> options,
    FleetMetrics metrics,
    ILogger<LiveFanoutService> logger) : BackgroundService
{
    private static readonly TimeSpan ErrorPause = TimeSpan.FromMilliseconds(500);
    private readonly int _maxPointsPerDrain = options.Value.LiveMaxPointsPerDrain;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var reader = channels.Live.Reader;
        var latest = new Dictionary<int, LocationPoint>();

        try
        {
            while (await reader.WaitToReadAsync(stoppingToken))
            {
                var drained = 0;
                var receivedAt = DateTimeOffset.MaxValue;
                while (drained < _maxPointsPerDrain && reader.TryRead(out var batch))
                {
                    foreach (var p in batch.Points)
                    {
                        if (!latest.TryGetValue(p.VehicleId, out var current) || p.RecordedAt > current.RecordedAt)
                            latest[p.VehicleId] = p;
                    }

                    drained += batch.Points.Length;
                    if (batch.ReceivedAt < receivedAt)
                        receivedAt = batch.ReceivedAt;
                }

                var points = latest.Values.ToArray();
                latest.Clear();

                try
                {
                    await PublishAsync(points, receivedAt);
                }
                // Not "is not OperationCanceledException": the Redis client cancels its pending commands when a connection
                // dies, and an exception that escapes this loop stops the whole host.
                catch (Exception ex) when (!stoppingToken.IsCancellationRequested)
                {
                    logger.LogWarning(ex, "Live fan-out failed for {Count} vehicles", points.Length);
                    metrics.LivePointsDropped(points.Length);
                    await Task.Delay(ErrorPause, stoppingToken);
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }
    }

    private async Task PublishAsync(LocationPoint[] points, DateTimeOffset receivedAt)
    {
        var advanced = await hotState.UpsertLatestAsync(points);
        metrics.LivePointsCoalesced(updates.Add(advanced, receivedAt));
    }
}
