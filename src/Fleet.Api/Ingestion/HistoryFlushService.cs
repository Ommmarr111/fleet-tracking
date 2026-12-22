using System.Diagnostics;
using System.Net.Sockets;
using System.Threading.Channels;
using Fleet.Api.Telemetry;
using Fleet.Api.Trips;
using Fleet.Core.Abstractions;
using Fleet.Core.Domain;
using Microsoft.Extensions.Options;
using Npgsql;

namespace Fleet.Api.Ingestion;

/// <summary>
/// Drains the persist channel into large COPY transactions. A flush happens at FlushMaxPoints or
/// FlushIntervalMs after the first buffered batch, whichever comes first.
///
/// Failure policy:
///   - transient DB errors: retry with capped backoff, for as long as it takes. The channel fills up meanwhile
///     and the API returns 503, so the database outage pushes back on clients instead of losing data.
///   - permanent errors: retry each batch on its own so one bad batch can't sink the others, then log and
///     count whatever still fails.
///   - shutdown: stop accepting, drain what's buffered, one attempt per flush.
/// </summary>
public sealed class HistoryFlushService(
    IngestChannels channels,
    IHistoryWriter writer,
    IBatchDeduplicator dedup,
    TripService trips,
    IOptions<IngestionOptions> options,
    FleetMetrics metrics,
    ILogger<HistoryFlushService> logger) : BackgroundService
{
    private static readonly TimeSpan InitialBackoff = TimeSpan.FromMilliseconds(200);
    private static readonly TimeSpan MaxBackoff = TimeSpan.FromSeconds(5);

    private readonly int _maxPoints = options.Value.FlushMaxPoints;
    private readonly TimeSpan _interval = TimeSpan.FromMilliseconds(options.Value.FlushIntervalMs);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // On shutdown, close the channel instead of abandoning the loop: new requests get 503 and
        // everything already accepted is still flushed.
        await using var _ = stoppingToken.Register(() => channels.Persist.Writer.TryComplete());

        var reader = channels.Persist.Reader;
        var buffer = new List<IngestBatch>();

        while (await reader.WaitToReadAsync(CancellationToken.None))
        {
            var points = await FillAsync(reader, buffer);
            if (buffer.Count > 0)
                await FlushAsync(buffer, points, stoppingToken);
            buffer.Clear();
        }

        logger.LogInformation("Persist channel drained; history writer stopped");
    }

    private async Task<int> FillAsync(ChannelReader<IngestBatch> reader, List<IngestBatch> buffer)
    {
        var points = 0;
        using var window = new CancellationTokenSource(_interval);

        while (true)
        {
            while (points < _maxPoints && reader.TryRead(out var batch))
            {
                buffer.Add(batch);
                points += batch.Points.Length;
            }

            if (points >= _maxPoints)
                return points;

            try
            {
                if (!await reader.WaitToReadAsync(window.Token))
                    return points; // channel completed (shutdown)
            }
            catch (OperationCanceledException)
            {
                return points; // flush window elapsed
            }
        }
    }

    private async Task FlushAsync(IReadOnlyList<IngestBatch> batches, int points, CancellationToken stoppingToken)
    {
        var backoff = InitialBackoff;

        for (var attempt = 1; ; attempt++)
        {
            try
            {
                var started = Stopwatch.GetTimestamp();

                // No cancellation here: abandoning a COPY halfway gains nothing; the command timeout bounds it.
                var result = await writer.WriteAsync(batches, CancellationToken.None);

                metrics.Flushed(result, Stopwatch.GetElapsedTime(started));
                break;
            }
            catch (Exception ex) when (IsTransient(ex) && !stoppingToken.IsCancellationRequested)
            {
                logger.LogWarning(ex, "History flush attempt {Attempt} failed ({Batches} batches, {Points} points); retrying in {Delay}",
                    attempt, batches.Count, points, backoff);

                try { await Task.Delay(backoff, stoppingToken); }
                catch (OperationCanceledException) { /* shutting down: one last attempt */ }

                backoff = TimeSpan.FromTicks(Math.Min(backoff.Ticks * 2, MaxBackoff.Ticks));
            }
            catch (Exception ex) when (!IsTransient(ex) && batches.Count > 1)
            {
                logger.LogWarning(ex, "History flush failed permanently; isolating {Batches} batches", batches.Count);
                foreach (var batch in batches)
                    await FlushAsync([batch], batch.Points.Length, stoppingToken);
                return;
            }
            catch (Exception ex)
            {
                // Logged and counted, never silent. The client got 202, so this is real data loss and must be
                // visible on dashboards and alerts.
                logger.LogError(ex, "Dropping {Batches} batches ({Points} points) after failed persist: {BatchIds}",
                    batches.Count, points, string.Join(',', batches.Select(b => b.BatchId)));
                metrics.PersistFailed(points);
                return;
            }
        }

        await AfterCommitAsync(batches);
    }

    /// <summary>
    /// Kept outside the retry block: the data is durable here, so a failure must never be reported as a lost batch.
    /// </summary>
    private async Task AfterCommitAsync(IReadOnlyList<IngestBatch> batches)
    {
        try
        {
            await dedup.MarkCommittedAsync(batches.Select(b => b.BatchId).ToArray());
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "Could not mark {Batches} committed batches in the dedup store", batches.Count);
        }

        // Duplicates are included on purpose: if the app crashed between commit and this check, the client's
        // retry gives arrival detection a second chance.
        await trips.DetectArrivalsAsync(batches.SelectMany(b => b.Points).ToArray());
    }

    private static bool IsTransient(Exception ex) =>
        ex is NpgsqlException { IsTransient: true } or TimeoutException or SocketException;
}
