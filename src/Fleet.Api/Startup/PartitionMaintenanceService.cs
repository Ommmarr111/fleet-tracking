using Fleet.Api.Ingestion;
using Fleet.Infrastructure.Postgres;
using Microsoft.Extensions.Options;

namespace Fleet.Api.Startup;

/// <summary>
/// Re-checks the partition window every hour, so a long-running instance creates tomorrow's partition well
/// before midnight, then applies retention. Retention also runs right after startup, in the background.
/// </summary>
public sealed class PartitionMaintenanceService(
    PartitionMaintainer partitions,
    RetentionJob retention,
    IOptions<IngestionOptions> options,
    TimeProvider time,
    ILogger<PartitionMaintenanceService> logger) : BackgroundService
{
    private static readonly TimeSpan Interval = TimeSpan.FromHours(1);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(Interval, time);
        try
        {
            do
            {
                try
                {
                    await partitions.EnsureWindowAsync(time.GetUtcNow(), options.Value.MaxPastAge, stoppingToken);
                }
                catch (Exception ex) when (!stoppingToken.IsCancellationRequested)
                {
                    // The DEFAULT partition still catches writes; retry on the next tick.
                    logger.LogError(ex, "Partition maintenance failed");
                }

                try
                {
                    await retention.RunAsync(time.GetUtcNow(), stoppingToken);
                }
                catch (Exception ex) when (!stoppingToken.IsCancellationRequested)
                {
                    logger.LogError(ex, "Retention failed; retrying on the next tick");
                }
            } while (await timer.WaitForNextTickAsync(stoppingToken));
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }
    }
}
