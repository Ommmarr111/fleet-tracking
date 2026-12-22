using Fleet.Api.Ingestion;
using Fleet.Infrastructure.Postgres;
using Microsoft.Extensions.Options;
using Npgsql;

namespace Fleet.Api.Startup;

/// <summary>Runs before the app accepts traffic: schema migrations, then the partitions writes will need.</summary>
public sealed class DatabaseInitializer(
    MigrationRunner migrations,
    PartitionMaintainer partitions,
    IOptions<IngestionOptions> options,
    TimeProvider time,
    ILogger<DatabaseInitializer> logger)
{
    private const int MaxAttempts = 30;
    private static readonly TimeSpan RetryDelay = TimeSpan.FromSeconds(2);

    public async Task InitializeAsync(CancellationToken ct)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await migrations.MigrateAsync(ct);
                break;
            }
            catch (NpgsqlException ex) when (ex.IsTransient && attempt < MaxAttempts)
            {
                // Typical when docker compose has just started and Postgres isn't ready yet.
                logger.LogWarning("Postgres not reachable yet (attempt {Attempt}/{Max}): {Message}",
                    attempt, MaxAttempts, ex.Message);
                await Task.Delay(RetryDelay, ct);
            }
        }

        await partitions.EnsureWindowAsync(time.GetUtcNow(), options.Value.MaxPastAge, ct);
    }
}
