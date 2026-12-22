using Microsoft.Extensions.Logging;
using Npgsql;

namespace Fleet.Infrastructure.Postgres;

/// <summary>Keeps daily partitions of location_history in place ahead of the writes that need them.</summary>
public sealed class PartitionMaintainer(NpgsqlDataSource dataSource, ILogger<PartitionMaintainer> logger)
{
    /// <summary>
    /// Ensures a partition for every UTC day from (now - maxPastAge) through tomorrow, which covers every
    /// timestamp the API accepts. Tomorrow is created early so midnight rollover never hits the DEFAULT partition.
    /// </summary>
    public async Task<int> EnsureWindowAsync(DateTimeOffset now, TimeSpan maxPastAge, CancellationToken ct)
    {
        var from = DateOnly.FromDateTime((now - maxPastAge).UtcDateTime);
        var to = DateOnly.FromDateTime(now.UtcDateTime).AddDays(1);
        return await EnsureRangeAsync(from, to, ct);
    }

    public async Task<int> EnsureRangeAsync(DateOnly from, DateOnly to, CancellationToken ct)
    {
        await using var cmd = dataSource.CreateCommand("""
            SELECT count(*) FILTER (WHERE created)::int
            FROM (SELECT ensure_location_history_partition(d::date) AS created
                  FROM generate_series(@from::date, @to::date, interval '1 day') AS d) AS s
            """);
        cmd.Parameters.AddWithValue("from", from);
        cmd.Parameters.AddWithValue("to", to);

        var created = (int)(await cmd.ExecuteScalarAsync(ct))!;
        if (created > 0)
            logger.LogInformation("Created {Count} location_history partitions for {From}..{To}", created, from, to);

        return created;
    }
}
