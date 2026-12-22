using System.Reflection;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace Fleet.Infrastructure.Postgres;

public sealed record PostgresSettings(string ConnectionString);

/// <summary>
/// Applies numbered SQL scripts (db/migrations/NNN_name.sql) in order. Raw SQL rather than EF migrations because
/// EF can't model declarative partitioning or the partition-maintenance function.
/// </summary>
public sealed class MigrationRunner(PostgresSettings settings, ILogger<MigrationRunner> logger)
{
    private const long AdvisoryLockKey = 727_001;

    public async Task MigrateAsync(CancellationToken ct)
    {
        // A standalone connection, not the app's NpgsqlDataSource: the data source caches the database's types
        // on first use, and must only see them after migrations have created everything.
        await using var conn = new NpgsqlConnection(settings.ConnectionString);
        await conn.OpenAsync(ct);

        await ExecuteAsync(conn, $"SELECT pg_advisory_lock({AdvisoryLockKey})", ct);
        try
        {
            await ExecuteAsync(conn, """
                CREATE TABLE IF NOT EXISTS schema_migrations (
                    version    integer     PRIMARY KEY,
                    name       text        NOT NULL,
                    applied_at timestamptz NOT NULL DEFAULT now())
                """, ct);

            var applied = new HashSet<int>();
            await using (var cmd = new NpgsqlCommand("SELECT version FROM schema_migrations", conn))
            await using (var reader = await cmd.ExecuteReaderAsync(ct))
            {
                while (await reader.ReadAsync(ct))
                    applied.Add(reader.GetInt32(0));
            }

            foreach (var (version, name, sql) in LoadScripts())
            {
                if (applied.Contains(version))
                    continue;

                await using var tx = await conn.BeginTransactionAsync(ct);
                await using (var cmd = new NpgsqlCommand(sql, conn, tx))
                    await cmd.ExecuteNonQueryAsync(ct);
                await using (var cmd = new NpgsqlCommand(
                                 "INSERT INTO schema_migrations (version, name) VALUES (@v, @n)", conn, tx))
                {
                    cmd.Parameters.AddWithValue("v", version);
                    cmd.Parameters.AddWithValue("n", name);
                    await cmd.ExecuteNonQueryAsync(ct);
                }

                await tx.CommitAsync(ct);
                logger.LogInformation("Applied migration {Version:000} {Name}", version, name);
            }
        }
        finally
        {
            await ExecuteAsync(conn, $"SELECT pg_advisory_unlock({AdvisoryLockKey})", CancellationToken.None);
        }
    }

    private static IEnumerable<(int Version, string Name, string Sql)> LoadScripts()
    {
        var assembly = Assembly.GetExecutingAssembly();
        var scripts = new List<(int, string, string)>();

        foreach (var resource in assembly.GetManifestResourceNames().Where(n => n.StartsWith("migrations/")))
        {
            var name = resource["migrations/".Length..];
            var digits = new string(name.TakeWhile(char.IsDigit).ToArray());
            if (!int.TryParse(digits, out var version))
                throw new InvalidOperationException($"Migration '{name}' must start with a version number.");

            using var stream = assembly.GetManifestResourceStream(resource)!;
            using var reader = new StreamReader(stream);
            scripts.Add((version, name, reader.ReadToEnd()));
        }

        return scripts.OrderBy(s => s.Item1);
    }

    private static async Task ExecuteAsync(NpgsqlConnection conn, string sql, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, conn);
        await cmd.ExecuteNonQueryAsync(ct);
    }
}
