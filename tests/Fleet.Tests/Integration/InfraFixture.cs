using Fleet.Infrastructure.Postgres;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using StackExchange.Redis;
using Testcontainers.PostgreSql;
using Testcontainers.Redis;

[assembly: AssemblyFixture(typeof(Fleet.Tests.Integration.InfraFixture))]

namespace Fleet.Tests.Integration;

/// <summary>One PostGIS and one Redis container shared by every integration test in the assembly.</summary>
public sealed class InfraFixture : IAsyncLifetime
{
    private readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder("postgis/postgis:17-3.5").Build();
    private readonly RedisContainer _redis = new RedisBuilder("redis:7.4-alpine").Build();

    public string PostgresConnectionString => _postgres.GetConnectionString();
    public string RedisConnectionString => _redis.GetConnectionString() + ",abortConnect=false";

    public NpgsqlDataSource DataSource { get; private set; } = null!;
    public IConnectionMultiplexer Redis { get; private set; } = null!;

    public async ValueTask InitializeAsync()
    {
        await Task.WhenAll(_postgres.StartAsync(), _redis.StartAsync());

        await new MigrationRunner(new PostgresSettings(PostgresConnectionString),
            NullLogger<MigrationRunner>.Instance).MigrateAsync(CancellationToken.None);

        DataSource = new NpgsqlDataSourceBuilder(PostgresConnectionString).UseNetTopologySuite().Build();
        Redis = await ConnectionMultiplexer.ConnectAsync(RedisConnectionString);

        await new PartitionMaintainer(DataSource, NullLogger<PartitionMaintainer>.Instance)
            .EnsureWindowAsync(DateTimeOffset.UtcNow, TimeSpan.FromHours(72), CancellationToken.None);
    }

    public async ValueTask DisposeAsync()
    {
        Redis?.Dispose();
        if (DataSource is not null)
            await DataSource.DisposeAsync();
        await _postgres.DisposeAsync();
        await _redis.DisposeAsync();
    }

    public async Task<long> CountAsync(string sql, params (string Name, object Value)[] parameters)
    {
        await using var cmd = DataSource.CreateCommand(sql);
        foreach (var (name, value) in parameters)
            cmd.Parameters.AddWithValue(name, value);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync());
    }
}
