using Fleet.Core.Abstractions;
using Fleet.Infrastructure.Postgres;
using Fleet.Infrastructure.Redis;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using StackExchange.Redis;

namespace Fleet.Infrastructure;

public static class DependencyInjection
{
    public static IServiceCollection AddFleetInfrastructure(this IServiceCollection services, IConfiguration config)
    {
        var postgres = config.GetConnectionString("Postgres")
                       ?? throw new InvalidOperationException("ConnectionStrings:Postgres is missing.");
        var redis = config.GetConnectionString("Redis")
                    ?? throw new InvalidOperationException("ConnectionStrings:Redis is missing.");

        services.AddSingleton(new PostgresSettings(postgres));
        services.AddNpgsqlDataSource(postgres, b => b.UseNetTopologySuite());

        // abortConnect=false in the connection string lets the app start while Redis is down and reconnect later.
        services.AddSingleton<IConnectionMultiplexer>(_ => ConnectionMultiplexer.Connect(redis));

        services.AddOptions<DedupOptions>().BindConfiguration(DedupOptions.Section);

        services.AddOptions<RedisCircuitOptions>().BindConfiguration(RedisCircuitOptions.Section)
            .ValidateDataAnnotations().ValidateOnStart();

        services.AddSingleton<RedisCircuit>();
        services.AddSingleton<MigrationRunner>();
        services.AddSingleton<PartitionMaintainer>();
        services.AddSingleton<RetentionJob>();
        services.AddSingleton<GeofenceStore>();
        services.AddSingleton<SpatialHistoryQueries>();
        services.AddSingleton<TripStore>();
        services.AddSingleton<RedisEtaCache>();
        services.AddSingleton<IHistoryWriter, PostgresHistoryWriter>();
        services.AddSingleton<IBatchDeduplicator, RedisBatchDeduplicator>();
        services.AddSingleton<IHotStateStore, RedisHotStateStore>();

        return services;
    }
}
