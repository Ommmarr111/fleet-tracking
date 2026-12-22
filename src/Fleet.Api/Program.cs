using Fleet.Api.Ingestion;
using Fleet.Api.Realtime;
using Fleet.Api.Spatial;
using Fleet.Api.Startup;
using Fleet.Api.Telemetry;
using Fleet.Api.Trips;
using Fleet.Infrastructure;
using Fleet.Infrastructure.Postgres;
using Fleet.Infrastructure.Redis;
using Microsoft.Extensions.Options;
using OpenTelemetry.Metrics;
using StackExchange.Redis;

var builder = WebApplication.CreateBuilder(args);

// Time to drain the persist channel on shutdown.
builder.Services.Configure<HostOptions>(o => o.ShutdownTimeout = TimeSpan.FromSeconds(20));

builder.Services.AddOptions<IngestionOptions>()
    .BindConfiguration(IngestionOptions.Section)
    .ValidateDataAnnotations()
    .ValidateOnStart();

builder.Services.AddOptions<EtaOptions>()
    .BindConfiguration(EtaOptions.Section)
    .ValidateDataAnnotations()
    .ValidateOnStart();

builder.Services.AddOptions<RetentionOptions>()
    .BindConfiguration(RetentionOptions.Section)
    .ValidateDataAnnotations()
    .Validate<IOptions<IngestionOptions>>((retention, ingestion) =>
            TimeSpan.FromDays(Math.Min(retention.HistoryDays, retention.IngestBatchDays)) >=
            ingestion.Value.MaxPastAge + TimeSpan.FromDays(1),
        "Retention periods must be at least one day longer than Ingestion:MaxPastAgeHours.")
    .ValidateOnStart();

builder.Services.AddSingleton(TimeProvider.System);
builder.Services.AddFleetInfrastructure(builder.Configuration);

builder.Services.AddSingleton<FleetMetrics>();
builder.Services.AddSingleton<IngestChannels>();
builder.Services.AddSingleton<LiveUpdateBuffer>();
builder.Services.AddSingleton<TripService>();
builder.Services.AddSingleton<DatabaseInitializer>();

builder.Services.AddHostedService<HistoryFlushService>();
builder.Services.AddHostedService<LiveFanoutService>();
builder.Services.AddHostedService<LiveBroadcastService>();
builder.Services.AddHostedService<PartitionMaintenanceService>();

// The backplane opens its own Redis connection, so pub/sub traffic can't delay dedup and hot-state commands.
builder.Services.AddSignalR().AddStackExchangeRedis(
    builder.Configuration.GetConnectionString("Redis")!,
    o => o.Configuration.ChannelPrefix = RedisChannel.Literal("fleet"));
builder.Services.ConfigureHttpJsonOptions(o =>
    o.SerializerOptions.TypeInfoResolverChain.Insert(0, FleetJsonContext.Default));

builder.Services.AddOpenTelemetry().WithMetrics(m => m
    .AddMeter(FleetMetrics.MeterName, "Microsoft.AspNetCore.Hosting", "System.Runtime")
    .AddPrometheusExporter());

builder.Services.AddHealthChecks()
    .AddCheck<PostgresHealthCheck>("postgres")
    .AddCheck<RedisHealthCheck>("redis");

var app = builder.Build();

var redisCircuit = app.Services.GetRequiredService<RedisCircuit>();
app.Services.GetRequiredService<FleetMetrics>().ObserveRedisCircuit(() => (int)redisCircuit.State);

await app.Services.GetRequiredService<DatabaseInitializer>().InitializeAsync(app.Lifetime.ApplicationStopping);

// The dashboard: one static page.
app.UseDefaultFiles();
app.UseStaticFiles();

app.MapIngestEndpoints();
app.MapSpatialEndpoints();
app.MapTripEndpoints();
app.MapHub<FleetHub>("/hubs/fleet");
app.MapHealthChecks("/health");
app.MapPrometheusScrapingEndpoint("/metrics");
app.MapGet("/api/v1/stats", (FleetMetrics metrics) => metrics.Snapshot());

app.Run();

public partial class Program;
