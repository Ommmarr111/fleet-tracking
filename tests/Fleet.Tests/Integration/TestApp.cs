using System.Diagnostics.Metrics;
using System.Net.Http.Json;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http.Connections;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.AspNetCore.SignalR.Client;
using Microsoft.Extensions.DependencyInjection;

namespace Fleet.Tests.Integration;

/// <summary>One real API instance. Create two to test scale-out.</summary>
public sealed class TestApp(InfraFixture infra, params (string Key, string Value)[] settings)
    : WebApplicationFactory<Program>
{
    protected override void ConfigureWebHost(IWebHostBuilder builder)
    {
        builder.UseSetting("ConnectionStrings:Postgres", infra.PostgresConnectionString);
        builder.UseSetting("ConnectionStrings:Redis", infra.RedisConnectionString);
        builder.UseSetting("Ingestion:FlushIntervalMs", "50");
        foreach (var (key, value) in settings)
            builder.UseSetting(key, value);
    }

    public HubConnection Hub() => new HubConnectionBuilder()
        .WithUrl(new Uri(Server.BaseAddress, "/hubs/fleet"), o =>
        {
            o.Transports = HttpTransportType.LongPolling; // TestServer has no real sockets
            o.HttpMessageHandlerFactory = _ => Server.CreateHandler();
        })
        .Build();

    /// <summary>Sums this instance's counters only; other apps in the test process use the same meter name.</summary>
    public Func<string, long> CaptureCounters()
    {
        var factory = Services.GetRequiredService<IMeterFactory>();
        var totals = new System.Collections.Concurrent.ConcurrentDictionary<string, long>();
        var listener = new MeterListener
        {
            InstrumentPublished = (instrument, l) =>
            {
                if (ReferenceEquals(instrument.Meter.Scope, factory))
                    l.EnableMeasurementEvents(instrument);
            },
        };
        listener.SetMeasurementEventCallback<long>((instrument, value, _, _) =>
            totals.AddOrUpdate(instrument.Name, value, (_, sum) => sum + value));
        listener.Start();
        return name => totals.GetValueOrDefault(name);
    }

    public static Task<HttpResponseMessage> IngestAsync(HttpClient client, Guid batchId, int vehicleId,
        DateTimeOffset ts, double lat, double lon, double speedKmh, CancellationToken ct) =>
        client.PostAsJsonAsync("/api/v1/ingest/batches", new
        {
            batchId,
            points = new[] { new { vehicleId, ts, lat, lon, speedKmh, heading = 90 } },
        }, ct);

    public static async Task EventuallyAsync(Func<Task<bool>> condition, string what, CancellationToken ct)
    {
        for (var i = 0; i < 100; i++)
        {
            if (await condition())
                return;
            await Task.Delay(100, ct);
        }

        Assert.Fail($"Timed out waiting until {what}.");
    }
}
