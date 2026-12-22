using System.Net;
using System.Net.Http.Json;
using System.Threading.Channels;
using Fleet.Api.Ingestion;
using Fleet.Core.Domain;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http.Connections;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.AspNetCore.SignalR.Client;

namespace Fleet.Tests.Integration;

/// <summary>End to end through the real host: HTTP ingest, both channels, COPY, Redis and SignalR.</summary>
public sealed class IngestPipelineTests(InfraFixture infra) : IAsyncDisposable
{
    private readonly WebApplicationFactory<Program> _app = new WebApplicationFactory<Program>()
        .WithWebHostBuilder(b =>
        {
            b.UseSetting("ConnectionStrings:Postgres", infra.PostgresConnectionString);
            b.UseSetting("ConnectionStrings:Redis", infra.RedisConnectionString);
            b.UseSetting("Ingestion:FlushIntervalMs", "50");
        });

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public ValueTask DisposeAsync() => _app.DisposeAsync();

    private static object Body(Guid batchId, int vehicleId, DateTimeOffset ts, double lat = 52.52) => new
    {
        batchId,
        points = new[] { new { vehicleId, ts, lat, lon = 13.405, speedKmh = 40.0, heading = 90 } },
    };

    private HubConnection Hub() => new HubConnectionBuilder()
        .WithUrl(new Uri(_app.Server.BaseAddress, "/hubs/fleet"), o =>
        {
            o.Transports = HttpTransportType.LongPolling; // TestServer has no real sockets
            o.HttpMessageHandlerFactory = _ => _app.Server.CreateHandler();
        })
        .Build();

    private async Task<long> WaitForRowsAsync(Guid batchId, long expected)
    {
        for (var i = 0; i < 50; i++)
        {
            var rows = await infra.CountAsync("SELECT count(*) FROM location_history WHERE batch_id = @b",
                ("b", batchId));
            if (rows >= expected)
                return rows;
            await Task.Delay(100, Ct);
        }

        return await infra.CountAsync("SELECT count(*) FROM location_history WHERE batch_id = @b", ("b", batchId));
    }

    [Fact]
    public async Task Batch_is_persisted_once_and_retries_are_deduplicated()
    {
        var client = _app.CreateClient();
        var batchId = Guid.NewGuid();
        var body = Body(batchId, 11, DateTimeOffset.UtcNow);

        var first = await client.PostAsJsonAsync("/api/v1/ingest/batches", body, Ct);
        Assert.Equal(HttpStatusCode.Accepted, first.StatusCode);

        var retry = await client.PostAsJsonAsync("/api/v1/ingest/batches", body, Ct);
        Assert.Contains(retry.StatusCode, new[] { HttpStatusCode.Conflict, HttpStatusCode.OK });

        Assert.Equal(1, await WaitForRowsAsync(batchId, 1));

        // Once committed, a retry is reported as a duplicate and nothing more is written.
        var afterCommit = await client.PostAsJsonAsync("/api/v1/ingest/batches", body, Ct);
        Assert.Equal(HttpStatusCode.OK, afterCommit.StatusCode);
        Assert.Equal(1, await WaitForRowsAsync(batchId, 1));
    }

    [Fact]
    public async Task Invalid_batch_is_rejected_whole()
    {
        var response = await _app.CreateClient().PostAsJsonAsync("/api/v1/ingest/batches",
            Body(Guid.NewGuid(), 12, DateTimeOffset.UtcNow.AddDays(-10)), Ct);

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
    }

    [Fact]
    public async Task Subscriber_gets_live_updates_and_a_snapshot_after_reconnect()
    {
        var client = _app.CreateClient();
        var vehicleId = Random.Shared.Next(200_000, 300_000);
        var received = Channel.CreateUnbounded<LocationPoint>();

        await using (var live = Hub())
        {
            live.On<LocationPoint>("Position", p => received.Writer.TryWrite(p));
            await live.StartAsync(Ct);
            var empty = await live.InvokeAsync<List<LocationPoint>>("SubscribeVehicles", new[] { vehicleId }, Ct);
            Assert.Empty(empty);

            var ts = DateTimeOffset.UtcNow;
            await client.PostAsJsonAsync("/api/v1/ingest/batches", Body(Guid.NewGuid(), vehicleId, ts, lat: 52.6), Ct);

            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Ct);
            timeout.CancelAfter(TimeSpan.FromSeconds(10));
            var pushed = await received.Reader.ReadAsync(timeout.Token);
            Assert.Equal(vehicleId, pushed.VehicleId);
            Assert.Equal(52.6, pushed.Latitude, 6);
        }

        // A brand-new connection (what a reconnect is to the server) is caught up right away from Redis.
        await using var reconnected = Hub();
        await reconnected.StartAsync(Ct);
        var snapshot = await reconnected.InvokeAsync<List<LocationPoint>>("SubscribeVehicles", new[] { vehicleId }, Ct);

        var latest = Assert.Single(snapshot);
        Assert.Equal(52.6, latest.Latitude, 6);
    }
}
