using System.Diagnostics;
using System.Net;
using System.Net.Http.Json;
using Fleet.Api.Telemetry;
using Testcontainers.Redis;

namespace Fleet.Tests.Integration;

public class RedisOutageTests(InfraFixture infra)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    /// <summary>
    /// Pausing the container is the worst case: the TCP connection stays up and commands just never get a reply,
    /// so nothing fails until something times out.
    /// </summary>
    [Fact]
    public async Task Ingest_stays_fast_while_redis_hangs_and_dedup_comes_back_afterwards()
    {
        await using var redis = new RedisBuilder("redis:7.4-alpine").Build();
        await redis.StartAsync(Ct);
        // The Redis client keeps its production timeout of 2 s: the circuit, not the client, has to keep this fast.
        await using var app = new TestApp(infra,
            ("ConnectionStrings:Redis", redis.GetConnectionString() + ",abortConnect=false,asyncTimeout=2000"),
            ("RedisCircuit:OpenMs", "1000"));
        var client = app.CreateClient();

        for (var i = 0; i < 20; i++) // warm up
            await TimedIngestAsync(client, Guid.NewGuid());
        Assert.Equal("closed", (await StatsAsync(client)).RedisCircuit);

        await redis.PauseAsync(Ct);
        var latencies = new List<double>();
        var storedDuringOutage = Guid.NewGuid();
        try
        {
            for (var i = 0; i < 100; i++)
                latencies.Add((await TimedIngestAsync(client, i == 50 ? storedDuringOutage : Guid.NewGuid())).Ms);
            Assert.NotEqual("closed", (await StatsAsync(client)).RedisCircuit);
        }
        finally
        {
            await redis.UnpauseAsync(Ct);
        }

        var summary = $"[{string.Join(", ", latencies.Select(l => l.ToString("0")))}] ms";
        // Only the calls that open the circuit, and an occasional probe, may pay the 100 ms timeout.
        Assert.True(latencies.Max() < 1000, $"slowest request too slow: {summary}");
        Assert.True(latencies.Count(l => l > 80) <= 10, $"too many slow requests: {summary}");
        Assert.True(latencies.Order().ElementAt(50) < 30, $"median too slow: {summary}");

        // Nothing was lost, and once Redis is back the fast path recognises duplicates again.
        await TestApp.EventuallyAsync(async () => await infra.CountAsync(
            "SELECT count(*) FROM location_history WHERE batch_id = @b", ("b", storedDuringOutage)) == 1,
            "the batch sent during the outage is stored", Ct);
        await TestApp.EventuallyAsync(async () =>
        {
            await TimedIngestAsync(client, Guid.NewGuid());
            return (await StatsAsync(client)).RedisCircuit == "closed";
        }, "the circuit closes", Ct);

        var after = Guid.NewGuid();
        await TimedIngestAsync(client, after);
        await TestApp.EventuallyAsync(async () =>
            (await TimedIngestAsync(client, after)).Status == HttpStatusCode.OK, "Redis reports a duplicate", Ct);
    }

    [Fact]
    public async Task Metrics_endpoint_exposes_the_pipeline()
    {
        await using var app = new TestApp(infra);
        var client = app.CreateClient();
        await TimedIngestAsync(client, Guid.NewGuid());
        await TestApp.EventuallyAsync(async () => (await StatsAsync(client)) is
            { FlushMs.Count: > 0, FlushCopyMs.Max: > 0, BroadcastLagMs.Count: > 0 }, "a flush and a broadcast happen", Ct);

        var text = await client.GetStringAsync("/metrics", Ct);
        foreach (var name in new[]
                 {
                     "fleet_queue_persist_depth", "fleet_persist_flush_duration", "fleet_persist_flush_phase_duration",
                     "fleet_live_broadcast_lag", "fleet_redis_circuit", "http_server_request_duration",
                 })
            Assert.Contains(name, text);
    }

    private static async Task<FleetStats> StatsAsync(HttpClient client) =>
        (await client.GetFromJsonAsync<FleetStats>("/api/v1/stats", Ct))!;

    private static async Task<(HttpStatusCode Status, double Ms)> TimedIngestAsync(HttpClient client, Guid batchId)
    {
        var started = Stopwatch.GetTimestamp();
        using var response = await TestApp.IngestAsync(client, batchId, 710_001, DateTimeOffset.UtcNow, 52.5, 13.4, 40, Ct);
        Assert.True((int)response.StatusCode is 202 or 200 or 409, $"unexpected {response.StatusCode}");
        return (response.StatusCode, Stopwatch.GetElapsedTime(started).TotalMilliseconds);
    }
}
