using System.Collections.Concurrent;
using Fleet.Core.Domain;
using Microsoft.AspNetCore.SignalR.Client;

namespace Fleet.Tests.Integration;

public class RealtimeScaleOutTests(InfraFixture infra)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Burst_on_one_instance_reaches_a_client_on_another_as_a_few_messages()
    {
        await using var ingestApp = new TestApp(infra);
        await using var clientApp = new TestApp(infra);
        const int vehicle = 610_001;
        const int pings = 40;
        var received = new ConcurrentQueue<LocationPoint>();

        await using var hub = clientApp.Hub();
        hub.On<LocationPoint>("Position", received.Enqueue);
        await hub.StartAsync(Ct);
        await hub.InvokeAsync<List<LocationPoint>>("SubscribeVehicles", new[] { vehicle }, Ct);

        var client = ingestApp.CreateClient();
        var t0 = DateTimeOffset.UtcNow.AddSeconds(-pings);
        var clock = System.Diagnostics.Stopwatch.StartNew();
        for (var i = 1; i <= pings; i++)
        {
            (await TestApp.IngestAsync(client, Guid.NewGuid(), vehicle, t0.AddSeconds(i), 52 + i * 0.001, 13, 40, Ct))
                .EnsureSuccessStatusCode();
        }

        await TestApp.EventuallyAsync(
            () => Task.FromResult(received.Any(p => Math.Abs(p.Latitude - (52 + pings * 0.001)) < 1e-9)),
            "the last position arrives", Ct);

        // At most one message per 500 ms tick, plus the ticks at either end of the burst.
        var maxMessages = (int)(clock.ElapsedMilliseconds / 500) + 2;
        Assert.True(received.Count <= maxMessages, $"{received.Count} messages, expected at most {maxMessages}");
        Assert.True(received.Count < pings / 2, $"{received.Count} messages for {pings} pings: not coalesced");
    }
}
