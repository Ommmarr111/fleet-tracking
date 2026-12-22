using Fleet.Api.Ingestion;
using Fleet.Api.Telemetry;
using Fleet.Core.Domain;
using Microsoft.AspNetCore.SignalR;
using Microsoft.Extensions.Options;

namespace Fleet.Api.Realtime;

/// <summary>
/// Sends at most one message per group per tick. Every group send is a publish on the Redis backplane, so this
/// caps backplane traffic at (moving vehicles + 1) per tick per instance, however fast pings arrive.
/// If sending takes longer than a tick, updates keep merging in the buffer instead of queueing.
/// </summary>
public sealed class LiveBroadcastService(
    LiveUpdateBuffer buffer,
    IHubContext<FleetHub, IFleetClient> hub,
    IOptions<IngestionOptions> options,
    TimeProvider time,
    FleetMetrics metrics,
    ILogger<LiveBroadcastService> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(options.Value.LiveBroadcastIntervalMs), time);
        try
        {
            while (await timer.WaitForNextTickAsync(stoppingToken))
            {
                var (points, receivedAt) = buffer.TakeAll();
                if (points.Length == 0)
                    continue;

                try
                {
                    await SendAsync(points);
                    metrics.Broadcast(points.Length, time.GetUtcNow() - receivedAt);
                }
                catch (Exception ex) when (!stoppingToken.IsCancellationRequested)
                {
                    // Put them back for the next tick. Without this, a vehicle that just parked would stay at its
                    // old position on the map. Newer points win over the ones put back.
                    logger.LogWarning(ex, "Live broadcast failed for {Count} vehicles; retrying next tick", points.Length);
                    buffer.Add(points, receivedAt);
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }
    }

    private Task SendAsync(LocationPoint[] points)
    {
        var sends = new Task[points.Length + 1];
        for (var i = 0; i < points.Length; i++)
            sends[i] = hub.Clients.Group(FleetHub.VehicleGroup(points[i].VehicleId)).Position(points[i]);

        // The whole-fleet view gets one message per tick, not one per vehicle.
        sends[^1] = hub.Clients.Group(FleetHub.AllGroup).Positions(points);
        return Task.WhenAll(sends);
    }
}
