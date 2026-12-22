using System.Diagnostics.Metrics;
using Fleet.Api.Ingestion;
using Fleet.Api.Realtime;
using Fleet.Api.Telemetry;
using Fleet.Core.Abstractions;
using Fleet.Core.Domain;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace Fleet.Tests.Unit;

public class LiveFanoutServiceTests
{
    [Fact]
    public async Task Survives_commands_cancelled_by_the_redis_client()
    {
        var ct = TestContext.Current.CancellationToken;
        var meters = new ServiceCollection().AddMetrics().BuildServiceProvider().GetRequiredService<IMeterFactory>();
        var metrics = new FleetMetrics(meters, TimeProvider.System);
        var options = Options.Create(new IngestionOptions());
        var channels = new IngestChannels(options, metrics);
        var updates = new LiveUpdateBuffer();
        using var service = new LiveFanoutService(channels, new CancelsFirstCall(), updates, options, metrics,
            NullLogger<LiveFanoutService>.Instance);
        await service.StartAsync(ct);

        IngestBatch Batch(int vehicleId) => new(Guid.NewGuid(), DateTimeOffset.UtcNow,
            [new LocationPoint(vehicleId, DateTimeOffset.UtcNow, 52, 13, null, null)]);
        await channels.Live.Writer.WriteAsync(Batch(1), ct); // cancelled inside the store
        LocationPoint[] delivered = [];
        for (var i = 0; i < 100 && delivered.Length == 0; i++)
        {
            await channels.Live.Writer.WriteAsync(Batch(2), ct);
            await Task.Delay(50, ct);
            delivered = updates.TakeAll().Points;
        }

        Assert.Equal(2, Assert.Single(delivered).VehicleId);
        Assert.False(service.ExecuteTask!.IsCompleted);
        await service.StopAsync(ct);
    }

    private sealed class CancelsFirstCall : IHotStateStore
    {
        private int _calls;

        public Task<IReadOnlyList<LocationPoint>> UpsertLatestAsync(IReadOnlyList<LocationPoint> points) =>
            _calls++ == 0
                ? Task.FromCanceled<IReadOnlyList<LocationPoint>>(new CancellationToken(true))
                : Task.FromResult(points);

        public Task<IReadOnlyList<LocationPoint>> GetAsync(IReadOnlyCollection<int> vehicleIds) =>
            throw new NotSupportedException();

        public Task<IReadOnlyList<LocationPoint>> GetActiveAsync(DateTimeOffset since, int limit) =>
            throw new NotSupportedException();

        public Task<IReadOnlyList<NearbyVehicle>> GetNearbyAsync(
            GeoCoordinate center, double radiusMeters, DateTimeOffset activeSince, int limit) =>
            throw new NotSupportedException();
    }
}
