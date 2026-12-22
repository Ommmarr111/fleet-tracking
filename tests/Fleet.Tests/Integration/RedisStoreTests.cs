using Fleet.Core.Abstractions;
using Fleet.Core.Domain;
using Fleet.Infrastructure.Redis;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace Fleet.Tests.Integration;

public class RedisStoreTests(InfraFixture infra)
{
    private readonly RedisHotStateStore _hot = new(infra.Redis);

    private readonly RedisBatchDeduplicator _dedup = new(infra.Redis, Options.Create(new DedupOptions()),
        new RedisCircuit(Options.Create(new RedisCircuitOptions()), TimeProvider.System, NullLogger<RedisCircuit>.Instance));

    private static int NewVehicleId() => Random.Shared.Next(100_000, int.MaxValue);

    [Fact]
    public async Task Hot_state_ignores_out_of_order_points()
    {
        var id = NewVehicleId();
        var t0 = DateTimeOffset.UtcNow;
        var newer = new LocationPoint(id, t0, 52.5, 13.4, 50, 90);
        var older = new LocationPoint(id, t0.AddSeconds(-5), 52.4, 13.3, 10, 180);

        Assert.Single(await _hot.UpsertLatestAsync([newer]));
        Assert.Empty(await _hot.UpsertLatestAsync([older]));

        var stored = Assert.Single(await _hot.GetAsync([id]));
        Assert.Equal(t0.ToUnixTimeMilliseconds(), stored.RecordedAt.ToUnixTimeMilliseconds());
        Assert.Equal(52.5, stored.Latitude, 6);
        Assert.Equal(13.4, stored.Longitude, 6);
        Assert.Equal(50f, stored.SpeedKmh);
    }

    [Fact]
    public async Task Hot_state_round_trips_missing_speed_and_heading()
    {
        var id = NewVehicleId();
        await _hot.UpsertLatestAsync([new LocationPoint(id, DateTimeOffset.UtcNow, 1, 2, null, null)]);

        var stored = Assert.Single(await _hot.GetAsync([id]));
        Assert.Null(stored.SpeedKmh);
        Assert.Null(stored.HeadingDeg);
    }

    [Fact]
    public async Task Hot_state_indexes_geo_and_last_seen()
    {
        var id = NewVehicleId();
        await _hot.UpsertLatestAsync([new LocationPoint(id, DateTimeOffset.UtcNow, 52.5, 13.4, 1, 1)]);

        var active = await _hot.GetActiveAsync(DateTimeOffset.UtcNow.AddMinutes(-1), 10_000);
        Assert.Contains(active, p => p.VehicleId == id);
        Assert.NotNull(await infra.Redis.GetDatabase().GeoPositionAsync(RedisKeys.VehicleGeo, id));
    }

    [Fact]
    public async Task Dedup_moves_from_reserved_to_in_flight_to_committed()
    {
        var id = Guid.NewGuid();
        var ct = TestContext.Current.CancellationToken;

        Assert.Equal(BatchReservation.Reserved, await _dedup.TryReserveAsync(id, ct));
        Assert.Equal(BatchReservation.InFlight, await _dedup.TryReserveAsync(id, ct));

        await _dedup.MarkCommittedAsync([id]);
        Assert.Equal(BatchReservation.AlreadyCommitted, await _dedup.TryReserveAsync(id, ct));
    }

    [Fact]
    public async Task Released_reservation_can_be_reserved_again()
    {
        var id = Guid.NewGuid();
        var ct = TestContext.Current.CancellationToken;

        await _dedup.TryReserveAsync(id, ct);
        await _dedup.ReleaseAsync(id);

        Assert.Equal(BatchReservation.Reserved, await _dedup.TryReserveAsync(id, ct));
    }
}
