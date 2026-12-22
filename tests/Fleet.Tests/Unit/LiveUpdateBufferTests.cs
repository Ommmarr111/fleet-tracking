using Fleet.Api.Realtime;
using Fleet.Core.Domain;

namespace Fleet.Tests.Unit;

public class LiveUpdateBufferTests
{
    private static readonly DateTimeOffset T0 = new(2026, 12, 22, 12, 0, 0, TimeSpan.Zero);

    private static LocationPoint At(int vehicleId, int second) =>
        new(vehicleId, T0.AddSeconds(second), 52, 13, null, null);

    [Fact]
    public void Reports_when_the_longest_waiting_update_was_received()
    {
        var buffer = new LiveUpdateBuffer();
        buffer.Add([At(1, 1)], T0.AddSeconds(5));
        buffer.Add([At(1, 2)], T0.AddSeconds(6)); // supersedes the point, but the group has waited since second 5
        Assert.Equal(T0.AddSeconds(5), buffer.TakeAll().OldestReceivedAt);

        buffer.Add([At(1, 3)], T0.AddSeconds(7));
        Assert.Equal(T0.AddSeconds(7), buffer.TakeAll().OldestReceivedAt);
    }

    [Fact]
    public void Keeps_only_the_newest_point_per_vehicle_and_empties_on_take()
    {
        var buffer = new LiveUpdateBuffer();

        Assert.Equal(0, buffer.Add([At(1, 1), At(2, 1)], T0));
        Assert.Equal(1, buffer.Add([At(1, 3)], T0));

        Assert.Equal([At(1, 3), At(2, 1)], buffer.TakeAll().Points.OrderBy(p => p.VehicleId));
        Assert.Empty(buffer.TakeAll().Points);
    }

    [Fact]
    public void Points_put_back_after_a_failed_send_do_not_overwrite_newer_ones()
    {
        var buffer = new LiveUpdateBuffer();
        buffer.Add([At(1, 1), At(2, 1)], T0);
        var failed = buffer.TakeAll().Points;

        buffer.Add([At(1, 5)], T0);
        buffer.Add(failed, T0);

        Assert.Equal([At(1, 5), At(2, 1)], buffer.TakeAll().Points.OrderBy(p => p.VehicleId));
    }
}
