using Fleet.Api.Telemetry;

namespace Fleet.Tests.Unit;

public class RollingWindowTests
{
    [Fact]
    public void Summarizes_with_nearest_rank_percentiles()
    {
        var window = new RollingWindow(TimeProvider.System);
        Assert.Equal(new WindowSummary(0, 0, 0, 0), window.Summarize());

        for (var i = 100; i >= 1; i--)
            window.Record(i);

        Assert.Equal(new WindowSummary(100, 50, 95, 100), window.Summarize());
    }
}
