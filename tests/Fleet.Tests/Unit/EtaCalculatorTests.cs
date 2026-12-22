using Fleet.Core.Eta;

namespace Fleet.Tests.Unit;

public class EtaCalculatorTests
{
    [Theory]
    [InlineData(60.0, 60, 10)]  // normal
    [InlineData(0.0, 5, 120)]   // stopped: the floor applies
    [InlineData(null, 30, 20)]  // no speed reported: the default applies
    public void Estimates_10_km(double? averageSpeed, double expectedSpeed, double expectedMinutes)
    {
        var (duration, speed) = EtaCalculator.Estimate(10_000, averageSpeed, minSpeedKmh: 5, defaultSpeedKmh: 30);

        Assert.Equal(expectedSpeed, speed);
        Assert.Equal(expectedMinutes, duration.TotalMinutes, 3);
    }
}
