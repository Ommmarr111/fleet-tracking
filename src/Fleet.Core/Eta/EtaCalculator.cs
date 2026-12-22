namespace Fleet.Core.Eta;

/// <summary>Straight-line distance over rolling average speed. No road network, so it is optimistic in cities.</summary>
public static class EtaCalculator
{
    /// <param name="averageSpeedKmh">Null when the vehicle hasn't reported any speed recently.</param>
    /// <param name="minSpeedKmh">Floor, so a stopped vehicle gets a long ETA instead of an infinite one.</param>
    /// <param name="defaultSpeedKmh">Used when there is no average.</param>
    public static (TimeSpan Duration, double SpeedKmh) Estimate(
        double distanceMeters, double? averageSpeedKmh, double minSpeedKmh, double defaultSpeedKmh)
    {
        var speed = Math.Max(averageSpeedKmh ?? defaultSpeedKmh, minSpeedKmh);
        return (TimeSpan.FromHours(distanceMeters / 1000 / speed), speed);
    }
}
