using System.ComponentModel.DataAnnotations;

namespace Fleet.Api.Trips;

public sealed class EtaOptions
{
    public const string Section = "Eta";

    /// <summary>Rolling average window. A vehicle silent for longer than this has no ETA.</summary>
    [Range(1, 120)]
    public int SpeedWindowMinutes { get; set; } = 10;

    [Range(0.1, 100)]
    public double MinSpeedKmh { get; set; } = 5;

    /// <summary>Used when the device reports positions but no speed.</summary>
    [Range(0.1, 200)]
    public double DefaultSpeedKmh { get; set; } = 30;

    [Range(1, 300)]
    public int CacheTtlSeconds { get; set; } = 10;
}
