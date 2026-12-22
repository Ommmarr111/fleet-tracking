namespace Fleet.Core.Domain;

/// <summary>A single position report. Also the payload pushed to live subscribers.</summary>
public readonly record struct LocationPoint(
    int VehicleId,
    DateTimeOffset RecordedAt,
    double Latitude,
    double Longitude,
    float? SpeedKmh,
    short? HeadingDeg);
