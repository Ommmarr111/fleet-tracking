namespace Fleet.Core.Domain;

public static class TripStatus
{
    public const string Active = "active";
    public const string Arrived = "arrived";
    public const string Cancelled = "cancelled";
}

public sealed record Trip(
    long Id,
    int VehicleId,
    long DestinationGeofenceId,
    string Status,
    DateTimeOffset StartedAt,
    DateTimeOffset? InitialEstimatedArrivalAt,
    DateTimeOffset? ArrivedAt)
{
    /// <summary>Actual minus estimated arrival. Positive means later than first estimated.</summary>
    public double? EtaErrorSeconds => (ArrivedAt - InitialEstimatedArrivalAt)?.TotalSeconds;
}
