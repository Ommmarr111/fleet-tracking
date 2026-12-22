using System.ComponentModel.DataAnnotations;

namespace Fleet.Api.Ingestion;

public sealed class IngestionOptions
{
    public const string Section = "Ingestion";

    [Range(1, 10_000)]
    public int MaxPointsPerBatch { get; set; } = 1000;

    /// <summary>Capacity in batches. When full, the API waits up to EnqueueTimeoutMs and then returns 503.</summary>
    [Range(1, 1_000_000)]
    public int PersistChannelCapacity { get; set; } = 1000;

    /// <summary>Capacity in batches. When full, the oldest batch is dropped: live data only needs the latest.</summary>
    [Range(1, 1_000_000)]
    public int LiveChannelCapacity { get; set; } = 1000;

    [Range(0, 10_000)]
    public int EnqueueTimeoutMs { get; set; } = 100;

    /// <summary>A flush happens at this many points or after FlushIntervalMs, whichever comes first.</summary>
    [Range(1, 1_000_000)]
    public int FlushMaxPoints { get; set; } = 5000;

    [Range(1, 60_000)]
    public int FlushIntervalMs { get; set; } = 250;

    [Range(1, 24 * 30)]
    public int MaxPastAgeHours { get; set; } = 72;

    [Range(0, 3600)]
    public int MaxFutureSkewSeconds { get; set; } = 300;

    [Range(1, 1_000_000)]
    public int LiveMaxPointsPerDrain { get; set; } = 5000;

    /// <summary>Each SignalR group gets at most one message per interval.</summary>
    [Range(50, 10_000)]
    public int LiveBroadcastIntervalMs { get; set; } = 500;

    public TimeSpan MaxPastAge => TimeSpan.FromHours(MaxPastAgeHours);
}
