namespace Fleet.Api.Telemetry;

public sealed record WindowSummary(int Count, double P50, double P95, double Max);

/// <summary>
/// Exact percentiles over the last minute, for the stats endpoint. Meant for events that happen a few times per
/// second, such as flushes and broadcast ticks, not for per-request timings.
/// </summary>
public sealed class RollingWindow(TimeProvider time)
{
    private static readonly TimeSpan Length = TimeSpan.FromMinutes(1);
    private const int MaxSamples = 10_000;

    private readonly Lock _gate = new();
    private readonly Queue<(long At, double Value)> _samples = [];

    public void Record(double value)
    {
        lock (_gate)
        {
            Trim();
            if (_samples.Count == MaxSamples)
                _samples.Dequeue();
            _samples.Enqueue((time.GetTimestamp(), value));
        }
    }

    public WindowSummary Summarize()
    {
        double[] values;
        lock (_gate)
        {
            Trim();
            values = _samples.Select(s => s.Value).ToArray();
        }

        if (values.Length == 0)
            return new WindowSummary(0, 0, 0, 0);

        Array.Sort(values);
        return new WindowSummary(values.Length, Percentile(0.50), Percentile(0.95), Percentile(1));

        // Nearest rank: always a value that really occurred.
        double Percentile(double p) => Math.Round(values[(int)Math.Ceiling(p * values.Length) - 1], 2);
    }

    private void Trim()
    {
        while (_samples.TryPeek(out var oldest) && time.GetElapsedTime(oldest.At) > Length)
            _samples.Dequeue();
    }
}
