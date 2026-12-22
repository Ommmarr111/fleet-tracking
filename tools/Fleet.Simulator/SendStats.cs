namespace Fleet.Simulator;

/// <summary>Per-interval client-side stats. Latency is the HTTP round trip as the device sees it.</summary>
public sealed class SendStats
{
    private readonly Lock _gate = new();
    private readonly Dictionary<string, long> _results = new();
    private readonly Dictionary<string, long> _totals = new();
    private List<double> _latenciesMs = new();
    private long _pointsSent, _overflow;

    public void Record(string result, double latencyMs, int points)
    {
        lock (_gate)
        {
            _results[result] = _results.GetValueOrDefault(result) + 1;
            _latenciesMs.Add(latencyMs);
            if (result == "202")
                _pointsSent += points;
        }
    }

    public void GeneratorOverflow(int points) => Interlocked.Add(ref _overflow, points);

    public string Snapshot(TimeSpan interval)
    {
        Dictionary<string, long> results;
        List<double> latencies;
        long points, overflow;

        lock (_gate)
        {
            results = new Dictionary<string, long>(_results);
            latencies = _latenciesMs;
            points = _pointsSent;
            foreach (var (k, v) in _results)
                _totals[k] = _totals.GetValueOrDefault(k) + v;
            _results.Clear();
            _latenciesMs = new List<double>(latencies.Count);
            _pointsSent = 0;
        }

        overflow = Interlocked.Exchange(ref _overflow, 0);
        latencies.Sort();

        var codes = string.Join(' ', results.OrderBy(r => r.Key).Select(r => $"{r.Key}:{r.Value}"));
        return $"accepted {points / interval.TotalSeconds,7:0} pts/s | {codes,-40} | " +
               $"p50 {Percentile(latencies, 0.50),6:0.0} ms  p95 {Percentile(latencies, 0.95),6:0.0} ms  " +
               $"max {(latencies.Count > 0 ? latencies[^1] : 0),6:0.0} ms" +
               (overflow > 0 ? $" | client overflow {overflow} pts" : "");
    }

    public string Totals()
    {
        lock (_gate)
        {
            foreach (var (k, v) in _results)
                _totals[k] = _totals.GetValueOrDefault(k) + v;
            _results.Clear();
            return string.Join(' ', _totals.OrderBy(r => r.Key).Select(r => $"{r.Key}:{r.Value}"));
        }
    }

    private static double Percentile(List<double> sorted, double p) =>
        sorted.Count == 0 ? 0 : sorted[Math.Min(sorted.Count - 1, (int)Math.Ceiling(p * sorted.Count) - 1)];
}
