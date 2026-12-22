using Fleet.Core.Domain;

namespace Fleet.Api.Realtime;

/// <summary>
/// Newest pending point per vehicle, waiting for the next broadcast tick. Its size is bounded by the number of
/// vehicles, not by the ingest rate.
/// </summary>
public sealed class LiveUpdateBuffer
{
    private readonly Lock _gate = new();
    private Dictionary<int, LocationPoint> _pending = [];
    private DateTimeOffset _oldestReceivedAt = DateTimeOffset.MaxValue;

    /// <summary>Returns how many points were merged away because a newer one for the same vehicle won.</summary>
    public int Add(IReadOnlyList<LocationPoint> points, DateTimeOffset receivedAt)
    {
        var merged = 0;
        lock (_gate)
        {
            if (points.Count > 0 && receivedAt < _oldestReceivedAt)
                _oldestReceivedAt = receivedAt;

            foreach (var p in points)
            {
                if (_pending.TryGetValue(p.VehicleId, out var current))
                {
                    merged++;
                    if (p.RecordedAt <= current.RecordedAt)
                        continue;
                }

                _pending[p.VehicleId] = p;
            }
        }

        return merged;
    }

    /// <summary>Empties the buffer. The timestamp says how long its longest-waiting update has been here.</summary>
    public (LocationPoint[] Points, DateTimeOffset OldestReceivedAt) TakeAll()
    {
        Dictionary<int, LocationPoint> taken;
        DateTimeOffset oldest;
        lock (_gate)
        {
            if (_pending.Count == 0)
                return ([], default);
            taken = _pending;
            _pending = [];
            oldest = _oldestReceivedAt;
            _oldestReceivedAt = DateTimeOffset.MaxValue;
        }

        return (taken.Values.ToArray(), oldest);
    }
}
