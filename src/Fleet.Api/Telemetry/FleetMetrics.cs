using System.Diagnostics.Metrics;
using Fleet.Core.Abstractions;

namespace Fleet.Api.Telemetry;

/// <summary>
/// Pipeline metrics, exposed twice: as Prometheus series on /metrics for scraping and history, and as a
/// one-minute summary on /api/v1/stats for people, the dashboard and the load tests.
/// </summary>
public sealed class FleetMetrics
{
    public const string MeterName = "Fleet.Api";

    private readonly Meter _meter;
    private readonly Counter<long> _batches;
    private readonly Counter<long> _pointsAccepted;
    private readonly Counter<long> _pointsPersisted;
    private readonly Counter<long> _duplicateBatchesPersist;
    private readonly Counter<long> _persistFailedPoints;
    private readonly Histogram<double> _flushDuration;
    private readonly Histogram<double> _flushPhase;
    private readonly Histogram<int> _flushPoints;
    private readonly Counter<long> _liveDropped;
    private readonly Counter<long> _liveBroadcast;
    private readonly Counter<long> _dedupUnavailable;
    private readonly Counter<long> _liveCoalesced;
    private readonly Histogram<double> _broadcastLag;
    private readonly Counter<long> _etaRequests;
    private readonly Counter<long> _tripsArrived;
    private readonly Histogram<double> _etaError;

    private readonly RollingWindow _flushMs;
    private readonly RollingWindow _claimMs;
    private readonly RollingWindow _copyMs;
    private readonly RollingWindow _commitMs;
    private readonly RollingWindow _broadcastLagMs;
    private long _persistedTotal, _failedTotal, _droppedTotal, _broadcastTotal, _coalescedTotal, _dedupUnavailableTotal;

    private Func<int> _persistDepth = () => 0;
    private Func<int> _liveDepth = () => 0;
    private Func<int> _redisCircuit = () => 0;

    public FleetMetrics(IMeterFactory meterFactory, TimeProvider time)
    {
        _flushMs = new RollingWindow(time);
        _claimMs = new RollingWindow(time);
        _copyMs = new RollingWindow(time);
        _commitMs = new RollingWindow(time);
        _broadcastLagMs = new RollingWindow(time);

        _meter = meterFactory.Create(MeterName);
        _batches = _meter.CreateCounter<long>("fleet.ingest.batches", description: "Ingest requests by result");
        _pointsAccepted = _meter.CreateCounter<long>("fleet.ingest.points_accepted");
        _pointsPersisted = _meter.CreateCounter<long>("fleet.persist.points");
        _duplicateBatchesPersist = _meter.CreateCounter<long>("fleet.persist.duplicate_batches",
            description: "Duplicates that got past Redis and were stopped by Postgres");
        _persistFailedPoints = _meter.CreateCounter<long>("fleet.persist.failed_points");
        _flushDuration = _meter.CreateHistogram<double>("fleet.persist.flush.duration", unit: "s");
        _flushPhase = _meter.CreateHistogram<double>("fleet.persist.flush.phase.duration", unit: "s",
            description: "claim = batch ids, copy = rows and index maintenance, commit = WAL fsync");
        _flushPoints = _meter.CreateHistogram<int>("fleet.persist.flush.points");
        _liveDropped = _meter.CreateCounter<long>("fleet.live.dropped_points");
        _liveBroadcast = _meter.CreateCounter<long>("fleet.live.broadcast_points");
        _liveCoalesced = _meter.CreateCounter<long>("fleet.live.coalesced_points",
            description: "Updates merged into a newer one before a broadcast tick");
        _broadcastLag = _meter.CreateHistogram<double>("fleet.live.broadcast.lag", unit: "s",
            description: "Per tick: from the API receiving the oldest waiting point until the send completed");
        _dedupUnavailable = _meter.CreateCounter<long>("fleet.dedup.unavailable");
        _etaRequests = _meter.CreateCounter<long>("fleet.eta.requests");
        _tripsArrived = _meter.CreateCounter<long>("fleet.trips.arrived");
        _etaError = _meter.CreateHistogram<double>("fleet.eta.error", unit: "s",
            description: "Actual minus first estimated arrival; positive means late");
    }

    public void Batch(string result) => _batches.Add(1, new KeyValuePair<string, object?>("result", result));

    public void PointsAccepted(int count) => _pointsAccepted.Add(count);

    public void Flushed(HistoryWriteResult result, TimeSpan duration)
    {
        _pointsPersisted.Add(result.PointsWritten);
        Interlocked.Add(ref _persistedTotal, result.PointsWritten);
        _flushPoints.Record(result.PointsWritten);
        _flushDuration.Record(duration.TotalSeconds);
        _flushMs.Record(duration.TotalMilliseconds);
        RecordPhase("claim", result.Timings.Claim, _claimMs);
        RecordPhase("copy", result.Timings.Copy, _copyMs);
        RecordPhase("commit", result.Timings.Commit, _commitMs);
        if (result.DuplicateBatches > 0)
            _duplicateBatchesPersist.Add(result.DuplicateBatches);
    }

    private void RecordPhase(string phase, TimeSpan duration, RollingWindow window)
    {
        _flushPhase.Record(duration.TotalSeconds, new KeyValuePair<string, object?>("phase", phase));
        window.Record(duration.TotalMilliseconds);
    }

    public void PersistFailed(int points)
    {
        _persistFailedPoints.Add(points);
        Interlocked.Add(ref _failedTotal, points);
    }

    public void LivePointsDropped(int count)
    {
        _liveDropped.Add(count);
        Interlocked.Add(ref _droppedTotal, count);
    }

    public void LivePointsCoalesced(int count)
    {
        _liveCoalesced.Add(count);
        Interlocked.Add(ref _coalescedTotal, count);
    }

    public void Broadcast(int points, TimeSpan lag)
    {
        _liveBroadcast.Add(points);
        Interlocked.Add(ref _broadcastTotal, points);
        _broadcastLag.Record(lag.TotalSeconds);
        _broadcastLagMs.Record(lag.TotalMilliseconds);
    }

    public void EtaRequest(bool cacheHit) =>
        _etaRequests.Add(1, new KeyValuePair<string, object?>("cache", cacheHit ? "hit" : "miss"));

    public void TripArrived(double? etaErrorSeconds)
    {
        _tripsArrived.Add(1);
        if (etaErrorSeconds is { } error)
            _etaError.Record(error);
    }

    public void DedupUnavailable()
    {
        _dedupUnavailable.Add(1);
        Interlocked.Increment(ref _dedupUnavailableTotal);
    }

    public void ObserveQueues(Func<int> persistDepth, Func<int> liveDepth)
    {
        _persistDepth = persistDepth;
        _liveDepth = liveDepth;
        _meter.CreateObservableGauge("fleet.queue.persist.depth", persistDepth, unit: "{batch}");
        _meter.CreateObservableGauge("fleet.queue.live.depth", liveDepth, unit: "{batch}");
    }

    public void ObserveRedisCircuit(Func<int> state)
    {
        _redisCircuit = state;
        _meter.CreateObservableGauge("fleet.redis.circuit", state, description: "0 closed, 1 half-open, 2 open");
    }

    public FleetStats Snapshot() => new(
        PersistQueueDepth: _persistDepth(),
        LiveQueueDepth: _liveDepth(),
        RedisCircuit: _redisCircuit() switch { 0 => "closed", 1 => "half_open", _ => "open" },
        FlushMs: _flushMs.Summarize(),
        FlushClaimMs: _claimMs.Summarize(),
        FlushCopyMs: _copyMs.Summarize(),
        FlushCommitMs: _commitMs.Summarize(),
        BroadcastLagMs: _broadcastLagMs.Summarize(),
        PointsPersisted: Interlocked.Read(ref _persistedTotal),
        PointsLost: Interlocked.Read(ref _failedTotal),
        LivePointsBroadcast: Interlocked.Read(ref _broadcastTotal),
        LivePointsCoalesced: Interlocked.Read(ref _coalescedTotal),
        LivePointsDropped: Interlocked.Read(ref _droppedTotal),
        DedupBypassed: Interlocked.Read(ref _dedupUnavailableTotal));
}

/// <summary>Durations cover the last minute; totals count from process start.</summary>
public sealed record FleetStats(
    int PersistQueueDepth,
    int LiveQueueDepth,
    string RedisCircuit,
    WindowSummary FlushMs,
    WindowSummary FlushClaimMs,
    WindowSummary FlushCopyMs,
    WindowSummary FlushCommitMs,
    WindowSummary BroadcastLagMs,
    long PointsPersisted,
    long PointsLost,
    long LivePointsBroadcast,
    long LivePointsCoalesced,
    long LivePointsDropped,
    long DedupBypassed);
