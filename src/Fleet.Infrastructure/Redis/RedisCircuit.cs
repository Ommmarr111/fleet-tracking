using System.ComponentModel.DataAnnotations;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using StackExchange.Redis;

namespace Fleet.Infrastructure.Redis;

public sealed class RedisCircuitOptions
{
    public const string Section = "RedisCircuit";

    /// <summary>How long a request waits for Redis before going on without it.</summary>
    [Range(1, 10_000)]
    public int TimeoutMs { get; set; } = 100;

    /// <summary>Consecutive failures that open the circuit.</summary>
    [Range(1, 1000)]
    public int FailureThreshold { get; set; } = 3;

    /// <summary>How long Redis is skipped before one call is let through to probe it.</summary>
    [Range(1, 600_000)]
    public int OpenMs { get; set; } = 5000;
}

public enum RedisCircuitState
{
    Closed = 0,
    HalfOpen = 1,
    Open = 2,
}

/// <summary>
/// Short timeout plus circuit breaker for Redis calls that must never hold up the ingest path. After a few
/// failures in a row, calls are skipped without touching Redis; then one probe at a time checks if it is back.
///
/// A timed-out command isn't cancelled and may still run in Redis. Callers must tolerate that, which dedup does:
/// Postgres has the final say.
/// </summary>
public sealed class RedisCircuit(
    IOptions<RedisCircuitOptions> options, TimeProvider time, ILogger<RedisCircuit> logger)
{
    private readonly TimeSpan _timeout = TimeSpan.FromMilliseconds(options.Value.TimeoutMs);
    private readonly TimeSpan _openFor = TimeSpan.FromMilliseconds(options.Value.OpenMs);
    private readonly int _threshold = options.Value.FailureThreshold;

    private readonly Lock _gate = new();
    private RedisCircuitState _state;
    private int _failures;
    private long _openedAt;

    public RedisCircuitState State
    {
        get
        {
            lock (_gate)
                return _state;
        }
    }

    /// <summary>
    /// Returns (false, default) if Redis was skipped, too slow or failing. Only the caller's own cancellation
    /// and non-Redis errors are thrown.
    /// </summary>
    /// <param name="timeout">Overrides the default for background work that can wait longer than a request.</param>
    public async Task<(bool Ok, T? Value)> TryAsync<T>(
        Func<Task<T>> call, TimeSpan? timeout = null, CancellationToken ct = default)
    {
        if (!TryEnter(out var isProbe))
            return (false, default);

        try
        {
            var value = await call().WaitAsync(timeout ?? _timeout, ct);
            OnSuccess(isProbe);
            return (true, value);
        }
        // The Redis client cancels its pending commands when a connection dies. That is an outage, not our caller.
        catch (Exception ex) when (ex is RedisException or TimeoutException ||
                                   ex is OperationCanceledException && !ct.IsCancellationRequested)
        {
            OnFailure(isProbe, ex);
            return (false, default);
        }
        catch
        {
            // Says nothing about Redis (the client hung up, for example), but a probe must not stay pending forever.
            if (isProbe)
                Reopen();
            throw;
        }
    }

    private bool TryEnter(out bool isProbe)
    {
        lock (_gate)
        {
            isProbe = false;
            if (_state == RedisCircuitState.Closed)
                return true;
            if (_state == RedisCircuitState.HalfOpen || time.GetElapsedTime(_openedAt) < _openFor)
                return false;

            _state = RedisCircuitState.HalfOpen;
            isProbe = true;
            return true;
        }
    }

    private void OnSuccess(bool isProbe)
    {
        lock (_gate)
        {
            // A slow success that started before the circuit opened doesn't close it; only the probe does.
            if (!isProbe && _state != RedisCircuitState.Closed)
                return;
            _failures = 0;
            _state = RedisCircuitState.Closed;
        }

        if (isProbe)
            logger.LogInformation("Redis is back; circuit closed");
    }

    private void OnFailure(bool isProbe, Exception ex)
    {
        lock (_gate)
        {
            if (isProbe)
            {
                Open();
                return;
            }

            if (_state != RedisCircuitState.Closed || ++_failures < _threshold)
                return;
            Open();
        }

        // Logged once per outage, not once per request.
        logger.LogWarning(ex, "Redis circuit opened after {Failures} failures; retrying every {OpenFor}",
            _threshold, _openFor);
    }

    private void Reopen()
    {
        lock (_gate)
            Open();
    }

    private void Open()
    {
        _failures = 0;
        _state = RedisCircuitState.Open;
        _openedAt = time.GetTimestamp();
    }
}
