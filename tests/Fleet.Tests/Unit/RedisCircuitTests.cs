using Fleet.Infrastructure.Redis;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace Fleet.Tests.Unit;

public class RedisCircuitTests
{
    private readonly ManualTime _time = new();
    private readonly RedisCircuit _circuit;
    private int _calls;

    public RedisCircuitTests() => _circuit = new RedisCircuit(
        Options.Create(new RedisCircuitOptions { TimeoutMs = 5000, FailureThreshold = 3, OpenMs = 1000 }),
        _time, NullLogger<RedisCircuit>.Instance);

    private Task<(bool Ok, int Value)> Fail() => _circuit.TryAsync<int>(() =>
    {
        _calls++;
        return Task.FromException<int>(new TimeoutException());
    });

    private Task<(bool Ok, int Value)> Succeed() => _circuit.TryAsync(() =>
    {
        _calls++;
        return Task.FromResult(7);
    });

    private async Task OpenAsync()
    {
        for (var i = 0; i < 3; i++)
            await Fail();
        Assert.Equal(RedisCircuitState.Open, _circuit.State);
        _calls = 0;
    }

    [Fact]
    public async Task Opens_after_consecutive_failures_and_then_skips_calls()
    {
        await Fail();
        await Fail();
        Assert.Equal((true, 7), await Succeed()); // resets the count
        await Fail();
        await Fail();
        Assert.Equal(RedisCircuitState.Closed, _circuit.State);
        await Fail();
        Assert.Equal(RedisCircuitState.Open, _circuit.State);

        _calls = 0;
        Assert.False((await Succeed()).Ok);
        Assert.Equal(0, _calls);
    }

    [Fact]
    public async Task Commands_cancelled_by_the_redis_client_count_as_failures()
    {
        for (var i = 0; i < 3; i++)
        {
            Assert.False((await _circuit.TryAsync(() => Task.FromCanceled<int>(new CancellationToken(true)),
                ct: TestContext.Current.CancellationToken)).Ok);
        }

        Assert.Equal(RedisCircuitState.Open, _circuit.State);
    }

    [Fact]
    public async Task Lets_one_probe_through_and_closes_when_it_succeeds()
    {
        await OpenAsync();
        _time.Advance(TimeSpan.FromSeconds(1));

        var probeResult = new TaskCompletionSource<int>();
        var probe = _circuit.TryAsync(() => probeResult.Task, ct: TestContext.Current.CancellationToken);
        Assert.Equal(RedisCircuitState.HalfOpen, _circuit.State);
        Assert.False((await Succeed()).Ok); // everyone else still skips
        Assert.Equal(0, _calls);

        probeResult.SetResult(1);
        Assert.True((await probe).Ok);
        Assert.Equal(RedisCircuitState.Closed, _circuit.State);
    }

    [Fact]
    public async Task A_failed_or_abandoned_probe_reopens_the_circuit()
    {
        await OpenAsync();
        _time.Advance(TimeSpan.FromSeconds(1));
        await Fail();
        Assert.Equal(RedisCircuitState.Open, _circuit.State);

        _time.Advance(TimeSpan.FromSeconds(1));
        using var clientHungUp = new CancellationTokenSource();
        var probe = _circuit.TryAsync(() => new TaskCompletionSource<int>().Task, ct: clientHungUp.Token);
        await clientHungUp.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => probe);
        Assert.Equal(RedisCircuitState.Open, _circuit.State);
    }

    private sealed class ManualTime : TimeProvider
    {
        private long _ticks;
        public override long TimestampFrequency => TimeSpan.TicksPerSecond;
        public override long GetTimestamp() => _ticks;
        public void Advance(TimeSpan by) => _ticks += by.Ticks;
    }
}
