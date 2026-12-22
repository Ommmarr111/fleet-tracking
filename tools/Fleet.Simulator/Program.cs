using System.Diagnostics;
using System.Net;
using System.Net.Http.Json;
using System.Threading.Channels;
using Fleet.Simulator;

SimulatorOptions options;
try
{
    options = SimulatorOptions.Parse(args);
}
catch (HelpRequestedException)
{
    Console.WriteLine(SimulatorOptions.Usage);
    return 0;
}
catch (Exception ex) when (ex is ArgumentException or FormatException or IndexOutOfRangeException)
{
    Console.Error.WriteLine(ex.Message);
    Console.Error.WriteLine(SimulatorOptions.Usage);
    return 1;
}

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };
if (options.DurationSeconds > 0)
    cts.CancelAfter(TimeSpan.FromSeconds(options.DurationSeconds));

using var http = new HttpClient(new SocketsHttpHandler
{
    MaxConnectionsPerServer = options.Concurrency,
    PooledConnectionLifetime = TimeSpan.FromMinutes(5),
})
{
    BaseAddress = new Uri(options.Url),
    Timeout = TimeSpan.FromSeconds(10),
};

var stats = new SendStats();
var fleet = new SimulatedFleet(options);

// Devices don't slow down because the server is slow. If the senders fall behind, extra batches are dropped
// on the client side and reported, instead of silently lowering the offered load.
var outbox = Channel.CreateBounded<BatchDto>(
    new BoundedChannelOptions(options.Concurrency * 4) { FullMode = BoundedChannelFullMode.DropWrite },
    dropped => stats.GeneratorOverflow(dropped.Points.Count));

Console.WriteLine($"Simulating {options.Vehicles} vehicles at {options.Rate} pts/s, batch {options.BatchSize}, " +
                  $"{options.Concurrency} senders, replay {options.ReplayRatio:P1} -> {options.Url}");

var senders = Enumerable.Range(0, options.Concurrency).Select(_ => SendLoopAsync()).ToArray();
var reporter = ReportLoopAsync();
var tripFollower = options.FollowTrips ? FollowTripsAsync() : Task.CompletedTask;

await GenerateAsync();
outbox.Writer.Complete();
await Task.WhenAll(senders);
await reporter;
await tripFollower;

Console.WriteLine($"Totals: {stats.Totals()}");
return 0;

async Task GenerateAsync()
{
    var random = new Random(options.Seed);
    var recent = new Queue<BatchDto>();
    var current = new List<PointDto>(options.BatchSize);
    var clock = Stopwatch.StartNew();
    long generated = 0;

    using var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(50));
    try
    {
        while (await timer.WaitForNextTickAsync(cts.Token))
        {
            // Generate what the target rate says should exist by now, so timer jitter doesn't drift the rate.
            var due = (long)(clock.Elapsed.TotalSeconds * options.Rate) - generated;
            var now = DateTimeOffset.UtcNow;

            for (var i = 0; i < due; i++)
            {
                current.Add(fleet.NextReport(now));
                if (current.Count < options.BatchSize)
                    continue;

                var batch = new BatchDto(Guid.NewGuid(), current.ToArray());
                current.Clear();
                outbox.Writer.TryWrite(batch);

                recent.Enqueue(batch);
                if (recent.Count > 256)
                    recent.Dequeue();

                if (random.NextDouble() < options.ReplayRatio)
                    outbox.Writer.TryWrite(recent.ElementAt(random.Next(recent.Count)));
            }

            generated += due;
        }
    }
    catch (OperationCanceledException)
    {
    }
}

async Task SendLoopAsync()
{
    await foreach (var batch in outbox.Reader.ReadAllAsync())
    {
        // Retries reuse the same batchId; that's what server-side idempotency exists for.
        for (var attempt = 0; attempt < 4; attempt++)
        {
            var started = Stopwatch.GetTimestamp();
            TimeSpan? retryAfter = null;
            try
            {
                using var response = await http.PostAsJsonAsync("/api/v1/ingest/batches", batch);
                var code = (int)response.StatusCode;
                stats.Record(code.ToString(), Stopwatch.GetElapsedTime(started).TotalMilliseconds, batch.Points.Count);

                if (response.StatusCode is HttpStatusCode.ServiceUnavailable or HttpStatusCode.Conflict)
                    retryAfter = response.Headers.RetryAfter?.Delta ?? TimeSpan.FromSeconds(1);
            }
            catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException)
            {
                stats.Record("error", Stopwatch.GetElapsedTime(started).TotalMilliseconds, 0);
                retryAfter = TimeSpan.FromMilliseconds(500 * (attempt + 1));
            }

            if (retryAfter is null)
                break;

            await Task.Delay(retryAfter.Value);
        }
    }
}

async Task FollowTripsAsync()
{
    var centers = new Dictionary<long, (double Lat, double Lon)>();
    using var timer = new PeriodicTimer(TimeSpan.FromSeconds(2));
    try
    {
        while (await timer.WaitForNextTickAsync(cts.Token))
        {
            try
            {
                var trips = await http.GetFromJsonAsync<List<TripDto>>("/api/v1/trips?activeOnly=true", cts.Token) ?? [];
                var destinations = new Dictionary<int, (double, double)>();
                foreach (var trip in trips)
                {
                    if (!centers.TryGetValue(trip.DestinationGeofenceId, out var center))
                    {
                        var fence = await http.GetFromJsonAsync<GeofenceDto>(
                            $"/api/v1/geofences/{trip.DestinationGeofenceId}", cts.Token);
                        center = (fence!.Polygon.Average(c => c.Lat), fence.Polygon.Average(c => c.Lon));
                        centers[trip.DestinationGeofenceId] = center;
                    }

                    destinations[trip.VehicleId] = center;
                }

                fleet.SetDestinations(destinations);
            }
            catch (Exception ex) when (ex is HttpRequestException ||
                                       ex is TaskCanceledException && !cts.IsCancellationRequested)
            {
                // The API is restarting or busy; keep the current destinations and try again.
            }
        }
    }
    catch (OperationCanceledException)
    {
    }
}

async Task ReportLoopAsync()
{
    var interval = TimeSpan.FromSeconds(1);
    using var timer = new PeriodicTimer(interval);
    try
    {
        while (await timer.WaitForNextTickAsync(cts.Token))
            Console.WriteLine(stats.Snapshot(interval));
    }
    catch (OperationCanceledException)
    {
    }
}

internal sealed record TripDto(int VehicleId, long DestinationGeofenceId);

internal sealed record GeofenceDto(List<CoordinateDto> Polygon);

internal sealed record CoordinateDto(double Lat, double Lon);
