using System.Globalization;

namespace Fleet.Simulator;

public sealed record SimulatorOptions
{
    public string Url { get; init; } = "http://localhost:5180";
    public int Vehicles { get; init; } = 500;
    public int Rate { get; init; } = 500; // points per second, total across the fleet
    public int BatchSize { get; init; } = 50;
    public int Concurrency { get; init; } = 8;
    public int DurationSeconds { get; init; } // 0 = until Ctrl+C
    public double ReplayRatio { get; init; } = 0.01; // share of batches re-sent to exercise idempotency
    public double CenterLat { get; init; } = 52.5200;
    public double CenterLon { get; init; } = 13.4050;
    public double RadiusKm { get; init; } = 15;
    public int Seed { get; init; } = 42;
    public bool FollowTrips { get; init; } = true;

    public const string Usage = """
        Fleet.Simulator [options]
          --url <url>            API base URL (default http://localhost:5180)
          --vehicles <n>         fleet size (default 500)
          --rate <n>             total points/sec (default 500)
          --batch-size <n>       points per request (default 50)
          --concurrency <n>      parallel HTTP senders (default 8)
          --duration <sec>       stop after N seconds, 0 = until Ctrl+C (default 0)
          --replay-ratio <0..1>  share of batches re-sent with the same batchId (default 0.01)
          --center <lat,lon>     area center (default 52.52,13.405)
          --radius-km <km>       area radius (default 15)
          --seed <n>             RNG seed (default 42)
          --follow-trips <bool>  vehicles with an active trip drive to its geofence (default true)
        """;

    public static SimulatorOptions Parse(string[] args)
    {
        var o = new SimulatorOptions();
        for (var i = 0; i < args.Length; i++)
        {
            string Next() => i + 1 < args.Length ? args[++i] : throw new ArgumentException($"{args[i]} needs a value");
            int Int() => int.Parse(Next(), CultureInfo.InvariantCulture);
            double Dbl() => double.Parse(Next(), CultureInfo.InvariantCulture);

            o = args[i] switch
            {
                "--url" => o with { Url = Next() },
                "--vehicles" => o with { Vehicles = Int() },
                "--rate" => o with { Rate = Int() },
                "--batch-size" => o with { BatchSize = Int() },
                "--concurrency" => o with { Concurrency = Int() },
                "--duration" => o with { DurationSeconds = Int() },
                "--replay-ratio" => o with { ReplayRatio = Dbl() },
                "--radius-km" => o with { RadiusKm = Dbl() },
                "--seed" => o with { Seed = Int() },
                "--follow-trips" => o with { FollowTrips = bool.Parse(Next()) },
                "--center" => ParseCenter(o, Next()),
                "-h" or "--help" => throw new HelpRequestedException(),
                var unknown => throw new ArgumentException($"Unknown option {unknown}"),
            };
        }

        if (o.Vehicles <= 0 || o.Rate <= 0 || o.BatchSize is <= 0 or > 1000 || o.Concurrency <= 0)
            throw new ArgumentException("vehicles, rate, concurrency must be > 0 and batch-size within 1..1000");

        return o;
    }

    private static SimulatorOptions ParseCenter(SimulatorOptions o, string value)
    {
        var parts = value.Split(',');
        return o with
        {
            CenterLat = double.Parse(parts[0], CultureInfo.InvariantCulture),
            CenterLon = double.Parse(parts[1], CultureInfo.InvariantCulture),
        };
    }
}

public sealed class HelpRequestedException : Exception;
