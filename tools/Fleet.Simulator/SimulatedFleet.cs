namespace Fleet.Simulator;

public sealed record PointDto(int VehicleId, DateTimeOffset Ts, double Lat, double Lon, float SpeedKmh, short Heading);

public sealed record BatchDto(Guid BatchId, IReadOnlyList<PointDto> Points);

/// <summary>
/// Vehicles drive a random walk inside a circle: heading and speed drift a little on every report, and a vehicle
/// that leaves the area turns back toward the center. Position advances by real elapsed time, so the
/// tracks stay plausible at any report rate.
/// </summary>
public sealed class SimulatedFleet
{
    private const double KmPerDegreeLat = 111.32;

    private readonly Vehicle[] _vehicles;
    private readonly Random _random;
    private readonly double _centerLat, _centerLon, _radiusKm;
    private int _next;
    private volatile IReadOnlyDictionary<int, (double Lat, double Lon)> _destinations =
        new Dictionary<int, (double, double)>();

    public SimulatedFleet(SimulatorOptions o)
    {
        _random = new Random(o.Seed);
        _centerLat = o.CenterLat;
        _centerLon = o.CenterLon;
        _radiusKm = o.RadiusKm;

        var now = DateTimeOffset.UtcNow;
        _vehicles = Enumerable.Range(1, o.Vehicles).Select(id =>
        {
            var (lat, lon) = Offset(_centerLat, _centerLon, _random.NextDouble() * 360,
                Math.Sqrt(_random.NextDouble()) * _radiusKm);
            return new Vehicle(id, lat, lon, _random.NextDouble() * 360, 20 + _random.NextDouble() * 50, now);
        }).ToArray();
    }

    /// <summary>These vehicles drive straight to their destination; all others keep wandering.</summary>
    public void SetDestinations(IReadOnlyDictionary<int, (double Lat, double Lon)> destinations) =>
        _destinations = destinations;

    /// <summary>Round-robin: the next vehicle reports its current position.</summary>
    public PointDto NextReport(DateTimeOffset now)
    {
        var v = _vehicles[_next];
        _next = (_next + 1) % _vehicles.Length;

        var dtHours = Math.Max(0, (now - v.LastReport).TotalHours);
        v.Heading = (v.Heading + (_random.NextDouble() - 0.5) * 30 + 360) % 360;
        v.SpeedKmh = Math.Clamp(v.SpeedKmh + (_random.NextDouble() - 0.5) * 10, 5, 90);
        var km = v.SpeedKmh * dtHours;

        var hasDestination = _destinations.TryGetValue(v.Id, out var destination);
        if (hasDestination)
        {
            v.Heading = Bearing(v.Lat, v.Lon, destination.Lat, destination.Lon);
            km = Math.Min(km, DistanceKm(v.Lat, v.Lon, destination.Lat, destination.Lon)); // don't overshoot
        }

        (v.Lat, v.Lon) = Offset(v.Lat, v.Lon, v.Heading, km);

        if (!hasDestination && DistanceKm(v.Lat, v.Lon, _centerLat, _centerLon) > _radiusKm)
            v.Heading = Bearing(v.Lat, v.Lon, _centerLat, _centerLon);

        v.LastReport = now;
        return new PointDto(v.Id, now, Math.Round(v.Lat, 6), Math.Round(v.Lon, 6),
            (float)Math.Round(v.SpeedKmh, 1), (short)v.Heading);
    }

    // Flat-earth approximations are fine at city scale.
    private static (double Lat, double Lon) Offset(double lat, double lon, double bearingDeg, double km)
    {
        var b = bearingDeg * Math.PI / 180;
        var dLat = km * Math.Cos(b) / KmPerDegreeLat;
        var dLon = km * Math.Sin(b) / (KmPerDegreeLat * Math.Cos(lat * Math.PI / 180));
        return (lat + dLat, lon + dLon);
    }

    private static double DistanceKm(double lat1, double lon1, double lat2, double lon2)
    {
        var dy = (lat2 - lat1) * KmPerDegreeLat;
        var dx = (lon2 - lon1) * KmPerDegreeLat * Math.Cos(lat1 * Math.PI / 180);
        return Math.Sqrt(dx * dx + dy * dy);
    }

    private static double Bearing(double lat1, double lon1, double lat2, double lon2)
    {
        var dy = lat2 - lat1;
        var dx = (lon2 - lon1) * Math.Cos(lat1 * Math.PI / 180);
        return (Math.Atan2(dx, dy) * 180 / Math.PI + 360) % 360;
    }

    private sealed class Vehicle(int id, double lat, double lon, double heading, double speedKmh, DateTimeOffset at)
    {
        public int Id { get; } = id;
        public double Lat { get; set; } = lat;
        public double Lon { get; set; } = lon;
        public double Heading { get; set; } = heading;
        public double SpeedKmh { get; set; } = speedKmh;
        public DateTimeOffset LastReport { get; set; } = at;
    }
}
