namespace Fleet.Core.Domain;

public readonly record struct GeoCoordinate(double Lat, double Lon);

public sealed record Geofence(long Id, string Name, IReadOnlyList<GeoCoordinate> Polygon);

/// <summary>A vehicle's live position and its distance from the search center.</summary>
public sealed record NearbyVehicle(LocationPoint Position, double DistanceMeters);

/// <summary>One vehicle's presence in a searched area and time window.</summary>
/// <param name="ClosestMeters">Closest distance to the search point; null for polygon searches.</param>
public sealed record VehicleVisit(
    int VehicleId, DateTimeOffset FirstSeen, DateTimeOffset LastSeen, long Points, double? ClosestMeters);
