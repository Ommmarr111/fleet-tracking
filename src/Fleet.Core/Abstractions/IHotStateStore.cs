using Fleet.Core.Domain;

namespace Fleet.Core.Abstractions;

/// <summary>Latest known position per vehicle.</summary>
public interface IHotStateStore
{
    /// <summary>
    /// Stores each point only if it is newer than what is stored for that vehicle, so late or out-of-order
    /// batches never move a vehicle backwards. Returns the points that actually advanced the state.
    /// </summary>
    Task<IReadOnlyList<LocationPoint>> UpsertLatestAsync(IReadOnlyList<LocationPoint> points);

    Task<IReadOnlyList<LocationPoint>> GetAsync(IReadOnlyCollection<int> vehicleIds);

    /// <summary>Vehicles that reported at or after <paramref name="since"/>, most recent first.</summary>
    Task<IReadOnlyList<LocationPoint>> GetActiveAsync(DateTimeOffset since, int limit);

    /// <summary>
    /// Vehicles within the radius, closest first. Vehicles silent since before <paramref name="activeSince"/> are
    /// left out and removed from the live indexes until they report again, so always pass the same activity window.
    /// </summary>
    Task<IReadOnlyList<NearbyVehicle>> GetNearbyAsync(
        GeoCoordinate center, double radiusMeters, DateTimeOffset activeSince, int limit);
}
