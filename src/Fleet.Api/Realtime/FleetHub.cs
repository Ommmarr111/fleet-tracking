using Fleet.Core.Abstractions;
using Fleet.Core.Domain;
using Microsoft.AspNetCore.SignalR;

namespace Fleet.Api.Realtime;

public interface IFleetClient
{
    Task Position(LocationPoint point);

    Task Positions(IReadOnlyList<LocationPoint> points);
}

/// <summary>
/// Subscribe methods return a snapshot of the latest state. That is the reconnect story: SignalR groups belong to
/// a connection ID, and a reconnect gets a new one. So the client calls Subscribe* again in onreconnected and is
/// immediately caught up, with no replay protocol.
///
/// The group is joined before the snapshot is read, so no update falls into the gap. The cost is that an update
/// may arrive older than the snapshot, so clients keep the point with the highest recordedAt per vehicle.
/// </summary>
public sealed class FleetHub(IHotStateStore hotState, TimeProvider time) : Hub<IFleetClient>
{
    public const string AllGroup = "all";
    public const int MaxVehiclesPerCall = 500;
    public const int MaxSnapshotVehicles = 5000;
    public static readonly TimeSpan ActiveWindow = TimeSpan.FromMinutes(10);

    public static string VehicleGroup(int vehicleId) => $"veh:{vehicleId}";

    public async Task<IReadOnlyList<LocationPoint>> SubscribeVehicles(int[] vehicleIds)
    {
        var ids = ValidateIds(vehicleIds);
        await Task.WhenAll(ids.Select(id => Groups.AddToGroupAsync(Context.ConnectionId, VehicleGroup(id))));
        return await hotState.GetAsync(ids);
    }

    public Task UnsubscribeVehicles(int[] vehicleIds) =>
        Task.WhenAll(ValidateIds(vehicleIds)
            .Select(id => Groups.RemoveFromGroupAsync(Context.ConnectionId, VehicleGroup(id))));

    public async Task<IReadOnlyList<LocationPoint>> SubscribeAll()
    {
        await Groups.AddToGroupAsync(Context.ConnectionId, AllGroup);
        return await hotState.GetActiveAsync(time.GetUtcNow() - ActiveWindow, MaxSnapshotVehicles);
    }

    public Task UnsubscribeAll() => Groups.RemoveFromGroupAsync(Context.ConnectionId, AllGroup);

    private static int[] ValidateIds(int[] vehicleIds)
    {
        if (vehicleIds.Length > MaxVehiclesPerCall)
            throw new HubException($"At most {MaxVehiclesPerCall} vehicles per call.");
        return vehicleIds.Where(id => id > 0).Distinct().ToArray();
    }
}
