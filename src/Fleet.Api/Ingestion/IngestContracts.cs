using System.Text.Json;
using System.Text.Json.Serialization;
using Fleet.Core.Domain;

namespace Fleet.Api.Ingestion;

/// <summary>Wire format. Field names are short because ingest bandwidth grows with fleet size.</summary>
public sealed record IngestBatchRequest(Guid BatchId, List<IngestPointDto>? Points);

public sealed record IngestPointDto(
    int VehicleId, DateTimeOffset Ts, double Lat, double Lon, float? SpeedKmh, short? Heading)
{
    public LocationPoint ToDomain() => new(VehicleId, Ts, Lat, Lon, SpeedKmh, Heading);
}

public sealed record IngestResponse(Guid BatchId, string Status, int AcceptedPoints);

/// <summary>Source-generated serialization for the hot path, so request parsing doesn't rely on reflection.</summary>
[JsonSourceGenerationOptions(JsonSerializerDefaults.Web)]
[JsonSerializable(typeof(IngestBatchRequest))]
[JsonSerializable(typeof(IngestResponse))]
internal sealed partial class FleetJsonContext : JsonSerializerContext;
