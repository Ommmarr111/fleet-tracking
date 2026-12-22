namespace Fleet.Core.Domain;

/// <summary>
/// The unit of idempotency and of buffering: a batch is accepted, persisted and deduplicated as a whole.
/// May contain points from many vehicles (gateway-style uplink).
/// </summary>
public sealed record IngestBatch(Guid BatchId, DateTimeOffset ReceivedAt, LocationPoint[] Points);
