namespace Fleet.Core.Abstractions;

/// <summary>
/// Fast-path duplicate detection in front of the pipeline. Not the source of truth: the history writer
/// re-checks durably, so a failure here can only let a duplicate through to be dropped later, never lose data.
/// </summary>
public interface IBatchDeduplicator
{
    Task<BatchReservation> TryReserveAsync(Guid batchId, CancellationToken ct);

    /// <summary>Gives a reservation back when the batch could not be enqueued, so the client's retry is accepted.</summary>
    Task ReleaseAsync(Guid batchId);

    Task MarkCommittedAsync(IReadOnlyCollection<Guid> batchIds);
}

public enum BatchReservation
{
    /// <summary>First time this batch is seen; the caller now owns it.</summary>
    Reserved,

    /// <summary>Accepted earlier and still buffered, not yet committed.</summary>
    InFlight,

    /// <summary>Already durably stored.</summary>
    AlreadyCommitted,

    /// <summary>Dedup store unreachable. Callers fail open and rely on the durable check.</summary>
    Unavailable,
}
