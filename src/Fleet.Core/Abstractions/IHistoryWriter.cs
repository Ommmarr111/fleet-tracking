using Fleet.Core.Domain;

namespace Fleet.Core.Abstractions;

public interface IHistoryWriter
{
    /// <summary>
    /// Persists the batches in one transaction. Batches already committed earlier are skipped, so calling
    /// this twice with the same batch is safe.
    /// </summary>
    Task<HistoryWriteResult> WriteAsync(IReadOnlyList<IngestBatch> batches, CancellationToken ct);
}

public sealed record HistoryWriteResult(
    int BatchesWritten, int DuplicateBatches, int PointsWritten, HistoryWriteTimings Timings = default);

/// <summary>Where a flush spent its time: claiming batch ids, copying rows (including index upkeep), committing.</summary>
public readonly record struct HistoryWriteTimings(TimeSpan Claim, TimeSpan Copy, TimeSpan Commit);
