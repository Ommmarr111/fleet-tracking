using Fleet.Api.Telemetry;
using Fleet.Core.Abstractions;
using Fleet.Core.Domain;
using Fleet.Core.Ingestion;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Options;

namespace Fleet.Api.Ingestion;

public static class IngestEndpoints
{
    public static IEndpointRouteBuilder MapIngestEndpoints(this IEndpointRouteBuilder app)
    {
        app.MapPost("/api/v1/ingest/batches", HandleAsync)
            .WithMetadata(new RequestSizeLimitAttribute(1_048_576));
        return app;
    }

    /// <summary>
    /// 202 accepted · 200 duplicate (already stored) · 409 in flight (retry later) · 400 invalid · 503 saturated.
    /// Order matters: validate, then reserve the batch id, then enqueue for persistence, and only then publish live,
    /// so the live map never shows a batch that was rejected.
    /// </summary>
    private static async Task<IResult> HandleAsync(
        IngestBatchRequest request,
        IngestChannels channels,
        IBatchDeduplicator dedup,
        IOptions<IngestionOptions> options,
        TimeProvider time,
        FleetMetrics metrics,
        HttpContext http,
        CancellationToken ct)
    {
        var o = options.Value;
        var now = time.GetUtcNow();

        var points = request.Points is { } dtos ? dtos.Select(d => d.ToDomain()).ToArray() : [];
        var rules = new BatchValidationRules(o.MaxPointsPerBatch, o.MaxPastAge,
            TimeSpan.FromSeconds(o.MaxFutureSkewSeconds));

        var errors = BatchValidator.Validate(request.BatchId, points, now, rules);
        if (errors.Count > 0)
        {
            metrics.Batch("invalid");
            return Results.ValidationProblem(errors);
        }

        var reservation = await dedup.TryReserveAsync(request.BatchId, ct);
        switch (reservation)
        {
            case BatchReservation.AlreadyCommitted:
                metrics.Batch("duplicate");
                return Results.Ok(new IngestResponse(request.BatchId, "duplicate", 0));

            case BatchReservation.InFlight:
                metrics.Batch("in_flight");
                http.Response.Headers.RetryAfter = "1";
                return Results.Conflict(new IngestResponse(request.BatchId, "in_flight", 0));

            case BatchReservation.Unavailable:
                metrics.DedupUnavailable();
                break; // fail open: the history writer still deduplicates durably
        }

        var batch = new IngestBatch(request.BatchId, now, points);
        bool enqueued;
        try
        {
            enqueued = await channels.TryEnqueuePersistAsync(batch, TimeSpan.FromMilliseconds(o.EnqueueTimeoutMs), ct);
        }
        catch
        {
            await ReleaseIfReservedAsync();
            throw;
        }

        if (!enqueued)
        {
            await ReleaseIfReservedAsync();
            metrics.Batch("saturated");
            http.Response.Headers.RetryAfter = "1";
            return Results.Problem(statusCode: StatusCodes.Status503ServiceUnavailable,
                title: "Ingestion is saturated", detail: "Retry the same batch after the Retry-After delay.");
        }

        // Never fails: DropOldest makes room by discarding stale live data.
        channels.Live.Writer.TryWrite(batch);

        metrics.Batch("accepted");
        metrics.PointsAccepted(points.Length);
        return Results.Accepted(value: new IngestResponse(request.BatchId, "accepted", points.Length));

        async Task ReleaseIfReservedAsync()
        {
            if (reservation == BatchReservation.Reserved)
                await dedup.ReleaseAsync(request.BatchId);
        }
    }
}
