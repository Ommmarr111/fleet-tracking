using Fleet.Core.Domain;

namespace Fleet.Core.Ingestion;

public sealed record BatchValidationRules(int MaxPointsPerBatch, TimeSpan MaxPastAge, TimeSpan MaxFutureSkew);

/// <summary>A batch is rejected as a whole if any point is invalid, which keeps it atomic for idempotency.</summary>
public static class BatchValidator
{
    /// <summary>Redis GEO (Web Mercator) rejects latitudes beyond this, so the API rejects them up front.</summary>
    public const double MaxAbsLatitude = 85.05112878;

    public const float MaxSpeedKmh = 400f;

    private const int MaxReportedErrors = 20;

    public static Dictionary<string, string[]> Validate(
        Guid batchId, IReadOnlyList<LocationPoint> points, DateTimeOffset now, BatchValidationRules rules)
    {
        var errors = new Dictionary<string, string[]>();

        if (batchId == Guid.Empty)
            errors["batchId"] = ["batchId is required."];

        if (points.Count == 0)
        {
            errors["points"] = ["At least one point is required."];
            return errors;
        }

        if (points.Count > rules.MaxPointsPerBatch)
        {
            errors["points"] = [$"At most {rules.MaxPointsPerBatch} points per batch."];
            return errors;
        }

        // The window keeps writes inside partitions that are guaranteed to exist.
        var oldest = now - rules.MaxPastAge;
        var newest = now + rules.MaxFutureSkew;

        for (var i = 0; i < points.Count && errors.Count < MaxReportedErrors; i++)
        {
            var p = points[i];
            string? problem =
                p.VehicleId <= 0 ? "vehicleId must be positive."
                : !double.IsFinite(p.Latitude) || Math.Abs(p.Latitude) > MaxAbsLatitude
                    ? $"lat must be within ±{MaxAbsLatitude}."
                : !double.IsFinite(p.Longitude) || Math.Abs(p.Longitude) > 180 ? "lon must be within ±180."
                : p.RecordedAt < oldest ? $"ts is older than the accepted window ({rules.MaxPastAge.TotalHours:0}h)."
                : p.RecordedAt > newest ? $"ts is more than {rules.MaxFutureSkew.TotalSeconds:0}s in the future."
                : p.SpeedKmh is { } s && (!float.IsFinite(s) || s < 0 || s > MaxSpeedKmh)
                    ? $"speedKmh must be within 0..{MaxSpeedKmh}."
                : p.HeadingDeg is { } h && (h < 0 || h > 359) ? "heading must be within 0..359."
                : null;

            if (problem is not null)
                errors[$"points[{i}]"] = [problem];
        }

        return errors;
    }
}
