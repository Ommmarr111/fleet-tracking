using Fleet.Core.Domain;
using Fleet.Core.Ingestion;

namespace Fleet.Tests.Unit;

public class BatchValidatorTests
{
    private static readonly DateTimeOffset Now = new(2026, 12, 22, 12, 0, 0, TimeSpan.Zero);
    private static readonly BatchValidationRules Rules = new(1000, TimeSpan.FromHours(72), TimeSpan.FromMinutes(5));

    private static LocationPoint Valid(DateTimeOffset? ts = null) => new(1, ts ?? Now, 52.52, 13.405, 40, 90);

    [Fact]
    public void Accepts_valid_batch() =>
        Assert.Empty(BatchValidator.Validate(Guid.NewGuid(), [Valid()], Now, Rules));

    [Fact]
    public void Rejects_empty_batch_id_and_empty_points()
    {
        var errors = BatchValidator.Validate(Guid.Empty, [], Now, Rules);
        Assert.Contains("batchId", errors.Keys);
        Assert.Contains("points", errors.Keys);
    }

    [Fact]
    public void Rejects_oversized_batch()
    {
        var points = Enumerable.Repeat(Valid(), Rules.MaxPointsPerBatch + 1).ToArray();
        Assert.Contains("points", BatchValidator.Validate(Guid.NewGuid(), points, Now, Rules).Keys);
    }

    [Theory]
    [InlineData(-73)] // older than 72h
    [InlineData(1)]   // more than 5 min in the future
    public void Rejects_timestamps_outside_partition_window(int hoursOffset)
    {
        var errors = BatchValidator.Validate(Guid.NewGuid(), [Valid(Now.AddHours(hoursOffset))], Now, Rules);
        Assert.Contains("points[0]", errors.Keys);
    }

    [Fact]
    public void Accepts_small_future_clock_skew() =>
        Assert.Empty(BatchValidator.Validate(Guid.NewGuid(), [Valid(Now.AddMinutes(4))], Now, Rules));

    [Theory]
    [InlineData(0, 52.5, 13.4)]
    [InlineData(1, 86.0, 13.4)]   // beyond Redis GEO's latitude limit
    [InlineData(1, 52.5, 181.0)]
    [InlineData(1, double.NaN, 13.4)]
    public void Rejects_bad_identity_or_coordinates(int vehicleId, double lat, double lon)
    {
        var p = new LocationPoint(vehicleId, Now, lat, lon, null, null);
        Assert.Contains("points[0]", BatchValidator.Validate(Guid.NewGuid(), [p], Now, Rules).Keys);
    }

    [Fact]
    public void Rejects_whole_batch_when_one_point_is_bad()
    {
        var bad = Valid() with { SpeedKmh = -1 };
        var errors = BatchValidator.Validate(Guid.NewGuid(), [Valid(), bad, Valid()], Now, Rules);
        Assert.Equal(["points[1]"], errors.Keys);
    }
}
