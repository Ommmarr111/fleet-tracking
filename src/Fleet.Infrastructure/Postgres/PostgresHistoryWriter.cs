using System.Diagnostics;
using Fleet.Core.Abstractions;
using Fleet.Core.Domain;
using NetTopologySuite;
using NetTopologySuite.Geometries;
using Npgsql;
using NpgsqlTypes;

namespace Fleet.Infrastructure.Postgres;

/// <summary>
/// Writes batches with binary COPY. COPY has no ON CONFLICT, so idempotency is decided first in the same
/// transaction: claim batch ids in ingest_batches, then COPY only the rows of batches that were newly claimed.
/// Either both commit or neither does, so a batch is stored exactly once.
/// </summary>
public sealed class PostgresHistoryWriter(NpgsqlDataSource dataSource) : IHistoryWriter
{
    private const string CopyCommand =
        "COPY location_history (vehicle_id, recorded_at, received_at, location, speed_kmh, heading_deg, batch_id) " +
        "FROM STDIN (FORMAT BINARY)";

    private static readonly GeometryFactory Wgs84 = NtsGeometryServices.Instance.CreateGeometryFactory(srid: 4326);

    public async Task<HistoryWriteResult> WriteAsync(IReadOnlyList<IngestBatch> batches, CancellationToken ct)
    {
        if (batches.Count == 0)
            return new HistoryWriteResult(0, 0, 0);

        await using var conn = await dataSource.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);

        var start = Stopwatch.GetTimestamp();
        var claimed = await ClaimAsync(conn, tx, batches, ct);
        var claimedAt = Stopwatch.GetTimestamp();
        var batchesWritten = claimed.Count;
        var points = 0;

        if (claimed.Count > 0)
        {
            await using var importer = await conn.BeginBinaryImportAsync(CopyCommand, ct);

            foreach (var batch in batches)
            {
                // Remove, not Contains: if the same batch appears twice in one flush, only the first copy is written.
                if (!claimed.Remove(batch.BatchId))
                    continue;

                var receivedAt = batch.ReceivedAt.UtcDateTime;
                foreach (var p in batch.Points)
                {
                    await importer.StartRowAsync(ct);
                    await importer.WriteAsync(p.VehicleId, NpgsqlDbType.Integer, ct);
                    await importer.WriteAsync(p.RecordedAt.UtcDateTime, NpgsqlDbType.TimestampTz, ct);
                    await importer.WriteAsync(receivedAt, NpgsqlDbType.TimestampTz, ct);
                    await importer.WriteAsync(Wgs84.CreatePoint(new Coordinate(p.Longitude, p.Latitude)),
                        NpgsqlDbType.Geography, ct);

                    if (p.SpeedKmh is { } speed) await importer.WriteAsync(speed, NpgsqlDbType.Real, ct);
                    else await importer.WriteNullAsync(ct);

                    if (p.HeadingDeg is { } heading) await importer.WriteAsync(heading, NpgsqlDbType.Smallint, ct);
                    else await importer.WriteNullAsync(ct);

                    await importer.WriteAsync(batch.BatchId, NpgsqlDbType.Uuid, ct);
                    points++;
                }
            }

            await importer.CompleteAsync(ct);
        }

        var copiedAt = Stopwatch.GetTimestamp();
        await tx.CommitAsync(ct);
        return new HistoryWriteResult(batchesWritten, batches.Count - batchesWritten, points,
            new HistoryWriteTimings(Stopwatch.GetElapsedTime(start, claimedAt),
                Stopwatch.GetElapsedTime(claimedAt, copiedAt), Stopwatch.GetElapsedTime(copiedAt)));
    }

    private static async Task<HashSet<Guid>> ClaimAsync(
        NpgsqlConnection conn, NpgsqlTransaction tx, IReadOnlyList<IngestBatch> batches, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("""
            INSERT INTO ingest_batches (batch_id, point_count, received_at)
            SELECT * FROM unnest(@ids, @counts, @received)
            ON CONFLICT (batch_id) DO NOTHING
            RETURNING batch_id
            """, conn, tx);

        cmd.Parameters.Add(new NpgsqlParameter("ids", NpgsqlDbType.Array | NpgsqlDbType.Uuid)
            { Value = batches.Select(b => b.BatchId).ToArray() });
        cmd.Parameters.Add(new NpgsqlParameter("counts", NpgsqlDbType.Array | NpgsqlDbType.Integer)
            { Value = batches.Select(b => b.Points.Length).ToArray() });
        cmd.Parameters.Add(new NpgsqlParameter("received", NpgsqlDbType.Array | NpgsqlDbType.TimestampTz)
            { Value = batches.Select(b => b.ReceivedAt.UtcDateTime).ToArray() });

        var claimed = new HashSet<Guid>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
            claimed.Add(reader.GetGuid(0));

        return claimed;
    }
}
