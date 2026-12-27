/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Client;
using System.Buffers;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using static BackupRows;

// The result of `\stats` as rows, for --format json|yaml: one row for each node. The names are those of
// the server's own fields. The server gives -1 for a value that it cannot read. Here it is null, as in
// the other rows that the shell makes, and `errors` has the reason.
internal static class NodeStatsRows
{
    // The document goes to a terminal or a pipe, so a path with an accent stays readable.
    private static readonly JsonWriterOptions JsonOptions = new() { Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping };

    internal static List<Dictionary<string, ColumnValue>> Of(IReadOnlyList<CamusNodeStats> nodes) => nodes.Select(OfNode).ToList();

    private static Dictionary<string, ColumnValue> OfNode(CamusNodeStats stats) => new()
    {
        ["address"] = Text(stats.Address),
        ["node_id"] = Text(stats.Node.NodeId),
        ["endpoint"] = Text(stats.Node.Endpoint),
        ["version"] = Text(stats.Node.Version),
        ["cluster_mode"] = new() { Type = ColumnType.Bool, BoolValue = stats.Node.ClusterMode },
        ["uptime_seconds"] = Known(stats.Node.UptimeSeconds),
        ["sampled_at"] = EpochMs(stats.Node.SampledAtUnixMs > 0 ? stats.Node.SampledAtUnixMs : null),
        ["process_cpu_percent"] = Known(stats.Cpu.ProcessCpuPercent),
        ["process_cpu_window_ms"] = Known(stats.Cpu.ProcessCpuWindowMs),
        ["processor_count"] = Known((long)stats.Cpu.ProcessorCount),
        ["load_average_1m"] = Known(stats.Cpu.LoadAverage1m),
        ["load_average_5m"] = Known(stats.Cpu.LoadAverage5m),
        ["load_average_15m"] = Known(stats.Cpu.LoadAverage15m),
        ["process_working_set_bytes"] = Known(stats.Memory.ProcessWorkingSetBytes),
        ["gc_heap_bytes"] = Known(stats.Memory.GcHeapBytes),
        ["gc_committed_bytes"] = Known(stats.Memory.GcCommittedBytes),
        ["gc_memory_limit_bytes"] = Known(stats.Memory.GcMemoryLimitBytes),
        ["host_total_bytes"] = Known(stats.Memory.HostTotalBytes),
        ["host_available_bytes"] = Known(stats.Memory.HostAvailableBytes),
        ["disks"] = Array(stats.Disks, WriteDisk),
        ["errors"] = Array(stats.Errors, WriteError),
    };

    private static void WriteDisk(Utf8JsonWriter json, CamusDiskVolumeStats disk)
    {
        json.WriteString("role", disk.Role);
        json.WriteString("path", disk.Path);
        json.WriteString("mount_point", disk.MountPoint.Length > 0 ? disk.MountPoint : null);
        WriteKnown(json, "total_bytes", disk.TotalBytes);
        WriteKnown(json, "free_bytes", disk.FreeBytes);
        WriteKnown(json, "available_bytes", disk.AvailableBytes);
        WriteKnown(json, "used_bytes", disk.UsedBytes);
        WriteKnown(json, "min_free_disk_bytes", disk.MinFreeDiskBytes);
        json.WriteBoolean("below_watermark", disk.BelowWatermark);
        WriteKnown(json, "engine_bytes", disk.EngineBytes);
    }

    private static void WriteError(Utf8JsonWriter json, CamusNodeStatsError error)
    {
        json.WriteString("field", error.Field);
        json.WriteString("message", error.Message);
    }

    private static void WriteKnown(Utf8JsonWriter json, string name, long value)
    {
        if (value < 0)
            json.WriteNull(name);
        else
            json.WriteNumber(name, value);
    }

    private static ColumnValue Known(long value) => value < 0 ? Null : Number(value);

    private static ColumnValue Known(double value) => value < 0 ? Null : new() { Type = ColumnType.Float64, FloatValue = value };

    // A node has a list of disks, so the cell is a jsonb array of objects. The writer puts it in the
    // document as an array, and not as a string.
    private static ColumnValue Array<T>(List<T> items, Action<Utf8JsonWriter, T> writeFields)
    {
        ArrayBufferWriter<byte> buffer = new();

        using (Utf8JsonWriter json = new(buffer, JsonOptions))
        {
            json.WriteStartArray();

            foreach (T item in items)
            {
                json.WriteStartObject();
                writeFields(json, item);
                json.WriteEndObject();
            }

            json.WriteEndArray();
        }

        return new() { Type = ColumnType.Jsonb, StrValue = Encoding.UTF8.GetString(buffer.WrittenSpan) };
    }
}
