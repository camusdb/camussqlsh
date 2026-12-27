/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Client;
using Spectre.Console;
using System.Globalization;

// The output of `\stats`: the fields of each node. With --format json|yaml, the rows of NodeStatsRows
// replace them, and the footer goes to stderr.
internal static class NodeStatsReport
{
    private const string Unknown = "unknown";

    internal static async Task Write(ResultWriter results, IReadOnlyList<CamusNodeStats> nodes, TimeSpan elapsed)
    {
        if (!await results.TryWriteStructured(NodeStatsRows.Of(nodes)))
        {
            foreach (CamusNodeStats node in nodes)
                WriteNode(node);
        }

        AnsiConsole.MarkupLine("[blue]{0}[/] nodes in set ({1})\n", nodes.Count, elapsed);
    }

    private static void WriteNode(CamusNodeStats stats)
    {
        List<(string Name, string Value)> fields =
        [
            ("Address", stats.Address),
            ("Node", DescribeNode(stats.Node)),
            ("Version", stats.Node.Version is { Length: > 0 } version ? version : Unknown),
            ("Uptime", FormatUptime(stats.Node.UptimeSeconds)),
            ("CPU", DescribeCpu(stats.Cpu)),
            ("Load Average", DescribeLoad(stats.Cpu)),
            ("Process Memory", FormatBytes(stats.Memory.ProcessWorkingSetBytes)),
            ("GC Heap", DescribeHeap(stats.Memory)),
            ("Host Memory", $"{FormatBytes(stats.Memory.HostAvailableBytes)} available of {FormatBytes(stats.Memory.HostTotalBytes)}"),
        ];

        foreach (CamusDiskVolumeStats disk in stats.Disks)
            AddDisk(fields, disk);

        BackupReport.WriteFields(fields);

        foreach (CamusDiskVolumeStats disk in stats.Disks.Where(d => d.BelowWatermark))
        {
            AnsiConsole.MarkupLine(
                "[red]Writes are blocked[/]: {0} has less than {1} available (min_free_disk_bytes).",
                Markup.Escape(disk.Path),
                FormatBytes(disk.MinFreeDiskBytes));
        }

        // The server gives a reason for each value that it cannot read.
        foreach (CamusNodeStatsError error in stats.Errors)
            AnsiConsole.MarkupLine("[yellow]{0}[/]: {1}", Markup.Escape(error.Field), Markup.Escape(error.Message));

        AnsiConsole.WriteLine();
    }

    // The disks are fields, not a table: with a long path, a table of nine columns does not fit in 80
    // characters. A node has one disk, or two when the WAL is on its own volume.
    private static void AddDisk(List<(string Name, string Value)> fields, CamusDiskVolumeStats disk)
    {
        bool wal = disk.Role == CamusDiskVolumeStats.WalRole;
        string name = wal ? "WAL" : "Data";

        fields.Add(($"{name} Disk", $"{FormatBytes(disk.AvailableBytes)} available of {FormatBytes(disk.TotalBytes)}"));
        fields.Add(($"{name} Path", disk.MountPoint.Length > 0 ? $"{disk.Path} (mount point {disk.MountPoint})" : disk.Path));
        fields.Add(($"{name} Files", FormatBytes(disk.EngineBytes)));

        // The server checks the free space of the data volume only. A minimum of 0 turns the check off.
        if (!wal)
        {
            fields.Add(("Minimum Free", disk.MinFreeDiskBytes == 0
                ? "no limit"
                : $"{FormatBytes(disk.MinFreeDiskBytes)} (writes stop below this)"));
        }
    }

    // The id and the Raft endpoint are empty for a short time after the node starts.
    private static string DescribeNode(CamusNodeIdentity node)
    {
        string id = node.NodeId.Length > 0 ? node.NodeId : Unknown;
        string mode = node.ClusterMode ? "cluster" : "standalone";

        return node.Endpoint.Length > 0 ? $"{id} ({mode}, Raft endpoint {node.Endpoint})" : $"{id} ({mode})";
    }

    private static string DescribeCpu(CamusCpuStats cpu)
    {
        if (cpu.ProcessCpuPercent < 0)
            return Unknown;

        string text = string.Create(CultureInfo.InvariantCulture, $"{cpu.ProcessCpuPercent:0.##}%");

        if (cpu.ProcessorCount > 0)
            text += string.Create(CultureInfo.InvariantCulture, $" of {cpu.ProcessorCount} processors");

        if (cpu.ProcessCpuWindowMs > 0)
            text += string.Create(CultureInfo.InvariantCulture, $", average of {cpu.ProcessCpuWindowMs / 1000.0:0.#} s");

        return text;
    }

    private static string DescribeLoad(CamusCpuStats cpu)
    {
        double[] loads = [cpu.LoadAverage1m, cpu.LoadAverage5m, cpu.LoadAverage15m];

        return loads.All(l => l < 0)
            ? Unknown
            : string.Join(", ", loads.Select(l => l < 0 ? Unknown : l.ToString("0.00", CultureInfo.InvariantCulture))) + " (1, 5, 15 min)";
    }

    // A limit of 0 means that the heap can grow until the host has no more memory.
    private static string DescribeHeap(CamusMemoryStats memory)
    {
        string limit = memory.GcMemoryLimitBytes switch
        {
            0 => "no limit",
            < 0 => "limit unknown",
            _ => $"limit {FormatBytes(memory.GcMemoryLimitBytes)}",
        };

        return $"{FormatBytes(memory.GcHeapBytes)} ({FormatBytes(memory.GcCommittedBytes)} committed, {limit})";
    }

    private static string FormatUptime(long seconds)
    {
        return seconds < 0 ? Unknown : TimeSpan.FromSeconds(seconds).ToString("c", CultureInfo.InvariantCulture);
    }

    // The server gives -1 for a value that it cannot read.
    private static string FormatBytes(long bytes)
    {
        return bytes < 0 ? Unknown : BackupReport.FormatBytes(bytes);
    }
}
