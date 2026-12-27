
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Client;
using Spectre.Console;
using System.Globalization;

// The output of the `backup …` commands. With --format json|yaml, the rows replace the tables and the fields.
// The other lines, such as `Backup OK`, go to stderr then, because the console writes there.
internal static class BackupReport
{
    internal static void WriteUsage()
    {
        AnsiConsole.MarkupLine("[white]Backup commands[/] [grey58](node-wide: every database on the server is captured)[/]");
        AnsiConsole.MarkupLine("  [cyan]backup full[/]                            take a full backup");
        AnsiConsole.MarkupLine("  [cyan]backup incremental <parent-backup-id>[/]  chain an incremental onto a backup");
        AnsiConsole.MarkupLine("  [cyan]backup coordinated[/]                     take a cluster-wide consistent backup");
        AnsiConsole.MarkupLine("  [cyan]backup list[/]                            list the node's backup catalog");
        AnsiConsole.MarkupLine("  [cyan]backup chain <leaf-backup-id>[/]          resolve and validate a restore chain");
        AnsiConsole.MarkupLine("  [cyan]backup restore <leaf-backup-id> to '<folder>' [[at '<time>']][/]");
        AnsiConsole.MarkupLine("                                         write a chain to a new folder on the server; the time is UTC");
        AnsiConsole.MarkupLine("  [cyan]backup gc preview[/]                      report what retention would reclaim");
        AnsiConsole.MarkupLine("  [cyan]backup gc[/]                              run retention now\n");
    }

    // One backup, reported field by field: a take is a single result, and the columns of a catalog listing
    // would leave most of the width empty.
    internal static async Task WriteInfo(ResultWriter results, CamusBackupInfo info, TimeSpan elapsed)
    {
        List<(string Name, string Value)> fields =
        [
            ("Backup Id", info.BackupId),
            ("Type", info.ActualKind is { Length: > 0 } kind ? kind : info.Type),
            ("Created (UTC)", FormatUtc(info.CreatedAtUtc)),
            ("Parent", info.ParentBackupId ?? "(none)"),
            ("Partitions", info.PartitionCount.ToString(CultureInfo.InvariantCulture)),
        ];

        if (info.ClusterId is { Length: > 0 } clusterId)
            fields.Add(("Cluster", clusterId));

        if (info.CoordinatorNode is { Length: > 0 } coordinator)
            fields.Add(("Coordinator", coordinator));

        // The coordinated cut's HLC — the point in time every partition was captured at. An embedded
        // single node reports an all-zero cut, which says nothing worth a line of its own.
        if (info.ClusterSnapshotPhysical is > 0)
            fields.Add(("Snapshot HLC", $"{info.ClusterSnapshotNode}:{info.ClusterSnapshotPhysical}:{info.ClusterSnapshotCounter}"));

        if (!await results.TryWriteStructured(BackupRows.OfBackups([info])))
            WriteFields(fields);

        // The call succeeded but cost a full image rather than an increment — worth saying out loud, since
        // the whole point of asking for an incremental was to avoid that.
        if (info.WasSubstituted)
        {
            AnsiConsole.MarkupLine(
                "[yellow]Requested {0}, the server took {1}: {2}[/]",
                Markup.Escape(info.RequestedKind ?? "?"),
                Markup.Escape(info.ActualKind ?? "?"),
                Markup.Escape(info.SubstitutionReason ?? "no reason reported"));
        }

        AnsiConsole.MarkupLine("Backup OK ({0})\n", elapsed);
    }

    // A restore only writes files, so the report also says how to use them.
    internal static async Task WriteRestore(ResultWriter results, string backupId, RestoreReply reply, TimeSpan elapsed)
    {
        string dataRoot = reply.DataRoot ?? "";

        List<(string Name, string Value)> fields =
        [
            ("Folder", dataRoot),
            ("Backup Id", backupId),
            ("Entries Applied", reply.EntriesApplied.ToString(CultureInfo.InvariantCulture)),
        ];

        // Zero when the chain had no entry to apply on top of the full backup.
        if (reply.LastAppliedPhysicalMs > 0)
            fields.Add(("Last Entry (UTC)", FormatEpochMs(reply.LastAppliedPhysicalMs)));

        if (!await results.TryWriteStructured(BackupRows.OfRestore(backupId, reply)))
            WriteFields(fields);

        AnsiConsole.MarkupLine("Restore OK ({0})\n", elapsed);
        AnsiConsole.MarkupLine(
            "[grey58]The running server did not change. To use the restored data, stop the server and start it with[/] [cyan]--data-dir '{0}'[/]\n",
            Markup.Escape(dataRoot));
    }

    internal static void WriteFields(List<(string Name, string Value)> fields)
    {
        int nameWidth = fields.Max(f => f.Name.Length);

        foreach ((string name, string value) in fields)
            AnsiConsole.MarkupLine("[blue]{0}[/]: {1}", Markup.Escape(name.PadLeft(nameWidth)), Markup.Escape(value));
    }

    // `rows` are the backups as --format json|yaml writes them.
    internal static async Task WriteList(
        ResultWriter results,
        IReadOnlyList<CamusBackupInfo> backups,
        List<Dictionary<string, ColumnValue>> rows,
        TimeSpan elapsed)
    {
        if (!await results.TryWriteStructured(rows) && backups.Count > 0)
        {
            Table table = new()
            {
                Border = TableBorder.Square
            };

            table.AddColumn("Backup Id");
            table.AddColumn("Type");
            table.AddColumn("Created (UTC)");
            table.AddColumn("Parent");
            table.AddColumn("Partitions");
            table.AddColumn("Status");

            foreach (CamusBackupInfo info in backups)
            {
                table.AddRow(
                    Markup.Escape(info.BackupId),
                    Markup.Escape(info.ActualKind is { Length: > 0 } kind ? kind : info.Type),
                    Markup.Escape(info.IsInvalid ? "" : FormatUtc(info.CreatedAtUtc)),
                    Markup.Escape(info.ParentBackupId ?? ""),
                    Markup.Escape(info.IsInvalid ? "" : info.PartitionCount.ToString(CultureInfo.InvariantCulture)),
                    DescribeStatus(info));
            }

            AnsiConsole.Write(table);
        }

        AnsiConsole.MarkupLine("[blue]{0}[/] backups in set ({1})\n", backups.Count, elapsed);
    }

    // A listing fails open on a single unreadable manifest, so an entry can be present but meaningless;
    // say which, rather than printing a row of blanks with no explanation.
    private static string DescribeStatus(CamusBackupInfo info)
    {
        if (info.IsInvalid)
            return $"[red]invalid: {Markup.Escape(info.InvalidReason ?? "unreadable manifest")}[/]";

        if (info.WasSubstituted)
            return $"[yellow]substituted from {Markup.Escape(info.RequestedKind ?? "?")}[/]";

        return "[green]ok[/]";
    }

    // The window a point-in-time restore may target. The server reports it on the chain's root, not its
    // leaf, so it is a property of the resolved chain and belongs under the table rather than in a column.
    internal static void WriteRecoverableWindow(IReadOnlyList<CamusBackupInfo> chain)
    {
        if (chain.Count == 0)
            return;

        if (RecoverableWindow(chain[0]) is not (long from, long to))
            return;

        AnsiConsole.MarkupLine(
            "Recoverable window (UTC): [white]{0}[/] .. [white]{1}[/]\n",
            Markup.Escape(FormatEpochMs(from)),
            Markup.Escape(FormatEpochMs(to)));
    }

    // The window in Unix milliseconds, or null when the server gives none. A chain the server reports no
    // coverage for — a freshly taken backup on an idle node has none — comes back as null or as epoch 0.
    // Printing "1970-01-01" for that would read as a real window.
    internal static (long From, long To)? RecoverableWindow(CamusBackupInfo root)
    {
        return root.MinRecoverablePhysicalMs is long from && root.MaxRecoverablePhysicalMs is long to && from > 0 && to > 0
            ? (from, to)
            : null;
    }

    internal static async Task WriteGcResult(ResultWriter results, CamusBackupGcResult result, TimeSpan elapsed)
    {
        List<CamusBackupGcDeletion> deletions = result.RetentionDeletions ?? [];
        List<CamusBackupGcOrphan> orphans = result.OrphanReclamations ?? [];

        bool structured = await results.TryWriteStructured(BackupRows.OfGc(result));

        if (!structured && deletions.Count > 0)
        {
            Table table = new()
            {
                Border = TableBorder.Square
            };

            table.AddColumn("Backup Id");
            table.AddColumn("Type");
            table.AddColumn("Created (UTC)");
            table.AddColumn("Size");
            table.AddColumn("Reason");

            foreach (CamusBackupGcDeletion deletion in deletions)
            {
                table.AddRow(
                    Markup.Escape(deletion.BackupId),
                    Markup.Escape(deletion.Type),
                    Markup.Escape(FormatUtc(deletion.CreatedAtUtc)),
                    Markup.Escape(FormatBytes(deletion.Bytes)),
                    Markup.Escape(deletion.Reason));
            }

            AnsiConsole.Write(table);
        }

        if (!structured && orphans.Count > 0)
        {
            Table table = new()
            {
                Border = TableBorder.Square
            };

            table.AddColumn("Orphan");
            table.AddColumn("Kind");
            table.AddColumn("Reason");

            foreach (CamusBackupGcOrphan orphan in orphans)
            {
                table.AddRow(
                    Markup.Escape(orphan.Name),
                    orphan.IsDirectory ? "directory" : "file",
                    Markup.Escape(orphan.Reason));
            }

            AnsiConsole.Write(table);
        }

        // A preview deleted nothing; saying "reclaimed" there would be a lie an operator acts on.
        string verb = result.Applied ? "reclaimed" : "would reclaim";

        AnsiConsole.MarkupLine(
            "{0}: [blue]{1}[/] backups, [blue]{2}[/] orphans, [blue]{3}[/] {4} ({5})\n",
            result.Applied ? "Retention applied" : "Retention preview",
            deletions.Count,
            orphans.Count,
            Markup.Escape(FormatBytes(result.BytesReclaimed)),
            verb,
            elapsed);
    }

    private static string FormatUtc(DateTime value)
        => value.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);

    // With the milliseconds, so a limit of the recoverable window is also a correct time for
    // `backup restore … at`. Without them, the start of the window was a time before the window.
    private static string FormatEpochMs(long epochMs)
        => DateTimeOffset.FromUnixTimeMilliseconds(epochMs).UtcDateTime.ToString("yyyy-MM-dd HH:mm:ss.fff", CultureInfo.InvariantCulture);

    internal static string FormatBytes(long bytes)
    {
        string[] units = ["B", "KB", "MB", "GB", "TB", "PB"];

        double size = bytes;
        int unit = 0;

        while (size >= 1024 && unit < units.Length - 1)
        {
            size /= 1024;
            unit++;
        }

        return unit == 0
            ? $"{bytes} B"
            : string.Format(CultureInfo.InvariantCulture, "{0:0.##} {1}", size, units[unit]);
    }
}
