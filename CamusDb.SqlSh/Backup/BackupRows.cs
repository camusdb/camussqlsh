/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Client;
using System.Globalization;

// The results of the `backup …` commands as rows, for --format json|yaml. A backup has no SQL statement, so
// these commands are the only way for a script to read the catalog. Each row of a command has the same
// columns, and a column with no value is null.
internal static class BackupRows
{
    internal static List<Dictionary<string, ColumnValue>> OfBackups(IReadOnlyList<CamusBackupInfo> backups) =>
        backups.Select(OfBackup).ToList();

    // The server gives the recoverable window of a chain on its first backup, so the other rows have null there.
    internal static List<Dictionary<string, ColumnValue>> OfChain(IReadOnlyList<CamusBackupInfo> chain)
    {
        List<Dictionary<string, ColumnValue>> rows = OfBackups(chain);

        for (int i = 0; i < rows.Count; i++)
        {
            (long From, long To)? window = BackupReport.RecoverableWindow(chain[i]);

            rows[i]["min_recoverable_at"] = EpochMs(window?.From);
            rows[i]["max_recoverable_at"] = EpochMs(window?.To);
        }

        return rows;
    }

    internal static List<Dictionary<string, ColumnValue>> OfRestore(string backupId, RestoreReply reply) =>
    [
        new()
        {
            ["folder"] = Text(reply.DataRoot),
            ["backup_id"] = Text(backupId),
            ["entries_applied"] = Number(reply.EntriesApplied),
            ["last_entry_at"] = EpochMs(reply.LastAppliedPhysicalMs > 0 ? reply.LastAppliedPhysicalMs : null),
        }
    ];

    // One row for each thing that the pass deleted, or would delete: a backup, or a file or a directory that
    // belongs to no backup.
    internal static List<Dictionary<string, ColumnValue>> OfGc(CamusBackupGcResult result)
    {
        List<Dictionary<string, ColumnValue>> rows = [];

        foreach (CamusBackupGcDeletion deletion in result.RetentionDeletions ?? [])
        {
            rows.Add(new()
            {
                ["kind"] = Text("backup"),
                ["name"] = Text(deletion.BackupId),
                ["type"] = Text(deletion.Type),
                ["created_at"] = Utc(deletion.CreatedAtUtc),
                ["bytes"] = Number(deletion.Bytes),
                ["reason"] = Text(deletion.Reason),
            });
        }

        foreach (CamusBackupGcOrphan orphan in result.OrphanReclamations ?? [])
        {
            rows.Add(new()
            {
                ["kind"] = Text(orphan.IsDirectory ? "directory" : "file"),
                ["name"] = Text(orphan.Name),
                ["type"] = Null,
                ["created_at"] = Null,
                ["bytes"] = Null,
                ["reason"] = Text(orphan.Reason),
            });
        }

        return rows;
    }

    // The server lists a backup with a manifest that it cannot read. Only the id of such a backup is correct.
    private static Dictionary<string, ColumnValue> OfBackup(CamusBackupInfo info) => new()
    {
        ["backup_id"] = Text(info.BackupId),
        ["type"] = Text(info.ActualKind is { Length: > 0 } kind ? kind : info.Type),
        ["created_at"] = info.IsInvalid ? Null : Utc(info.CreatedAtUtc),
        ["parent_backup_id"] = Text(info.ParentBackupId),
        ["partitions"] = info.IsInvalid ? Null : Number(info.PartitionCount),
        ["status"] = Text(info.IsInvalid ? "invalid" : info.WasSubstituted ? "substituted" : "ok"),
        ["status_reason"] = Text(info.IsInvalid ? info.InvalidReason : info.WasSubstituted ? info.SubstitutionReason : null),
        ["cluster_id"] = Text(info.ClusterId),
        ["coordinator_node"] = Text(info.CoordinatorNode),
    };

    internal static ColumnValue Null => new() { Type = ColumnType.Null };

    internal static ColumnValue Text(string? value) =>
        string.IsNullOrEmpty(value) ? Null : new() { Type = ColumnType.String, StrValue = value };

    internal static ColumnValue Number(long value) => new() { Type = ColumnType.Integer64, LongValue = value };

    private static ColumnValue Utc(DateTime value) =>
        Text(value.ToString("yyyy-MM-ddTHH:mm:ss.FFFFFFF'Z'", CultureInfo.InvariantCulture));

    internal static ColumnValue EpochMs(long? value) =>
        value is { } ms ? Utc(DateTimeOffset.FromUnixTimeMilliseconds(ms).UtcDateTime) : Null;
}
