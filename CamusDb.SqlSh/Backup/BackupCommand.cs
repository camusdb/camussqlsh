
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Client;
using System.Diagnostics;

internal static class BackupCommand
{
    // Runs one `backup …` subcommand against the node's backup admin API. A usage mistake throws
    // ShellUsageException: the prompt shows it and goes on, and a script stops with exit status 1. A
    // server-side failure is left to propagate, so it reaches WriteStatementError with its CADB code and
    // aborts a script the way a failed statement does. With --format json|yaml, `results` writes the rows to
    // stdout, and the rest of the report goes to stderr.
    internal static async Task ExecuteAsync(CamusConnection connection, string arguments, ResultWriter results)
    {
        string[] parts = arguments.Split(' ', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);

        if (parts.Length == 0 || string.Equals(parts[0], "help", StringComparison.InvariantCultureIgnoreCase))
        {
            BackupReport.WriteUsage();
            return;
        }

        string subcommand = parts[0].ToLowerInvariant();
        Stopwatch stopwatch = Stopwatch.StartNew();

        switch (subcommand)
        {
            case "full":
            case "coordinated":
            {
                if (parts.Length > 1)
                {
                    throw new ShellUsageException($"Usage: backup {subcommand}");
                }

                CamusBackupInfo info = subcommand == "full"
                    ? await connection.Backups.TakeFullBackupAsync()
                    : await connection.Backups.TakeCoordinatedBackupAsync();

                await BackupReport.WriteInfo(results, info, stopwatch.Elapsed);
                return;
            }

            case "incremental":
            {
                if (parts.Length != 2)
                {
                    throw new ShellUsageException("Usage: backup incremental <parent-backup-id>");
                }

                CamusBackupInfo info = await connection.Backups.TakeIncrementalBackupAsync(TrimBackupId(parts[1]));

                await BackupReport.WriteInfo(results, info, stopwatch.Elapsed);
                return;
            }

            case "list":
            {
                if (parts.Length > 1)
                {
                    throw new ShellUsageException("Usage: backup list");
                }

                IReadOnlyList<CamusBackupInfo> catalog = await connection.Backups.ListBackupsAsync();

                await BackupReport.WriteList(results, catalog, BackupRows.OfBackups(catalog), stopwatch.Elapsed);
                return;
            }

            case "chain":
            {
                if (parts.Length != 2)
                {
                    throw new ShellUsageException("Usage: backup chain <leaf-backup-id>");
                }

                IReadOnlyList<CamusBackupInfo> chain = await connection.Backups.GetChainAsync(TrimBackupId(parts[1]));

                await BackupReport.WriteList(results, chain, BackupRows.OfChain(chain), stopwatch.Elapsed);
                BackupReport.WriteRecoverableWindow(chain);
                return;
            }

            case "restore":
                await RestoreCommand.ExecuteAsync(connection, arguments, results);
                return;

            case "gc":
            {
                bool preview = parts.Length == 2 &&
                    (string.Equals(parts[1], "preview", StringComparison.InvariantCultureIgnoreCase) ||
                     string.Equals(parts[1], "--dry-run", StringComparison.InvariantCultureIgnoreCase));

                if (parts.Length > 1 && !preview)
                {
                    throw new ShellUsageException("Usage: backup gc [preview]");
                }

                CamusBackupGcResult result = preview
                    ? await connection.Backups.PreviewGarbageCollectionAsync()
                    : await connection.Backups.CollectGarbageAsync();

                await BackupReport.WriteGcResult(results, result, stopwatch.Elapsed);
                return;
            }

            default:
                throw new ShellUsageException($"Unknown backup command: {parts[0]}", BackupReport.WriteUsage);
        }
    }

    // Backup ids are GUIDs, but they're routinely copied out of a quoted context; accept those spellings
    // rather than sending the quotes on to the server as part of the id.
    private static string TrimBackupId(string backupId) => backupId.Trim().Trim('\'', '"', '`');
}
