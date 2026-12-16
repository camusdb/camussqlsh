# Backups

The `backup` commands use the backup API of the server:

```text
backup full                            take a full backup
backup incremental <parent-backup-id>  add an incremental backup to a chain
backup coordinated                     take a backup of the full cluster at one point
backup list                            list the backups of the node
backup chain <leaf-backup-id>          find and check a restore chain
backup restore <leaf-backup-id> to '<folder>' [at '<time>']
                                       write a chain to a new folder on the server
backup gc preview                      show what retention would delete
backup gc                              run retention now
```

`backup` or `backup help` shows this list.

```text
camus> backup full
    Backup Id: 971a0a88-3d36-42c6-b36b-8d1e773f40c4
         Type: Full
Created (UTC): 2026-08-10 03:45:47
       Parent: (none)
   Partitions: 4
Backup OK (00:00:03.117)
```

- The commands work at the prompt only, not in `--tui`. They do not need a current database.
- The API uses HTTP only. The shell uses `http://localhost:5095`, or the `Endpoint` of `-c`. With
  `Protocol=grpc`, set `BackupEndpoint=` to the HTTP endpoint.
- `backup coordinated` must go to the coordinator. If `Endpoint` has more than one node, set
  `BackupEndpoint=` to the coordinator.
- `BackupTimeout=` sets the timeout in seconds. The default is 300.
- With authentication on, connect as a superuser.

## Restore

`backup restore` writes the data of a backup chain to a new folder on the server. The running server
does not change.

```text
camus> backup restore a8f84658-1f1a-46de-b47e-41f8b3d47cec to '/opt/camusdb/restores/monday' at '2026-08-10 04:10:00'
          Folder: /opt/camusdb/restores/monday
       Backup Id: a8f84658-1f1a-46de-b47e-41f8b3d47cec
 Entries Applied: 120
Last Entry (UTC): 2026-08-10 04:09:58.871
Restore OK (00:00:05.204)
```

`Entries Applied` counts the changes after the full backup, so it can be 0.

To use the restored data, stop the server and start it with `--data-dir` set to the new folder.

- The server refuses a restore until its configuration has `kahuna.restore_root`. The folder must be
  an absolute path in that directory, and it must be empty or not exist.
- The id is the last backup of the chain. The shell checks the chain before it starts the restore.
- `at` restores the data as it was at that time. Without `at`, the restore uses the latest point of the
  chain. `backup chain <leaf-backup-id>` shows the times that you can use.
- The time is UTC, such as `2026-08-10 04:10:00.250`. It can also have an offset, such as
  `2026-08-09 23:10:00-05:00`, or be Unix milliseconds.
- If the server does not answer before `BackupTimeout=`, the restore can still continue on the server.
- A cluster needs more steps. See
  [Backup and Restore](https://camusdb.github.io/docs/backup-and-restore/).
