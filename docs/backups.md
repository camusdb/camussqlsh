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

## JSON and YAML

With `-e` or `-f`, [`--format json` or `--format yaml`](output.md#json-and-yaml) writes the result for
another program:

```shell
camus-cli -e "backup full" --format json | jq -r '.[0].backup_id'
camus-cli -e "backup list" --format json | jq -r '.[] | select(.status == "ok") | .backup_id'
```

| Command | Columns |
| --- | --- |
| `full`, `incremental`, `coordinated`, `list` | `backup_id`, `type`, `created_at`, `parent_backup_id`, `partitions`, `status` (`ok`, `substituted` or `invalid`), `status_reason`, `cluster_id`, `coordinator_node` |
| `chain` | The same columns, and `min_recoverable_at` and `max_recoverable_at`. Only the first backup has these two times. |
| `restore` | `folder`, `backup_id`, `entries_applied`, `last_entry_at` |
| `gc`, `gc preview` | `kind` (`backup`, `file` or `directory`), `name`, `type`, `created_at`, `bytes`, `reason` |

Each command gives an array, also when it has one row. The times are UTC. The other lines, such as
`Backup OK`, go to standard error.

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
