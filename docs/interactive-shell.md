# Interactive Shell

On an ANSI terminal, `camus-cli` starts a rich line editor. The prompt is `camus>`. A statement
that continues on more lines shows `   ->`.

## Shell commands

The shell runs these commands itself. All other text goes to the server as SQL.

| Command | Action |
| --- | --- |
| `use <database>[@<edition>]` | Make `<database>` the current database. See [Switching databases](#switching-databases). |
| `source <file> [--force]` | Run a file of statements. See [Scripting](scripting.md#script-files). |
| `\d [name]`, `\d+ [name]` | List the relations, or describe one. See [Describing objects](#describing-objects). |
| `\dt`, `\dv`, `\dm`, `\ds`, `\di [pattern]` | List the tables, views, materialized views, sequences or indexes. |
| `\df [pattern]`, `\df+ [pattern]` | List the inline functions. See [Inline functions, procedures and triggers](#inline-functions-procedures-and-triggers). |
| `\dp [pattern]`, `\dp+ [pattern]` | List the procedures that `CALL` can run. See [Inline functions, procedures and triggers](#inline-functions-procedures-and-triggers). |
| `\de [pattern]`, `\de+ [pattern]` | List the schema editions. See [Schema editions](#schema-editions). |
| `\l [pattern]`, `\l+ [pattern]` | List the databases. `\list` is the same command. See [Listing databases](#listing-databases). |
| `\stats` | Show the disk, CPU and memory of each node. See [Node stats](#node-stats). |
| `show prepared [sql]`, `\prepared` | Show the statements that the driver keeps prepared. |
| `\plan [flow\|table]` | Set how `EXPLAIN` shows a plan. See [Query plans](output.md#query-plans-explain). |
| `\export csv\|json\|yaml [to <file>] <query>` | Write the rows of a query to a file. See [Exporting](output.md#exporting-a-result-set). |
| `backup …` | Take and manage [backups](backups.md). |
| `clear` | Clear the screen. |
| `help`, `\h`, `\?`, `?`, `/help` | List the shell commands. |
| `exit`, `quit`, `\q`, `/quit`, `/exit` | Leave the shell. |

A `/` prefix is the same as `\` for `\d`, `\df`, `\dp`, `\de`, `\l`, `\list`, `\plan`, `\stats` and
`\export`.

## Switching databases

```sql
use northwind;
use `order details`;
use northwind@v2;
use `order details`@v2;
```

`use` opens the connection again with the new database. Quote a name that is a keyword or that
has spaces, with backticks or double quotes. `use` works at the prompt, in script files, with `-e`
and with `-f`. The shell refuses `use` in an open transaction.

The database must exist. For a database that does not exist, `use` fails, and the shell keeps the
current database:

```text
camus> use nowhere;
CamusException (CADB0010): Database 'nowhere' does not exist
```

In a script, the script stops at the line of the `use`, with exit status `1`. The shell checks the
database with `SHOW DATABASE`. If you cannot read the database, the check cannot tell, and the shell
switches to it.

`<database>@<edition>` selects a [schema edition](#schema-editions). `use` also fails for an edition that
does not exist or that is retired (`CADB0853`). When the deadline of a migration closed the previous
edition (`CADB0858`), `use` works, because `\de` still works there.

### Database aliases

An alias is an old name that keeps working after a rename. Thus you can rename a database before you
change its clients:

```sql
rename database shop to store with (alias = true, deadline = '7 days');
show database aliases;
alter database store drop alias shop;
```

- `use shop` and `-c "…;Database=shop"` work with the alias. The shell then shows the alias as the
  current database, and `show database` shows the real name.
- These three statements need no current database. They run outside an open transaction.
- `show tables from <database>` and `show statement stats` also need no current database.

## Listing databases

`\l` lists the databases that you can see, in the order of their names. `\list` is the same command, as in
psql. A pattern can have the `*` and `?` wildcards, and the match is not case-sensitive.

`\l+` and `\list+` add these columns:

| Column | Value |
| --- | --- |
| `Parent` | The database that `create database … branch from` named. Empty for a database that is not a branch, and for a parent that you cannot see. |
| `Aliases` | The [aliases](#database-aliases) of the database. |
| `Description` | The comment that `comment on database` set. |

```text
camus> \l+
List of databases
┌───────────┬────────┬─────────┬─────────────┐
│ Name      │ Parent │ Aliases │ Description │
├───────────┼────────┼─────────┼─────────────┤
│ feature_x │ store  │         │             │
│ store     │        │ shop    │ Main store  │
└───────────┴────────┴─────────┴─────────────┘
2 rows in set (00:00:00.0845054)
```

- The commands need no current database. They work at the prompt, in script files and with `-e`.
- `\l` sends one statement. `\l+` sends two more statements for each database in the list, so a pattern
  makes it faster on a server with many databases.
- The description needs the `SELECT` privilege on the whole database. Without it, the database stays in the
  list, and a line below the table shows the error.
- psql also shows the owner, the encoding and the size. The server has no statement that gives these values
  for a database.

With `-e` or `-f`, [`--format json` or `--format yaml`](output.md#json-and-yaml) gives one row for each
database. `\l` gives the same fields as `show databases`. `\l+` adds `Parent`, `Aliases` and `Description`.
`Aliases` is an array, and a database with no parent or no description has `null`:

```shell
camus-cli -e '\l+' --format json | jq '.[] | select(.Parent == "store") | .Database'
```

## Describing objects

The `\d` commands work like the psql commands of the same names. The shell builds each answer from
`SHOW` statements.

| Command | Result |
| --- | --- |
| `\d` | A list of the tables, views, materialized views and sequences. |
| `\d <name>` | A description of the object. |
| `\d+ <name>` | The same description, with the comments and the view definition. |
| `\dt`, `\dv`, `\dm`, `\ds`, `\di` | A list of the tables, views, materialized views, sequences or indexes. |

The letters combine: `\dtv` lists the tables and the views. A name or a pattern can have the `*`
and `?` wildcards. The match is not case-sensitive. Put a name in backticks to match it with no
wildcards. A pattern after `\di` matches the index names.

```text
camus> \d robots
Table "robots"
┌──────────┬─────────┬──────────┬─────────┐
│ Column   │ Type    │ Nullable │ Default │
├──────────┼─────────┼──────────┼─────────┤
│ id       │ OID     │ not null │         │
│ name     │ STRING  │ not null │         │
│ year     │ INT64   │          │ 2024    │
│ owner_id │ OID     │          │         │
│ price    │ FLOAT64 │          │         │
└──────────┴─────────┴──────────┴─────────┘
Indexes:
    "~pk" PRIMARY KEY (id)
    "~fk_robots_owner_id_fkey" (owner_id)
    "robots_name_idx" UNIQUE (name)
    "robots_year_idx" (year) INCLUDE (price)
Foreign-key constraints:
    "robots_owner_id_fkey" FOREIGN KEY (owner_id) REFERENCES owners (id)
```

The description of each kind of object has these parts:

- A table: the columns, the indexes, the check constraints, the foreign keys and the triggers.
  `\d+` adds the column comments, the table comment, the `WITH` options and the `CREATE TRIGGER`
  statement of each inline trigger.
- A view: the columns. `\d+` adds the view definition.
- A materialized view: the columns, the indexes, and the status of its data. `\d+` adds the view
  definition.
- A sequence: its settings and the column that owns it. `\d+` adds the comment.

The `\d` commands need a current database. They work at the prompt, in script files and with `-e`.
They always write tables, also with `--format json` or `--format yaml`. For rows that a program
reads, use the `SHOW` statements. See
[Inspecting the database](https://camusdb.github.io/docs/sql-inspection/).

`\d` does not show the foreign keys of other tables that point to a table.

An expression index shows its key as the server writes it, with each column name in backticks:

```text
Indexes:
    "users_lower_email" UNIQUE ((lower(`email`)))
    "users_mixed" (`score` DESC, (jsonb_object_field_text(`doc`, 'email')))
```

## Inline functions, procedures and triggers

An inline function is a SQL scalar function with a C# body in the statement. An inline procedure is
a procedure with a C# body, and `CALL` runs it. An inline trigger is a row trigger with a C# body.
The server compiles each body. See
[Inline functions](https://github.com/camusdb/camusdb/blob/main/docs/csharp-extensions.md#inline-functions),
[Procedures in C#](https://github.com/camusdb/camusdb/blob/main/docs/csharp-extensions.md#procedures-in-c)
and [Triggers in C#](https://github.com/camusdb/camusdb/blob/main/docs/csharp-extensions.md#triggers-in-c)
for the rules of the body. Type the statements as you type other SQL:

```sql
CREATE FUNCTION slugify(s STRING) RETURNS STRING LANGUAGE csharp AS $$
    // A quote, a semicolon or -- in the body is C#, not SQL.
    return s.Trim().ToLowerInvariant().Replace(' ', '-');
$$;

CREATE TRIGGER slug ON posts BEFORE INSERT, UPDATE LANGUAGE csharp AS $$
    if (NEW!.title is { } title)
        NEW.slug = slugify(title);
$$;

CREATE PROCEDURE rename_post(title STRING, new_title STRING) LANGUAGE csharp AS $$
    await Sql.Set("t", title).Set("n", new_title)
             .ExecuteAsync("UPDATE posts SET title = @n WHERE title = @t");
$$;

CALL rename_post('Draft', 'First post');
```

The shell reads the text between `$$` and `$$` as raw text:

- A semicolon, a quote or a comment in the body does not end the statement.
- `Enter` in an open body adds a line. The statement runs after the closing `$$` and the `;`.
- The shell does not change curly quotes in the body.
- A body that holds `$$` takes a quote with a tag, as in `$fn$ ... $fn$`. Only the same tag ends it.

This is also true for script files and `-e`.

`\d <table>` lists the triggers of a table, of the two forms. `\d+ <table>` adds the body of
each inline trigger. For rows that a program reads, use `SHOW TRIGGERS [ON <table>]` and `SHOW CREATE TRIGGER <name> ON <table>`.

```text
camus> \d posts
…
Triggers:
    "slug" BEFORE INSERT, UPDATE LANGUAGE csharp
    "audit" AFTER INSERT, UPDATE, DELETE EXTERNAL NAME 'MyCompany.Ext.AuditTrigger'
```

`\df` lists the inline functions of the current database. A pattern can have the `*` and `?`
wildcards. `\df+` adds the generation, the compile state on this node, and the `CREATE FUNCTION`
statement of each function. It also shows the code of a dropped or replaced function that a
running statement still holds, with the state `unloading`. For rows that a program reads, use
`SHOW FUNCTIONS` and `SHOW CREATE FUNCTION`.

```text
camus> \df
List of functions
┌─────────┬───────────┬─────────┬──────────────┬──────────┬───────┐
│ Name    │ Arguments │ Returns │ Null input   │ Language │ Owner │
├─────────┼───────────┼─────────┼──────────────┼──────────┼───────┤
│ slugify │ s STRING  │ STRING  │ returns null │ csharp   │ ada   │
└─────────┴───────────┴─────────┴──────────────┴──────────┴───────┘
```

`\dp` lists the procedures that `CALL` can run in the current database: the inline procedures and the
procedures of the installed C# extensions. The `Extension` column shows only when the list has a
procedure of an extension. `\dp+` adds the same details as `\df+`. An extension procedure has no source
to show. For rows that a program reads, use `SHOW PROCEDURES` and `SHOW CREATE PROCEDURE`. In psql, `\dp`
is a different command, which lists privileges.

```text
camus> \dp
List of procedures
┌─────────────┬────────────────────────────────┬────────┬───────┐
│ Name        │ Arguments                      │ Form   │ Owner │
├─────────────┼────────────────────────────────┼────────┼───────┤
│ rename_post │ title STRING, new_title STRING │ csharp │ ada   │
└─────────────┴────────────────────────────────┴────────┴───────┘
```

When a body does not compile (`CADB0838`) or uses a type or a member that the server refuses
(`CADB0839`), the server gives a line and a column in the body. The shell shows a caret under that
position in the statement, for each of the first three problems. This applies to
`CREATE FUNCTION`, to `CREATE PROCEDURE` and to `CREATE TRIGGER … LANGUAGE csharp`:

```text
CamusException (CADB0838): Function 'broken' does not compile: (2,12): CS0103: The name 'z' does
not exist in the current context

      return z.Trim();
             ^ CS0103: The name 'z' does not exist in the current context
```

## Transactions

The shell tracks the transaction that `begin` (or `start transaction`) opens:

- Only one transaction can be open at a time.
- Each statement goes in the open transaction, DDL too. The server decides whether a statement can
  run in a transaction. `TRUNCATE` cannot, because a `ROLLBACK` cannot undo it: it fails with
  `CADB0538`.
- A statement for the whole server runs outside the transaction, and `rollback` does not undo it.
  These statements are `CREATE`, `ALTER`, `DROP` and `RENAME DATABASE`, the user and grant statements, the
  cluster settings and `CANCEL QUERY`. `ALTER DATABASE` includes the statements that complete and roll
  back a [schema edition](#schema-editions).
- `GRANT` and `REVOKE EXECUTE ON EXTENSION`, `FUNCTION` or `PROCEDURE` are different from the other
  grants. They go to the current database, in the open transaction. The server makes a change for
  `PUBLIC` part of the transaction, and commits a grant to a user at once.
- The exit commands do not work while a transaction is open. Run `commit` or `rollback` first.
- If a statement in the transaction fails, the shell rolls back the transaction and forgets it. If
  `commit` or `rollback` fails, the shell forgets the transaction.
- After `commit`, the shell shows the commit timestamp of the transaction, for example
  `Commit timestamp: HLC(1:1763820000000:0)`. The timestamp puts the commit in its order among the
  other commits of the cluster. A transaction that wrote nothing has no commit timestamp. A server
  older than CamusDB 0.18.4 does not send it.

`begin` and `start transaction` take the PostgreSQL transaction modes:

```sql
begin read only;
begin isolation level read committed;
start transaction isolation level serializable, read only;
```

| Mode | Result |
| --- | --- |
| `read only` | The server refuses each write, schema statement and `nextval()` in the transaction with `CADB0849`. |
| `read write` | The transaction can read and write. This is the default. |
| `isolation level serializable` | The strongest level. With `read only`, the transaction reads one snapshot and takes no locks. |
| `isolation level read committed` | Each read sees the latest committed data. |

A mode that the statement does not name comes from the connection, for example from `--isolation`.
The comma between two modes is optional. The shell does not open a transaction for a mode that
CamusDB does not have, such as `repeatable read` or `deferrable`. After `begin`, the shell shows the
modes that the statement named.

### Schema statements in a transaction

The server setting `transactional_ddl_enabled` (on by default) decides what a schema statement does
in a transaction:

- With the setting off, `CREATE`, `ALTER` and `DROP` commit at once. A later `rollback` does not undo
  them.
- With the setting on, `commit` makes the rows and the schema change visible together, and
  `rollback` undoes both. Other sessions do not see the change before `commit`. The server refuses
  with `CADB0538` each schema statement that it cannot run in a transaction yet, for example a
  foreign key, `SET NOT NULL` or a sequence statement. One transaction with schema changes can run
  at a time in each database. A transaction that waits more than 30 seconds for its turn fails with
  `CADB0504`.

The completion loads the names of the relations, functions, procedures and triggers outside the
transaction. Thus, with the setting on, a table that the transaction creates is not in the completion
before `commit`.
After `commit` or `rollback` of a transaction with a schema statement, the shell loads the names
again.

See [Transactions](https://camusdb.github.io/docs/sql-transactions/) for the server side.

## Schema editions

A schema edition is a named version of the schema of a database. With editions, the old clients use
the old names and the new clients use the new names, at the same time and on the same rows. This needs
a server newer than CamusDB 0.19.1. See
[Schema editions](https://github.com/camusdb/camusdb/blob/main/docs/schema-editions.md) for the rules
of the server.

1. Start a transaction, and make `begin edition` its first schema statement. The `commit` publishes the
   edition.

   ```sql
   begin;
   begin edition 'v2' with (deadline = '2 days');
   alter table orders rename to customer_orders;
   alter table customer_orders alter column total type int64
     using (cast(total * 100 as int64))
     down using (cast(total as float64) / 100);
   commit;
   ```

2. Read both editions. `use shop@v2` selects the new edition, and `use shop` the edition that the
   clients with no edition get.
3. Move the clients to `Database=shop@v2`. `\de` shows how many statements each edition got.
4. End the migration. Each of these statements names its database, so it needs no current database:

   ```sql
   alter database shop complete edition 'v2';   -- remove the previous edition; you cannot undo this
   alter database shop rollback edition 'v2';   -- or go back to the previous edition
   alter database shop alter edition 'v2' set (deadline = '6 hours');
   ```

`\de` lists the editions of the current database:

```text
camus> \de
List of editions (times in UTC)
┌──────┬─────────┬────────┬─────────────────────┬──────────┬──────────────────┐
│ Name │ State   │ Parent │ Deadline            │ Requests │ Unnamed requests │
├──────┼─────────┼────────┼─────────────────────┼──────────┼──────────────────┤
│ v2   │ Active  │ base   │ 2026-12-18 01:12:54 │ 3        │ 6                │
│ base │ Current │        │                     │ 2        │ 0                │
└──────┴─────────┴────────┴─────────────────────┴──────────┴──────────────────┘
```

- `Requests` counts the statements that named the edition. `Unnamed requests` counts the statements
  that named no edition.
- Three more columns show only when an edition has a problem: `Previous edition closed` (the deadline
  passed), `Error` (a completion or a rollback stopped) and `Unanswered nodes` (the counts are not
  complete).
- `\de+` adds the times of the last use, and the changes of a live migration.
- For all the columns, use `show editions\G` and `show edition 'v2'`. In psql, `\de` is a different
  command, which lists foreign tables.

Notes:

- The server refuses `complete edition` with `CADB0859` when a client used the previous edition a short
  time ago. The statements of the shell count too. Run `use shop@v2`, wait, then complete the edition
  again. `force` at the end of the statement skips the check.
- If a statement of the block fails, the shell rolls back the transaction, and the server publishes
  nothing.
- An `alter table … using` computes a value for each stored row, so it can take a long time. For this
  statement, for `complete edition`, for `rollback edition` and for `analyze`, the shell waits up to one
  hour. For other statements, the limit is 60 seconds.
- `rollback edition` shows a warning that names the objects that it dropped.

## Node stats

`\stats` shows the disk, CPU and memory of the server. It uses the node stats call of the server
(`GET /v1/admin/stats`, or `GetNodeStats` with `Protocol=grpc`), so the credentials and the TLS
settings of the connection apply.

```text
camus> \stats
       Address: http://localhost:5095
          Node: 1 (standalone, Raft endpoint localhost:7070)
       Version: 0.20.5
        Uptime: 2.03:14:05
           CPU: 1.82% of 8 processors, average of 60 s
  Load Average: 3.00, 3.19, 3.42 (1, 5, 15 min)
Process Memory: 161.25 MB
       GC Heap: 11.11 MB (12.34 MB committed, no limit)
   Host Memory: 2.64 GB available of 8 GB
     Data Disk: 95.64 GB available of 228.27 GB
     Data Path: /var/lib/camusdb (mount point /)
    Data Files: 272.74 KB
  Minimum Free: 64 MB (writes stop below this)

1 nodes in set (00:00:00.011)
```

- A node answers for itself only. The shell asks each node of the `Endpoint=` list. If a node gives
  no stats, the shell shows the other nodes and then an error, and `-e` exits with status `1`.
- With authentication on, the account must be a superuser or have the `MONITOR` privilege:
  `GRANT MONITOR ON *.* TO <user>`.
- The command needs no current database. It works at the prompt, in script files and with `-e`, but
  not in `--tui`.
- `unknown` is a value that the node cannot read. A line below the fields gives the reason.
- A red line tells when the node blocks writes because the disk is too full.

With `-e` or `-f`, [`--format json` or `--format yaml`](output.md#json-and-yaml) gives one row for each
node. The sizes are in bytes, and a value that the node cannot read is `null`. `disks` and `errors`
are arrays:

```shell
camus-cli -e '\stats' --format json | jq '.[] | {address, free: .disks[0].available_bytes}'
```

For the meaning of each value, see
[Node stats](https://github.com/camusdb/camusdb/blob/main/docs/node-stats.md) in the server documentation.
For the counters of the engine, use `show engine stats`.

## Prepared statements

After the driver sees the same SQL two times, it prepares that statement on the server. The result
is the same as inline. `show prepared` shows the state of the last statement, or of the statement
that you give:

```text
camus> show prepared
Prepared statements: 1 (MaxAutoPrepare=128, AutoPrepareMinUsages=2)
  prepared     select id from robots where year = 1984
(the statement you ran last)
```

A typed statement is usually `inline`, because its values make each run different text. Two
connection string keys control the feature:

- `MaxAutoPrepare=` is the number of statements that stay prepared. `0` turns the feature off.
- `AutoPrepareMinUsages=` is the number of runs before the driver prepares a statement.

See [Prepared Statements](https://camusdb.github.io/docs/prepared-statements/).

## Multiline input

`Shift+Enter` starts a new line. A pasted `Enter` is a new line, not a run. The shell also
continues a statement that has an open quote, an open `$$` function body, an open parenthesis or a
trailing comma.

Semicolons separate statements. A semicolon in a quoted string or in a `$$` function body does not.

## Keyboard shortcuts

| Key | Action |
| --- | --- |
| `Enter` | Run the current statement. |
| `Shift+Enter` | Start a new line. |
| `Up` / `Down` | Go to the previous or next line. On the first or last line, go through history. |
| `Ctrl+Left` / `Ctrl+Right` | Move one word. |
| `Home` / `End` | Go to the start or end of the line. |
| `PageUp` / `PageDown` | Go to the first or last line. |
| `Tab` / `Ctrl+Tab` | Go to the next or previous completion. |
| `Esc` | While a statement runs, cancel it. |
| `Ctrl+C` | While a statement runs, cancel it. At the prompt, clear the line. On an empty line, exit. |

## Cancel a statement

Press `Esc` or `Ctrl+C` while a statement runs. The shell stops the statement and shows
`Cancelled with ESC` or `Cancelled with Ctrl+C`, then a new prompt.

- You can cancel a query, a write, DDL and `\export`.
- You cannot cancel `BEGIN`, `COMMIT` or `ROLLBACK`. If a `COMMIT` stops halfway, the shell cannot
  know whether the transaction committed.
- In a transaction, a cancel rolls back the whole transaction, the same as a failed statement.
- Outside a transaction, the server commits each write by itself. If the server finished the write
  before the cancel arrived, the change stays. The shell shows a note after a cancelled write.
- Text that you type while the statement runs stays. It appears at the next prompt.
- Over REST, the server also stops the statement. Over gRPC, the default transport, the shell stops
  at once, but the server finishes the statement. The client does not tell the server about the
  cancel yet.

In a script (`-f`) or with `-e`, `Ctrl+C` ends the shell, and it rolls back an open transaction.

## Syntax coloring

The editor colors keywords, functions, shell commands, constants and strings, and comments. The
word lists follow the server grammar. The inline functions of the current database are colored as
functions. A `$$` function body has the color of a string, also when it continues on more lines. A
string or a `/* */` comment that continues on more lines also keeps its color. A colored word that the server does not reserve is still a
valid table or column name.

After `backup`, the subcommand has the color of a shell command, and a backup id has the color of a
string. Words such as `list` and `chain` have no color in SQL.

SQL in the output has the same colors. See [SQL in the output](output.md#sql-in-the-output).

## Autocompletion

`Tab` completes the word at the cursor. The suggestions depend on the word before it:

| After | Suggestions |
| --- | --- |
| `from`, `into`, `update`, `join`, `table`, `view`, `desc`, `describe`, `truncate`, `references` | Tables and views of the current database. |
| `using` in `delete from <table> [alias] using` | Tables and views of the current database. |
| `\d`, `\d+`, as the first word | Tables, views and sequences. |
| `show statistics for`, `create trigger <name> on`, `show triggers on` | Tables. |
| `drop trigger`, `show create trigger` | Triggers of the current database. |
| `drop trigger <name> on`, `show create trigger <name> on` | The tables that have a trigger with that name. |
| `create index <name> on`, `drop index <name> on` (also with `unique`, `inverted`, `if [not] exists`) | Tables. |
| `show ranges from index` | `table@index`. |
| `drop index [if exists]` | `table.index`. |
| `alter table <table> drop index [if exists]` | The indexes of that table. |
| `alter`, `drop`, `show create`, `comment on` + `sequence` | Sequences. |
| `set cluster setting`, `reset cluster setting` | Configuration keys. |
| `drop function [if exists]`, `alter function`, `show create function`, `create or replace function` | Inline functions of the current database. |
| `\df`, `\df+`, as the first word | Inline functions of the current database. |
| `drop procedure [if exists]`, `alter procedure`, `show create procedure`, `create or replace procedure` | Inline procedures of the current database. |
| `\dp`, `\dp+`, as the first word | Inline procedures of the current database. |
| `language` | `csharp`. |
| `call`, as the first word | Inline procedures of the current database, and procedures of the loaded C# extensions. |
| `external name` | Trigger types of the loaded C# extensions, in quotes. |
| Any other word | Keywords, functions (also the inline functions) and shell commands. |

In a statement that starts with `WITH`, the table suggestions show the CTE (common table
expression) names of that statement first. A CTE name hides a table with the same name.

```sql
select * from us⇥              -- "users"
with t as (select 1) select * from ⇥ -- "t", then the tables
show ranges from index users@⇥ -- "users@by_email", "users@~pk", …
drop index users.⇥             -- "users.by_email", …
```

The shell loads table, view, sequence, inline function, inline procedure and trigger names at start,
after `use`, and after a statement that changes the schema or ends an edition migration. A dropped
function stays colored until the shell starts again. It loads the indexes of a table at the first `Tab` that needs them. If that
load is slow, that `Tab` completes nothing, and the next one uses the loaded names.

The names of C# extensions (functions, procedures, trigger types) load one time, at start, with
`SHOW EXTENSIONS`. This command needs a superuser. For other users, these names are not colored or
suggested.

## History

The shell saves the statements that you run:

| Platform | Path |
| --- | --- |
| Any, when `XDG_STATE_HOME` is set | `$XDG_STATE_HOME/camusdb/history.json` |
| Linux and macOS | `~/.config/camusdb/history.json` |
| Windows | `%LOCALAPPDATA%\camusdb\history.json` |

- Only your user can read the file. It keeps the last 2,000 statements.
- The shell saves it at exit and on `Ctrl+C`.
- Two identical statements in sequence are kept one time.
- A statement with a password (`create user … identified by '…'`, `alter user …`) is not saved.
  `Up` recalls it until the session ends.

`--no-history` turns the file off.
