# Output

```text
+----+------+
| id | name |
+----+------+
| 1  | Ada  |
+----+------+
1 rows in set (00:00:00.0123456)

Query OK, 1 rows affected (00:00:00.0123456)
```

An `INSERT`, `UPSERT`, `UPDATE` or `DELETE` with a `RETURNING` list shows the returned rows, then the
`Query OK` line. A statement that starts with a `WITH` clause runs as the statement after the clause.
Thus `WITH … SELECT` shows rows, and `WITH … UPDATE … RETURNING` shows the returned rows.

A `CREATE TABLE … AS SELECT` shows the rows that it copied, as in `Query OK, 6 rows affected`. Other
DDL writes no rows and shows `Query OK, 0 rows affected`.

Each value shows in the form that you can type back into a statement. For example, `bytes` is an
`x'…'` literal, and `numeric` has all its digits.

A `timestamp` shows as `2012-12-31 12:36:00`, in UTC. It has a fraction only when the fraction is not
zero. An `interval` shows as `5 days 12:37:00`, as in psql. A server that does not mark its interval
columns sends an interval as a plain string, and the shell then shows the ISO-8601 text,
`P5DT12H37M`. JSON, YAML and CSV always have the ISO-8601 text of both types.

The server can send a warning with a statement that succeeded. The shell shows it under the
`Query OK` line. Today the server sends one for a time-travel copy that copied no rows, because the
history at that snapshot can be reclaimed already:

```text
Query OK, 0 rows affected (00:00:00.0414918)
Warning: AS OF SYSTEM TIME copy into 'orders_restored' inserted no rows. The source may have been
empty at that snapshot; ...
```

This applies to `INSERT … SELECT … AS OF SYSTEM TIME` and `CREATE TABLE … AS SELECT … AS OF SYSTEM
TIME`. With `--format json` or `--format yaml`, the warning goes to standard error, with the
`Query OK` line.

An error shows the exception type, the error code and the message. If the message gives a line
and a column, the shell shows that line with a `^` under the column. `CADB0516`, `CADB0517`,
`CADB0519`, `CADB0847`, `CADB0853` and `CADB0859` also show a hint. The hint of `CADB0517` tells whether a
`GRANT` can give the right, or whether only the owner or a superuser has it. `CADB0533` shows a hint when the server refuses a
part of a recursive CTE (`WITH RECURSIVE`). `CADB0560` (a recursive CTE went past its limit) and
`CADB0561` (a function in `FROM` made too many rows) show the `SET CLUSTER SETTING` statement that
raises the limit. See [Error Codes](https://camusdb.github.io/docs/error-codes/).

## SQL in the output

SQL that the shell shows has the [colors of the prompt](interactive-shell.md#syntax-coloring):

- The statement of `SHOW CREATE TABLE`, `VIEW`, `MATERIALIZED VIEW`, `SEQUENCE`, `FUNCTION`,
  `PROCEDURE` and `TRIGGER`.
- The statements of `SHOW QUERIES`, `SHOW SLOW QUERIES`, `SHOW TRANSACTIONS` and
  `SHOW STATEMENT STATS`.
- The indexes, constraints, triggers and definitions of `\d`, `\d+`, `\df+` and `\dp+`.
- The statement of `show prepared`, and the line of a statement that an error shows.

The name of a result column decides: `sql`, a name that ends with `_sql`, or a name that starts with
`create` and a space. Thus a column of your own with such a name also has colors.

The colors show only in a terminal. A pipe and a file get the SQL as plain text, also with
`--force-rich`.

## Vertical output (`\G`)

End a statement with `\G` instead of `;` to show one column on each line:

```text
camus> select * from users\G
*************************** 1. row ***************************
  id: 1
name: Ada
1 rows in set (00:00:00.0123456)
```

`\G` also works in a list of statements (`select 1; select 2\G`).

## JSON and YAML

`--format json` or `--format yaml`, with `-e` or `-f`, writes rows for another program:

```shell
camus-cli demo -e "select id, name from users" --format json | jq '.[].name'
```

- Standard output has only the rows. The row counts, `Query OK` lines and errors go to standard
  error. A failed statement still exits with status `1`.
- Each statement that returns rows gives one document: a JSON array of objects, or a YAML sequence
  of mappings. `---` separates YAML documents. No rows gives `[]`. A statement such as
  `create table` gives no document.
- The `backup` commands, `\stats` and `\l` also give a document. See [Backups](backups.md#json-and-yaml),
  [Node stats](interactive-shell.md#node-stats) and
  [Listing databases](interactive-shell.md#listing-databases).
- `\G` has no effect. Without `-e` or `-f`, these formats are an error.

| SQL type | JSON | YAML |
| --- | --- | --- |
| `int64`, `float32`, `float64` | number. `NaN`, `Infinity` and `-Infinity` are strings. | number. `.nan`, `.inf` and `-.inf`. |
| `bool` | `true` or `false` | `true` or `false` |
| `null` | `null` | `null` |
| `numeric` | string, so that no digit is lost | string |
| `string`, `uuid`, `date`, `timestamp` | string | string |
| `interval` (an expression only) | ISO-8601 string, as in `P1DT2H` | string |
| `bytes` | base64 string, not clipped | `!!binary` |
| `array` | array | flow sequence (`[1, 2, 3]`) |
| `jsonb`, `json` | the document itself. A number keeps all its digits. | the document as flow syntax (`{"a": [1, 2]}`) |

## Exporting a result set

`\export` writes the rows of a query to a CSV, JSON or YAML file, not to the screen:

```sql
\export csv select * from titles
\export json to titles.json select id, title from titles where production_year > 2000
/export yaml to 'my titles.yaml' select * from titles
```

- Without `to <file>`, the name is the first table after `FROM` with the date and time, for
  example `titles-20261014-134650.csv`. Without `FROM`, the name starts with `export`. The file
  goes in the current directory.
- At the prompt, the shell asks for the name, with the suggestion filled in. `Ctrl+C` clears the
  line, and a second `Ctrl+C` cancels. In a script, the shell uses the suggestion.
- Quote a name with a space. `~/` is your home directory. An existing file is replaced.
- The query must return rows (`SELECT`, `WITH … SELECT`, `SHOW`, `EXPLAIN`).
- JSON and YAML have the same shape as [`--format`](#json-and-yaml). CSV has a header record. In
  CSV, a null is an empty field, `bytes` is base64, and an array or a `jsonb` value is its JSON
  text.
- The rows go to a temporary file first. If the query fails, the target file does not change.

## Query plans (`EXPLAIN`)

The shell shows `EXPLAIN` as a flow, from the source at the top to the result at the bottom. Each
operator is a box in the color of its family. An arrow shows the rows that the upper operator
produces:

```text
╭─ SOURCE ─────────────────────────────────────────────────────────────────╮
│ table-scan  title  Highest cost                                          │
│ Reads every row of the table.                                            │
│ table=title                                                              │
│ est. cost 600 (83%)                                                      │
│ ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━──────────── │
╰──────────────────────────────────────────────────────────────────────────╯
                                      │ est. 60 rows
                                      ▼
╭─ JOIN ───────────────────────────────────────────────────────────────────╮    ┌┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┐
│ index-nested-loop-join                                                   │ ◀╌╌┆ Right input                ┆
│ For each left row, finds the matching right rows through an index.       │    ┆ looked up in index         ┆
│ on=ci.movie_id = t.id, index=movie_id_cast_info, left=t.id,              │    ┆ movie_id_cast_info         ┆
│ right=movie_id                                                           │    └┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┘
│ est. cost 120 (17%)                                                      │
│ ━━━━━━━━━━━━──────────────────────────────────────────────────────────── │
╰──────────────────────────────────────────────────────────────────────────╯
```

- The bar is the part of the plan cost for that operator. `Highest cost` marks the most costly
  operator.
- A dashed box shows the second input of a join. On a narrow terminal, it is a line in the join
  box.
- A set operation (`UNION`, `INTERSECT`, `EXCEPT`) shows a `LEFT OPERAND` box and a
  `RIGHT OPERAND` box with the plan of each operand. The `recursive-union` of a recursive CTE
  shows a `NON-RECURSIVE TERM` box and a `RECURSIVE TERM` box.
- A derived table, a CTE or a view shows a `QUERY OF <alias>` box above its
  `derived-table-scan`, with the plan of its query.
- A join whose right input is a derived table shows a `LEFT INPUT` box and a `RIGHT INPUT` box.
- Boxes in a box show a branch of a branch, for example a CTE that reads another CTE.
- The `QUERY OF` and `INPUT` boxes need a server that sends the `depth` column of `EXPLAIN`. With
  an older server, the shell reads the plan rows in their order, and only a set operation gets
  boxes.
- A reader of a CTE that the statement computes one time shows `Computed once` with the CTE name.
  The first reader runs the query of the CTE and keeps its rows. The other readers read the kept
  rows.
- With `EXPLAIN (ANALYZE)`, the arrows show measured and estimated rows, and each operator shows
  its storage counters. `Estimate off Nx` marks a difference of 10 times or more. A derived table
  with a `QUERY OF` box also shows the time of its query.

`\plan table` shows the plan rows as a table. `\plan flow` shows the flow again. `\plan` alone
shows the setting, which stays until exit. `\G`, `--format json|yaml` and `--tui` always show the
plan rows.
