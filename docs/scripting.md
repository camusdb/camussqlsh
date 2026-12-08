# Scripting

## Running SQL with `-e`

```shell
camus-cli northwind -e "select * from users"
camus-cli demo -e "insert into users (id, name) values (1, 'Ada'); select * from users"
camus-cli demo -e "select * from users\G" > users.txt
```

The output is the same as at the prompt, without the banner. A failed statement makes the process
exit with status `1`. For machine-readable rows, see [JSON and YAML](output.md#json-and-yaml).

## Running a .sql file

```shell
camus-cli northwind -f schema.sql
cat schema.sql | camus-cli northwind -f -
camus-cli northwind < schema.sql                             # the same as -f -
camus-cli demo -f seed.sql -e "select count(*) from users"   # the file runs first
```

`-f` reads the file as `source` does. At the first failed statement, it prints the error, the
statement and its line, and exits with status `1`.

When standard input is a pipe or a file, and there is no `-e` or `-f`, the shell reads standard
input as `-f -` does. It does not show the prompt. A line with `exit`, `quit` or `\q` ends the
script, as the end of the file does.

## Script files

```sql
source ./seed.sql
source ./seed.sql --force
```

The shell reads the file as a stream, so the file size is not important. The shell splits
statements at semicolons. It ignores a semicolon in:

- Single-quoted and double-quoted strings, and backtick identifiers.
- `$$ … $$` and `$tag$ … $tag$` dollar-quoted text, the body of `CREATE FUNCTION`, of
  `CREATE PROCEDURE` and of `CREATE TRIGGER … LANGUAGE csharp`. The text is raw up to the same quote: it can hold quotes,
  semicolons and comments.
- `--` line comments and `/* */` block comments.
- `#` line comments before the first token of a statement.

After the first token of a statement, `#` is an operator, not a comment. The server reads `#` as
XOR, and `#>`, `#>>` and `#-` as `jsonb` operators. The shell sends the rest of the line to the
server, so `SELECT 5 # -1` returns `-6`. A `#` comment line between two statements, or after the
`;` that ends a statement, is a comment. The shell accepts doubled quotes (`'it''s'`) and backslash
escapes (`'it\'s'`). It removes comments before it sends a statement.

A shell command ends at the end of its line, as in psql. A semicolon after it is optional:

```sql
\plan table
use northwind
\dt
insert into users (id, name) values (1, 'Ada');
```

This applies to the `\` commands, the same commands with `/`, `use` and `backup`. `\export` is
different: it ends at a semicolon, because its query can take more than one line.

The shell stops at the first failure and shows the file and line. A shell command with a bad
argument, such as `\plan tables`, is a failure too. `--force` continues past failures and shows a
summary at the end. A failure in an open transaction always stops the file. A `use` in an open
transaction also stops it. A shell command with a bad argument does not reach the server, so in an
open transaction `--force` continues past it, and the transaction stays open.
