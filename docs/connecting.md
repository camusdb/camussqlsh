# Connecting

```shell
camus-cli                 # local server, no current database
camus-cli northwind       # local server, current database "northwind"
camus-cli -c "Endpoint=http://db.example.com:5095;Database=northwind"
```

With no connection string, the shell tries gRPC on `http://localhost:5096`, then REST on
`http://localhost:5095`. The banner shows the endpoint, the transport and the database:

```text
Connected to http://localhost:5096 over gRPC, database: northwind
```

Without a database name, use `use <database>` to select one.

The name can select a [schema edition](interactive-shell.md#schema-editions), as in
`camus-cli northwind@v2` or `Database=northwind@v2`. It can also be a
[database alias](interactive-shell.md#database-aliases).

## Connection string

- `Endpoint` is necessary. It can be a comma-separated list of nodes. See
  [A list of nodes](#a-list-of-nodes).
- Without a `Protocol` key, the shell tries gRPC, then REST, on the same endpoint. Set
  `Protocol=grpc` or `Protocol=rest` to use one transport only.
- `-c` accepts every key of the .NET driver. See the
  [.NET driver documentation](https://camusdb.github.io/docs/dotnet-driver/).
- A database argument with `-c` is the same as `Database=` in the connection string. It can come
  before or after `-c`: `camus-cli northwind -c "Endpoint=…"`. When `-c` also has `Database=` with
  another name, the shell stops with exit status `1` and names both. Case is not important:
  `Northwind` and `northwind` are one database.

## A list of nodes

```shell
camus-cli -c "Endpoint=http://node1:5096,http://node2:5096,http://node3:5096;Database=northwind"
```

A stopped node does not stop the shell:

- At startup, the shell pings the nodes in turn. It connects when one node answers.
- The driver sends each statement to the next node of the list. When the driver cannot connect to
  a node, it skips that node for 30 seconds.
- When a statement cannot connect to its node, the shell sends it to the next node. It writes a
  warning to stderr. The shell does this only for a statement that did not reach a server, so a
  statement does not run twice.
- In a transaction, each statement goes to the node that started the transaction. When that node
  stops, the statement fails.

When no node answers, the error names each node:

```text
Connection failed (CADB0001): None of the 2 endpoints answered (http://node1:5096, http://node2:5096):
  CADB0001: Endpoint http://node1:5096 could not be reached: Error connecting to subchannel.
  CADB0001: Endpoint http://node2:5096 could not be reached: Error connecting to subchannel.
```

## Authentication

```shell
camus-cli northwind -u app                 # prompts: Password:
camus-cli northwind -u app -p              # -p with no value prompts too
CAMUS_PASSWORD=app-secret camus-cli northwind -u app
```

The shell sends the password one time to get a short-lived token. All subsequent statements send
the token. The banner names the user.

Other ways to give credentials:

- `CAMUS_USER` and `CAMUS_PASSWORD`.
- `User=` and `Password=` in `-c`. A flag wins over the same key in `-c`.
- `--token`, or `CAMUS_ACCESS_TOKEN`, for a token that you got elsewhere. The shell does not renew
  it, so the session ends when the token expires.

Do not use `-p <password>` on a shared host. Every process on the machine can read a command line.

For users, grants and server settings, see
[Authentication](https://camusdb.github.io/docs/sql-authentication/).

## Plaintext endpoints

The shell refuses to send credentials to an `http://` endpoint that is not on this machine. It
stops before the password goes on the network:

```text
$ camus-cli northwind -c "Endpoint=http://db.internal:5095" -u app
Connection failed (CADB0519): This connection string configures credentials against the Endpoint
'http://db.internal:5095', which is neither https nor loopback.
```

Use `https://` for a remote server. If TLS ends in front of the server on a safe network, add
`--allow-insecure-credentials`. The shell writes a warning to stderr and connects. Nothing checks
that the network is safe.
