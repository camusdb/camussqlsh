
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Client;

internal static class ConnectionHelper
{
    internal static void Validate(string connectionString)
    {
        // Read through the same quote-aware parser the driver uses, so a quoted value carrying a
        // ';' — a password, or a RoutingNodes map — is one value here too.
        string? endpoint = SqlKind.GetConnValue(connectionString, "Endpoint");

        // Endpoint accepts a comma-separated pool of nodes, which the driver round-robins over, so
        // each member is validated on its own. The whole value is not a URI.
        string[] endpoints = endpoint is not null
            ? endpoint.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            : [];

        if (endpoints.Length == 0 || endpoints.Any(e => !Uri.TryCreate(e, UriKind.Absolute, out _)))
        {
            throw new ArgumentException("Connection string must include a valid Endpoint. Example: Endpoint=http://localhost:5095");
        }
    }

    /// <summary>
    /// Copies the reader's current row into a dictionary keyed by column name.
    ///
    /// <para>Each cell is taken as the driver holds it, so every one of the thirteen
    /// <see cref="ColumnType"/> members arrives with its own backing field. A per-type rebuild
    /// through the reader's typed accessors cannot do that: it has no branch for
    /// <see cref="ColumnType.Bytes"/>, <see cref="ColumnType.Date"/>,
    /// <see cref="ColumnType.DateTime"/>, <see cref="ColumnType.Float32"/> or
    /// <see cref="ColumnType.Array"/>, so each of those reached the display as the text
    /// <c>GetString</c> makes of it — <c>System.Byte[]</c> for a bytes column.</para>
    /// </summary>
    internal static Dictionary<string, ColumnValue> ReadCurrentRow(CamusDataReader reader)
    {
        Dictionary<string, ColumnValue> row = new(reader.FieldCount);

        for (int i = 0; i < reader.FieldCount; i++)
            row[reader.GetName(i)] = reader.GetColumnValue(i);

        return row;
    }

    /// <summary>
    /// The reader's current row for a table, for <c>\G</c> or for the grid of the full-screen mode. It is
    /// the row of <see cref="ReadCurrentRow"/>, with each interval as <c>5 days 12:37:00</c>. The JSON,
    /// YAML and CSV writers read the row itself, so an interval keeps its ISO-8601 text there.
    /// </summary>
    internal static Dictionary<string, ColumnValue> ReadDisplayRow(CamusDataReader reader)
    {
        Dictionary<string, ColumnValue> row = ReadCurrentRow(reader);

        for (int i = 0; i < reader.FieldCount; i++)
        {
            if (!IntervalText.IsIntervalColumn(reader, i))
                continue;

            ColumnValue value = reader.GetColumnValue(i);

            if (value is { Type: ColumnType.String, StrValue: { } iso })
            {
                value.StrValue = IntervalText.FromIso(iso);
                row[reader.GetName(i)] = value;
            }
        }

        return row;
    }

    internal static async Task<CamusConnection> OpenAsync(string connectionString)
    {
        Validate(connectionString);

        // CamusDB has no server-side sessions to pool; the gRPC stream pool is tuned with the
        // ChannelPoolSize= connection-string key, which callers can set on their own string.
        CamusConnectionStringBuilder builder = new(connectionString);

        CamusConnection connection = new(builder);
        await connection.OpenAsync();

        await PingAnyEndpointAsync(connection);

        return connection;
    }

    // Pings the endpoints of the list in turn until one answers. The client sends each ping to the next
    // endpoint of the list. It sets aside for 30 s each endpoint that it cannot connect to, so the
    // statements that follow do not go to a stopped node either. The connection fails only when no
    // endpoint answers. Then the error names each endpoint. With one endpoint, its error stays as it is.
    internal static async Task PingAnyEndpointAsync(CamusConnection connection)
    {
        IReadOnlyList<string> endpoints = connection.Endpoints;
        List<Exception> failures = [];

        for (int i = 0; i < endpoints.Count; i++)
        {
            try
            {
                CamusPingCommand ping = connection.CreatePingCommand();
                await ping.ExecuteNonQueryAsync();
                return;
            }
            catch (Exception ex) when (endpoints.Count > 1 && EndpointFailover.CanTryNextEndpoint(ex))
            {
                failures.Add(ex);
            }
        }

        throw EndpointFailover.NoEndpointAnswered(endpoints, failures);
    }

    // The server's code for a database that does not exist.
    internal const string DatabaseDoesNotExist = "CADB0010";

    // The server's code for an edition that does not exist or takes no requests, as in shop@v9.
    private const string EditionNotSelectable = "CADB0853";

    // The server's code for a statement or a name that it cannot read, as in shop@ or shop@v2@v3.
    private const string InvalidInput = "CADB0400";

    // Opens a connection to the database of `connectionString` for `use`, and checks that the database
    // exists. The ping of OpenAsync checks the node only. So without this check, `use nowhere` printed
    // "Database changed", and the next statement failed with CADB0010.
    internal static async Task<CamusConnection> OpenDatabaseAsync(string connectionString)
    {
        CamusConnection connection = await OpenAsync(connectionString);

        await EnsureDatabaseExistsAsync(connection);

        return connection;
    }

    // Runs SHOW DATABASE on the database of the connection, as the EF Core provider of CamusDB does. The
    // server opens the database first, so a database that does not exist fails with CADB0010, and that
    // error goes to the caller. So does the error for an edition that the server cannot select. Each other
    // failure lets the switch go on, as before this check: a missing SELECT privilege (CADB0517) means that
    // the database exists, and a server without SHOW DATABASE must not stop `use`. A previous edition whose
    // deadline passed (CADB0858) refuses the check too, but SHOW EDITIONS still works there, and the user
    // can need it to set a new deadline. The next statement then reports what is wrong.
    internal static async Task EnsureDatabaseExistsAsync(CamusConnection connection)
    {
        try
        {
            await using CamusCommand cmd = connection.CreateSelectCommand("SHOW DATABASE");

            await using CamusDataReader reader = await cmd.ExecuteReaderAsync();

            while (await reader.ReadAsync())
            {
            }
        }
        catch (CamusException ex) when (!NamesNothing(ex.Code, connection.Database))
        {
        }
    }

    // Whether the error means that no database or edition has the name. CADB0400 is also the answer to a
    // statement that the server does not know, so it counts only for a name with an edition.
    private static bool NamesNothing(string code, string? database)
    {
        return code is DatabaseDoesNotExist or EditionNotSelectable ||
               (code == InvalidInput && database?.Contains('@') == true);
    }

    /// <summary>
    /// Opens the first connection string in <paramref name="attempts"/> that connects, returning
    /// the live connection together with the connection string that won. Used to prefer gRPC and
    /// silently fall back to REST when the gRPC endpoint can't be reached; the last attempt's
    /// exception is rethrown if every attempt fails.
    /// </summary>
    internal static async Task<(CamusConnection Connection, string ConnectionString)> OpenFirstAsync(
        IReadOnlyList<string> attempts)
    {
        Exception? lastError = null;

        for (int i = 0; i < attempts.Count; i++)
        {
            string attempt = attempts[i];
            try
            {
                CamusConnection connection = await OpenAsync(attempt);
                return (connection, attempt);
            }
            catch (Exception ex) when (i < attempts.Count - 1)
            {
                // Not the last attempt: remember the error and fall through to the next transport.
                lastError = ex;
            }
        }

        // Only reached when the list was empty; the loop rethrows the final attempt's error otherwise.
        throw lastError ?? new InvalidOperationException("No connection attempts were provided.");
    }
}
