/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Client;
using System.Diagnostics;
using static SqlKind;

namespace CamusDb.SqlSh.Tui;

/// <summary>
/// Runs the statements of a tab. One run is allowed at a time, in any tab. A run captures its tab
/// when it starts and writes its rows, status and messages to that tab only, so the user can change
/// tabs while it runs.
///
/// <para>Statements are classified by <see cref="SqlKind"/>, the same code the line-editor shell uses,
/// so a statement runs in the same place and against the same connection in both modes.</para>
/// </summary>
internal sealed class StatementRunner
{
    private readonly TuiSession _session;
    private readonly TuiContext _context;
    private readonly CatalogPane _catalog;
    private readonly SqlCompletion? _completion;

    // True when a schema statement ran in the open transaction. With the server setting
    // transactional_ddl_enabled on, the catalog does not see the change until COMMIT, so the catalog
    // and the completion load again when the transaction ends (mirrors ShellSession).
    private bool _transactionChangedSchema;

    private CancellationTokenSource? _cancel;

    public StatementRunner(TuiSession session, TuiContext context, CatalogPane catalog, SqlCompletion? completion)
    {
        _session = session;
        _context = context;
        _catalog = catalog;
        _completion = completion;
    }

    /// <summary>The tab of the run in progress. Null when nothing runs.</summary>
    public QueryTab? RunningTab { get; private set; }

    public void Cancel() => _cancel?.Cancel();

    // Runs only the statement at the cursor. The editor text comes back from the last session, so
    // running the whole editor every time ran its old INSERT and DDL statements again too. The cursor
    // belongs to a statement from its first character up to the character after its terminator, so a
    // cursor at the end of "select 1;" runs that statement. A cursor after the last statement runs the
    // last statement.
    public void RunCurrent(QueryTab tab)
    {
        string text = tab.Editor.Text;
        int cursor = tab.Editor.CursorOffset;

        // Folding smart quotes keeps every character at its offset, and a folded quote opens a string
        // here just as it does when the statement runs.
        SqlScanner scanner = new();
        List<SqlStatement> statements = scanner.Feed(NormalizeSmartQuotes(text)).ToList();
        statements.AddRange(scanner.Flush());

        if (statements.Count == 0)
            return;

        SqlStatement pick = statements.FirstOrDefault(s => cursor <= s.End + 1, statements[^1]);

        Start(tab, text[pick.Start..(pick.End + 1)]);
    }

    public void Start(QueryTab tab, string text)
    {
        if (_context.Running)
            return;

        text = text.Trim();

        if (text.Length == 0)
            return;

        _context.Running = true;
        RunningTab = tab;
        _cancel = new CancellationTokenSource();
        tab.Results.SetStatus("Running…");

        _ = RunScriptAsync(tab, text, _cancel.Token);
    }

    // The editor holds a script, not a single statement, so it is split the same way -e is. Each
    // statement reports its own outcome. The last one that returns rows fills the grid.
    private async Task RunScriptAsync(QueryTab tab, string text, CancellationToken token)
    {
        ResultView results = tab.Results;
        RunLog log = new();
        string current = "";
        int grid = results.GridVersion;

        try
        {
            await results.ClosePageAsync();

            foreach ((string sql, bool _) in EscapeStringIntoLines(NormalizeSmartQuotes(text)))
            {
                if (token.IsCancellationRequested)
                {
                    log.Add("cancelled");
                    results.AddMessage("", "cancelled", false);
                    break;
                }

                current = sql;
                int before = log.Entries.Count;

                await RunStatementAsync(results, sql, log, token);

                foreach ((string entry, bool error) in log.Entries.Skip(before))
                    results.AddMessage(sql, entry, error);
            }
        }
        // ESC or Ctrl+C stopped the statement. The client reports that with an exception, but it is not
        // an error of the statement. A write outside a transaction can still commit when the cancel
        // arrives late, and an open transaction stays open, as after a failed statement.
        catch (Exception) when (token.IsCancellationRequested)
        {
            log.Add("cancelled");
            results.AddMessage(current, "cancelled", false);
        }
        catch (Exception ex)
        {
            log.Fail(ex.Message);
            results.AddMessage(current, ex.Message, true);
        }
        finally
        {
            // A failed run opens the messages, because the status line can be too short for the
            // error. A run that fills the grid shows the grid.
            if (log.Failed)
            {
                results.ShowMessages = true;
                results.MessageFollow = true;
            }
            else if (results.GridVersion != grid)
            {
                results.ShowMessages = false;
            }

            RunningTab = null;
            _context.Running = false;
            results.SetStatus(
                log.Entries.Count == 0 ? "Nothing to run." : string.Join("   ·   ", log.Entries.Select(e => e.Text)),
                log.Failed);
        }
    }

    internal async Task RunStatementAsync(ResultView results, string sql, RunLog log, CancellationToken token)
    {
        if (string.IsNullOrWhiteSpace(sql))
            return;

        // USE belongs to the shell, not the server: the database lives in the connection string.
        if (IsUseDatabase(sql, out string database))
        {
            if (_session.Transaction is not null)
                throw new InvalidOperationException("There's an active transaction, please commit or rollback before switching databases");

            await _session.SwitchDatabaseAsync(database);
            await _catalog.OnDatabaseChangedAsync();
            log.Add($"database changed to {database}");
            return;
        }

        // Backups are node-wide REST admin calls with rich table output of their own. They stay at
        // the prompt rather than getting a second, worse rendering here.
        if (IsBackupCommand(sql, out _))
        {
            log.Add("backup commands are only available at the prompt, not in --tui");
            return;
        }

        // The node stats are fields and a table for each node, which the grid cannot show.
        if (IsNodeStatsCommand(sql, out _))
        {
            log.Add("\\stats is only available at the prompt, not in --tui");
            return;
        }

        // The refusal stops the run, as a failed statement does. The server did not see the statement,
        // so an open transaction stays open.
        if (_context.ReadOnly)
            ReadOnlyGuard.Check(sql);

        bool needsDb = !IsServerLevelDDL(sql) && !IsSystemLevelQuery(sql);

        if (needsDb && !_session.HasDatabase)
        {
            log.Fail("no database selected — run `use <database>`");
            return;
        }

        Stopwatch stopwatch = Stopwatch.StartNew();
        CamusConnection connection = _session.Connection;

        // SHOW EXTENSIONS and SHOW GRANTS FOR PUBLIC with a current database go on the session connection
        // (mirrors ShellSession).
        if (RunsWithoutDatabase(sql, _session.ConnectionString))
        {
            await using CamusConnection sys = await _session.OpenEndpointAsync();
            log.Add(await QueryAsync(results, sys, sql, log, token));
        }
        else if (IsQueryable(sql))
        {
            log.Add(await QueryAsync(results, connection, sql, log, token));
        }
        // A statement for the whole server goes on a connection with no database. In an open
        // transaction, only a cancel, a kill or a flush goes there. Every other one, and a GRANT on a
        // function, goes with the transaction in the DDL below, where the server refuses the ones that
        // a later ROLLBACK cannot undo (mirrors ShellSession).
        else if (RunsOnEndpoint(sql, _session.ConnectionString, inTransaction: _session.Transaction is not null))
        {
            await using CamusConnection sys = await _session.OpenEndpointAsync();
            (int affected, string? warning) = await DdlAsync(sys, sql, transaction: null, log, token);
            log.Add(DdlOutcome(affected, stopwatch.Elapsed));
            AddWarning(log, warning);

            // The end of an edition migration changes the relation names of the current database, and
            // CREATE, DROP and RENAME DATABASE change the database list in the catalog.
            if (IsEditionLifecycle(sql) && _session.HasDatabase)
                await _catalog.RefreshAsync();
            else if (IsDatabaseDDL(sql))
                await _catalog.LoadAsync();
        }
        // DDL in the database goes in the open transaction, so the server decides whether it can run
        // there. TRUNCATE cannot, and fails with CADB0538. With transactional_ddl_enabled on, COMMIT and
        // ROLLBACK also apply to CREATE, ALTER and DROP (mirrors ShellSession).
        else if (IsDDL(sql))
        {
            (int affected, string? warning) = await DdlAsync(connection, sql, _session.Transaction, log, token);
            log.Add(DdlOutcome(affected, stopwatch.Elapsed));
            AddWarning(log, warning);

            if (_session.Transaction is not null)
                _transactionChangedSchema = true;

            // A CREATE or DROP changes what the catalog should show.
            if (ChangesTableSet(sql))
                await _catalog.RefreshAsync();
            else if (ChangesIndexSet(sql))
                _completion?.InvalidateIndexes();
            else if (ChangesFunctionSet(sql) && _completion is not null)
                await _completion.RefreshInlineFunctionsAsync(connection);
            else if (ChangesProcedureSet(sql) && _completion is not null)
                await _completion.RefreshInlineProceduresAsync(connection);
            else if (IsTriggerDDL(sql) && _completion is not null)
                await _completion.RefreshTriggersAsync(connection);
        }
        else if (IsBeginTx(sql))
        {
            if (_session.Transaction is not null)
                throw new InvalidOperationException("There's an active transaction already");

            // BEGIN READ ONLY and the other modes (mirrors ShellSession).
            CamusTransactionOptions options = BeginStatement.Parse(sql);

            // No transaction is open yet, so a BEGIN that did not reach a server goes to the next endpoint.
            _session.Transaction = await EndpointFailover.RunAsync(
                connection, transaction: null, () => connection.BeginTransactionAsync(options), CancellationToken.None, NoteRetry(log));
            _transactionChangedSchema = false;

            string? modes = BeginStatement.DescribeModes(options);
            log.Add(modes is null ? $"transaction started ({stopwatch.Elapsed})" : $"transaction started, {modes} ({stopwatch.Elapsed})");
        }
        else if (IsCommitTx(sql))
        {
            CamusTransaction transaction = _session.Transaction
                ?? throw new InvalidOperationException("There's no active transaction");

            try
            {
                await transaction.CommitAsync();

                string? timestamp = transaction.CommitTimestamp?.ToString();
                log.Add(timestamp is null ? $"committed ({stopwatch.Elapsed})" : $"committed at {timestamp} ({stopwatch.Elapsed})");
            }
            finally
            {
                _session.Transaction = null;
                await OnTransactionEndedAsync();
            }
        }
        else if (IsRollbackTx(sql))
        {
            CamusTransaction transaction = _session.Transaction
                ?? throw new InvalidOperationException("There's no active transaction");

            try
            {
                await transaction.RollbackAsync();
                log.Add($"rolled back ({stopwatch.Elapsed})");
            }
            finally
            {
                _session.Transaction = null;
                await OnTransactionEndedAsync();
            }
        }
        else if (IsReturningWrite(sql))
        {
            await WriteAsync(results, sql, log, token);
        }
        else
        {
            await using CamusCommand cmd = connection.CreateCamusCommand(sql);
            cmd.CommandTimeout = TimeoutSeconds(sql);
            cmd.Transaction = _session.Transaction;

            int affected = await EndpointFailover.RunAsync(
                connection, _session.Transaction, () => cmd.ExecuteNonQueryAsync(token), token, NoteRetry(log));
            log.Add($"{affected} rows affected ({stopwatch.Elapsed})");
            AddWarning(log, cmd.LastWarning);
        }
    }

    // Loads the catalog and the completion again when the transaction that ended ran a schema
    // statement. A failed load keeps the old names, because the statement itself completed.
    private async Task OnTransactionEndedAsync()
    {
        if (!_transactionChangedSchema)
            return;

        _transactionChangedSchema = false;

        if (!_session.HasDatabase)
            return;

        try
        {
            await _catalog.RefreshAsync();

            if (_completion is not null)
            {
                await _completion.RefreshInlineFunctionsAsync(_session.Connection);
                await _completion.RefreshInlineProceduresAsync(_session.Connection);
                await _completion.RefreshTriggersAsync(_session.Connection);
            }
        }
        catch (Exception)
        {
            // The catalog and the completion keep the names they had.
        }
    }

    // Outside a transaction, a statement that did not reach a server goes to the next endpoint of the
    // Endpoint= list. The status line tells it, because stderr is under the screen of the TUI.
    private static Action<Exception> NoteRetry(RunLog log)
    {
        return ex => log.Add($"{ex.Message.TrimEnd('.')} — sent again to the next endpoint");
    }

    // The server sends a warning with a statement that succeeded but that the user should look at
    // twice: today, a time-travel copy that copied no rows. It goes after the outcome of the statement.
    private static void AddWarning(RunLog log, string? warning)
    {
        if (!string.IsNullOrEmpty(warning))
            log.Add($"warning: {warning}");
    }

    // Returns the rows that the statement wrote, and the warning that the server sent with it, or null.
    // Only a CREATE TABLE … AS SELECT writes rows.
    private static async Task<(int Affected, string? Warning)> DdlAsync(
        CamusConnection connection, string sql, CamusTransaction? transaction, RunLog log, CancellationToken token)
    {
        using CamusCommand cmd = connection.CreateCamusCommand(sql);
        cmd.CommandTimeout = TimeoutSeconds(sql);
        cmd.Transaction = transaction;

        await EndpointFailover.RunAsync(connection, transaction, () => cmd.ExecuteDDLAsync(token), token, NoteRetry(log));

        return (Math.Max(0, cmd.LastRecordsAffected), cmd.LastWarning);
    }

    // "OK" for DDL that writes no rows, as before, and the count for a CREATE TABLE … AS SELECT.
    internal static string DdlOutcome(int affected, TimeSpan elapsed)
    {
        return affected > 0 ? $"OK, {affected} rows affected ({elapsed})" : $"OK ({elapsed})";
    }

    // Reads the first page and leaves the reader open, so scrolling can pull the rest.
    private async Task<string> QueryAsync(ResultView results, CamusConnection connection, string sql, RunLog log, CancellationToken token)
    {
        await results.ClosePageAsync();

        Stopwatch stopwatch = Stopwatch.StartNew();

        CamusCommand cmd = connection.CreateSelectCommand(sql);
        cmd.CommandTimeout = TimeoutSeconds(sql);
        cmd.Transaction = _session.Transaction;

        // The client reads every row before ExecuteReaderAsync returns, so without the token ESC and
        // Ctrl+C had no effect until the server sent the whole result. The grid owns the command only
        // after StartGrid, so a failure before that disposes it here.
        CamusDataReader reader;

        try
        {
            reader = await EndpointFailover.RunAsync(
                connection, _session.Transaction, () => cmd.ExecuteReaderAsync(token), token, NoteRetry(log));
        }
        catch
        {
            await cmd.DisposeAsync();
            throw;
        }

        TimeSpan first = stopwatch.Elapsed;

        results.StartGrid(cmd, reader);

        int wanted = _context.LimitOn ? Math.Min(TuiContext.LimitRows, TuiContext.PageRows) : TuiContext.PageRows;
        int got = await results.FetchAsync(wanted, log, token);

        return results.PageDone
            ? $"{results.Rows.Count} rows in {stopwatch.Elapsed}"
            : $"{got} rows so far (first in {first}) — scroll for more";
    }

    // An INSERT, UPSERT, UPDATE or DELETE runs through a reader, so a RETURNING list can show its rows
    // in the grid. The server sends a reader with columns only for a RETURNING list. Any other write
    // leaves the grid as it is and logs the count, as before. The RETURNING rows are already in memory
    // on the client, so they are read now and the reader closes at once.
    private async Task WriteAsync(ResultView results, string sql, RunLog log, CancellationToken token)
    {
        Stopwatch stopwatch = Stopwatch.StartNew();

        await using CamusCommand cmd = _session.Connection.CreateCamusCommand(sql);
        cmd.CommandTimeout = TimeoutSeconds(sql);
        cmd.Transaction = _session.Transaction;

        CamusDataReader reader = await EndpointFailover.RunAsync(
            _session.Connection, _session.Transaction, () => cmd.ExecuteReaderAsync(token), token, NoteRetry(log));
        int affected = reader.RecordsAffected;

        if (reader.FieldCount > 0)
        {
            await results.ClosePageAsync();

            results.StartGrid(null, reader);

            // The display cap still applies, so the grid can show fewer rows than the count.
            await results.FetchAsync(int.MaxValue, log, token);
        }

        log.Add($"{affected} rows affected ({stopwatch.Elapsed})");

        // A time-travel INSERT … SELECT that copied no rows comes with a warning from the server.
        AddWarning(log, reader.Warning);
    }
}
