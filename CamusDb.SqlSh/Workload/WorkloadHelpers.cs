
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Client;

internal static class WorkloadHelpers
{
    /// <summary>A single bound parameter: the <c>@name</c> placeholder, its column type, and its value.</summary>
    internal readonly record struct Param(string Name, ColumnType Type, object? Value)
    {
        /// <summary>Lets a plain <c>("@name", type, value)</c> tuple stand in for a <see cref="Param"/>.</summary>
        public static implicit operator Param((string Name, ColumnType Type, object? Value) tuple)
            => new(tuple.Name, tuple.Type, tuple.Value);
    }

    internal static Param P(string name, ColumnType type, object? value) => new(name, type, value);

    internal static async Task DDL(CamusConnection conn, string sql)
    {
        using CamusCommand cmd = conn.CreateCamusCommand(sql);
        cmd.CommandTimeout = 60;
        await cmd.ExecuteDDLAsync();
    }

    internal static async Task Exec(CamusConnection conn, string sql, CamusTransaction? tx = null, CancellationToken ct = default)
    {
        using CamusCommand cmd = conn.CreateCamusCommand(sql);
        cmd.CommandTimeout = 60;
        cmd.Transaction = tx;
        await cmd.ExecuteNonQueryAsync(ct);
    }

    /// <summary>Runs a non-query with bound parameters. Values never travel inside the SQL text.</summary>
    internal static async Task ExecWithParams(
        CamusConnection conn, string sql, Param[] parameters, CamusTransaction? tx = null, CancellationToken ct = default)
    {
        using CamusCommand cmd = conn.CreateCamusCommand(sql);
        cmd.CommandTimeout = 60;
        cmd.Transaction = tx;
        foreach (Param p in parameters)
            cmd.Parameters.Add(p.Name, p.Type, p.Value);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// Runs <paramref name="body"/> in one transaction of the <c>run</c> phase, then commits it.
    ///
    /// <para>A failure before the commit, or a commit that the server refused, rolls the transaction
    /// back: nothing applied. A commit that went out and got no verdict (see
    /// <see cref="CommitOutcome.IsUnknown"/>) throws <see cref="CommitOutcomeUnknownException"/> and has
    /// no rollback: the server can have applied the commit, and a rollback would only race it.
    /// <see cref="WorkloadRun"/> counts that case apart from the errors.</para>
    /// </summary>
    internal static async Task RunTransactionAsync(
        CamusConnection conn, CamusTransactionOptions txOptions, Func<CamusTransaction, Task> body, CancellationToken ct = default)
    {
        CamusTransaction tx = await conn.BeginTransactionAsync(txOptions, ct);
        bool committing = false;

        try
        {
            await body(tx);

            committing = true;
            await tx.CommitAsync(ct);
        }
        catch (Exception ex) when (committing && CommitOutcome.IsUnknown(ex))
        {
            throw new CommitOutcomeUnknownException(ex);
        }
        catch
        {
            try { await tx.RollbackAsync(); } catch { }
            throw;
        }
    }

    /// <summary>
    /// Runs one write with no transaction in the <c>run</c> phase. The statement commits on its own, so a
    /// failure with no verdict throws <see cref="CommitOutcomeUnknownException"/>, as a commit does in
    /// <see cref="RunTransactionAsync"/>.
    /// </summary>
    internal static async Task ExecWriteAsync(CamusConnection conn, string sql, Param[] parameters, CancellationToken ct = default)
    {
        try
        {
            await ExecWithParams(conn, sql, parameters, tx: null, ct);
        }
        catch (Exception ex) when (CommitOutcome.IsUnknown(ex))
        {
            throw new CommitOutcomeUnknownException(ex);
        }
    }

    /// <summary>Runs a query with bound parameters and drains the reader, returning the row count.</summary>
    internal static async Task<int> QueryWithParams(
        CamusConnection conn, string sql, Param[] parameters, CancellationToken ct = default)
    {
        using CamusCommand cmd = conn.CreateSelectCommand(sql);
        cmd.CommandTimeout = 30;
        foreach (Param p in parameters)
            cmd.Parameters.Add(p.Name, p.Type, p.Value);

        CamusDataReader reader = await cmd.ExecuteReaderAsync(ct);
        int rows = 0;
        while (await reader.ReadAsync(ct))
            rows++;
        return rows;
    }

    /// <summary>
    /// Registers a workload's hot statements with the server before the measured phase starts, and
    /// returns how many are prepared afterwards.
    ///
    /// <para>The driver would prepare them on its own after a couple of executions, so this changes
    /// no results — it only keeps the warm-up out of the numbers, which otherwise charges the first
    /// executions of every statement an extra round trip and skews the early per-second samples.</para>
    ///
    /// <para>Best-effort by design: a server with no prepared-statement support declines, the driver
    /// keeps running the statement inline, and the workload proceeds unchanged.</para>
    /// </summary>
    internal static async Task<int> PrepareAllAsync(CamusConnection conn, IReadOnlyList<string> statements)
    {
        int prepared = 0;

        foreach (string sql in statements)
        {
            using CamusCommand cmd = conn.CreateCamusCommand(sql);
            cmd.CommandTimeout = 30;

            try
            {
                await cmd.PrepareAsync();
                prepared++;
            }
            catch
            {
                // Preparing is an optimization, never a precondition: a statement that fails to
                // register here simply runs inline once the workload starts.
            }
        }

        return prepared;
    }

    /// <summary>
    /// Runs <paramref name="body"/> over <paramref name="source"/> with at most <paramref name="degree"/>
    /// operations in flight. Init paths use this so seeding isn't a strictly serial round-trip-per-row
    /// walk: the transport multiplexes the concurrent commands over its pooled streams.
    /// </summary>
    internal static Task ForEachAsync<T>(IEnumerable<T> source, int degree, Func<T, Task> body)
    {
        ParallelOptions options = new() { MaxDegreeOfParallelism = Math.Max(1, degree) };
        return Parallel.ForEachAsync(source, options, async (item, _) => await body(item));
    }

    /// <summary>Splits <paramref name="source"/> into fixed-size chunks so each chunk can be one transaction.</summary>
    internal static List<List<T>> Chunk<T>(IEnumerable<T> source, int size)
    {
        List<List<T>> chunks = [];
        List<T> current = new(size);

        foreach (T item in source)
        {
            current.Add(item);
            if (current.Count < size)
                continue;

            chunks.Add(current);
            current = new List<T>(size);
        }

        if (current.Count > 0)
            chunks.Add(current);

        return chunks;
    }

    /// <summary>Server codes meaning "this row is already there" — see CamusDBErrorCodes.</summary>
    private const string DuplicatePrimaryKeyCode = "CADB0402";
    private const string DuplicateUniqueKeyCode = "CADB0300";

    /// <summary>
    /// Server codes for a <b>definite non-commit</b> — see CamusDBErrorCodes. CADB0502 is a commit
    /// aborted by the coordinator (conflict or deadline); CADB0504 is a pre-write transient (routing
    /// or lock acquisition failed before any data was written). Both guarantee nothing was committed,
    /// so replaying the batch from a fresh BEGIN is unconditionally safe.
    /// </summary>
    private const string TransactionConflictCode = "CADB0502";
    private const string TransactionMustRetryCode = "CADB0504";

    private const int DefaultSeedAttempts = 4;

    // Definite aborts get a more generous budget than unknown-outcome timeouts: replaying them is
    // always safe, and under a 64-writer seed flood the coordinator sheds load with exactly these.
    private const int MaxDefiniteAbortAttempts = 10;

    /// <summary>
    /// Seed-path wrapper around <see cref="RunBatch"/> that survives a lost commit reply.
    /// <para>
    /// A commit that times out client-side (<see cref="OperationCanceledException"/> out of the gRPC
    /// batcher) leaves the outcome <b>unknown</b>: the request reached the wire, so the server may well
    /// have committed it. Replaying such a transaction from <c>BEGIN</c> is only safe when the work is
    /// idempotent — which is exactly the case for the init paths, whose batches are INSERTs with
    /// deterministic primary keys and disjoint key ranges. If the lost commit did land, the replay comes
    /// back with a duplicate-key error, and because a batch commits all-or-nothing that error <i>is</i>
    /// the confirmation that the batch is already durable.
    /// </para>
    /// <para>
    /// Do not use this for the <c>run</c> workloads: their statements are read-modify-write
    /// (<c>balance = balance - @amount</c>) and a replay would double-apply.
    /// </para>
    /// </summary>
    internal static async Task RunSeedBatch(
        CamusConnection conn,
        CamusTransactionOptions txOptions,
        IEnumerable<(string Sql, Param[] Parameters)> statements,
        int maxAttempts = DefaultSeedAttempts)
    {
        int unknownReplays = 0;
        int abortRetries = 0;

        while (true)
        {
            try
            {
                await RunBatch(conn, txOptions, statements);
                return;
            }
            catch (CamusException ex) when (unknownReplays > 0 && IsDuplicateKey(ex))
            {
                // Only reachable after an unknown-outcome replay: an earlier attempt's commit was
                // durable after all, we just never saw the reply. Treat the batch as seeded. Gated on
                // unknownReplays (not abortRetries) because only a lost reply creates that ambiguity —
                // after a definite abort a duplicate key would be a real error.
                return;
            }
            catch (CamusException ex) when (IsDefiniteAbort(ex) && abortRetries < MaxDefiniteAbortAttempts - 1)
            {
                // The coordinator aborted the commit (conflict or deadline) or refused pre-write:
                // nothing was committed, so a replay cannot double-apply. Back off and go again.
                abortRetries++;
                await Task.Delay(SeedRetryDelay(abortRetries));
            }
            catch (OperationCanceledException) when (unknownReplays < maxAttempts - 1)
            {
                // Client-side commit/statement timeout. Back off before replaying; the jitter keeps a
                // fleet of parallel writers from retrying in lockstep.
                unknownReplays++;
                await Task.Delay(SeedRetryDelay(unknownReplays));
            }
        }
    }

    private static bool IsDuplicateKey(CamusException ex)
        => ex.Code is DuplicatePrimaryKeyCode or DuplicateUniqueKeyCode;

    private static bool IsDefiniteAbort(CamusException ex)
        => ex.Code is TransactionConflictCode or TransactionMustRetryCode;

    // 100 ms x 2^attempt, plus up to 100 ms of jitter.
    private static TimeSpan SeedRetryDelay(int attempt)
        => TimeSpan.FromMilliseconds(100d * (1 << Math.Min(attempt, 4)) + Random.Shared.Next(100));

    /// <summary>
    /// Executes a chunk of parameterized statements inside one transaction, using the workload's
    /// concurrency options (optimistic + serializable by default).
    /// </summary>
    internal static async Task RunBatch(
        CamusConnection conn,
        CamusTransactionOptions txOptions,
        IEnumerable<(string Sql, Param[] Parameters)> statements)
    {
        CamusTransaction tx = await conn.BeginTransactionAsync(txOptions);
        try
        {
            foreach ((string sql, Param[] parameters) in statements)
                await ExecWithParams(conn, sql, parameters, tx);

            await tx.CommitAsync();
        }
        catch
        {
            try { await tx.RollbackAsync(); } catch { }
            throw;
        }
    }
}
