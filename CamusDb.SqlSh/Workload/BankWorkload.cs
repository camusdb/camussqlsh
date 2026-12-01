
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Client;
using Spectre.Console;
using static WorkloadHelpers;

internal static class BankWorkload
{
    private const int BatchSize = 10;

    private const string AccountInsertSql =
        "INSERT INTO accounts (id, balance) VALUES (@id, @balance)";

    private const string TransferInsertSql =
        "INSERT INTO transactions (id, debit_account, credit_account, amount, created_at) " +
        "VALUES (@id, @debit_account, @credit_account, @amount, @created_at)";

    private const string DebitSql = "UPDATE accounts SET balance = balance - @amount WHERE id = @id";
    private const string CreditSql = "UPDATE accounts SET balance = balance + @amount WHERE id = @id";

    /// <summary>
    /// Every statement the <c>run</c> phase issues, for the prepared-statement warm-up. Keep in sync
    /// with <see cref="RunAsync"/>: a statement missing here isn't broken, it just pays the driver's
    /// usual two-execution warm-up instead of being registered before the clock starts.
    /// </summary>
    internal static IReadOnlyList<string> RunStatements => [DebitSql, CreditSql, TransferInsertSql];

    internal static async Task InitAsync(CamusConnection conn, int rows, int concurrency, CamusTransactionOptions txOptions)
    {
        AnsiConsole.MarkupLine("[cyan]Creating bank schema...[/]");

        await DDL(conn, "CREATE TABLE IF NOT EXISTS accounts (id INT64 PRIMARY KEY, balance INT64 NOT NULL)");
        await DDL(conn, "CREATE TABLE IF NOT EXISTS transactions (id INT64 PRIMARY KEY, debit_account INT64 NOT NULL, credit_account INT64 NOT NULL, amount INT64 NOT NULL, created_at STRING NOT NULL)");

        AnsiConsole.MarkupLine("[green]Schema ready.[/] Inserting [blue]{0}[/] accounts ([blue]{1}[/] parallel writers)...\n", rows, concurrency);

        Random rng = new(42);

        // Build every statement up front so seeding is a pure fan-out: the RNG stays single-threaded
        // (Random isn't thread-safe) and the batches below are independent of each other.
        List<(string Sql, Param[] Parameters)> statements = new(rows);
        for (int i = 1; i <= rows; i++)
        {
            long balance = rng.NextInt64(10_000L, 1_000_000L); // $100–$10,000 in cents
            statements.Add((AccountInsertSql,
            [
                P("@id", ColumnType.Integer64, (long)i),
                P("@balance", ColumnType.Integer64, balance),
            ]));
        }

        List<List<(string Sql, Param[] Parameters)>> batches = Chunk(statements, BatchSize);

        await AnsiConsole.Progress()
            .AutoRefresh(true)
            .HideCompleted(false)
            .StartAsync(async ctx =>
            {
                ProgressTask task = ctx.AddTask("[green]accounts[/]", maxValue: rows);

                await ForEachAsync(batches, concurrency, async batch =>
                {
                    await RunSeedBatch(conn, txOptions, batch);
                    task.Increment(batch.Count);
                });
            });

        AnsiConsole.MarkupLine("\n[green]Bank workload initialized:[/] {0} accounts in database.", rows);
        AnsiConsole.MarkupLine("Run [blue]camus-cli workload run bank[/] to start generating transfers.");
    }

    /// <summary>
    /// Moves money between two random accounts in each transaction, and writes the transfer to
    /// <c>transactions</c>. After a run with no faults, the rows that the run added to
    /// <c>transactions</c> equal the ops plus the unknown count.
    /// </summary>
    internal static async Task<RunTotals> RunAsync(CamusConnection conn, int concurrency, int durationSeconds, CamusTransactionOptions txOptions)
    {
        long accountCount = 0;
        using (CamusCommand countCmd = conn.CreateSelectCommand("SELECT COUNT(*) as cnt FROM accounts"))
        {
            countCmd.CommandTimeout = 30;
            CamusDataReader reader = await countCmd.ExecuteReaderAsync();
            if (await reader.ReadAsync())
            {
                Dictionary<string, ColumnValue> row = ConnectionHelper.ReadCurrentRow(reader);
                if (row.TryGetValue("cnt", out ColumnValue val))
                    accountCount = val.LongValue;
            }
        }

        if (accountCount == 0)
        {
            AnsiConsole.MarkupLine("[red]No accounts found.[/] Run [blue]camus-cli workload init bank[/] first.");
            return default;
        }

        AnsiConsole.MarkupLine("Starting bank workload: [blue]{0}[/] workers, [blue]{1}s[/] duration, [blue]{2}[/] accounts",
            concurrency, durationSeconds, accountCount);

        long txCounter = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

        return await WorkloadRun.RunAsync(concurrency, durationSeconds, workerIdx =>
        {
            Random rng = new(workerIdx);

            return async ct =>
            {
                int from = (int)(rng.NextInt64(1, accountCount + 1));
                int to;
                do { to = (int)(rng.NextInt64(1, accountCount + 1)); } while (to == from);
                long amount = rng.NextInt64(100L, 10_000L); // $1–$100 in cents

                long txId = Interlocked.Increment(ref txCounter);
                string ts = DateTime.UtcNow.ToString("yyyy-MM-dd HH:mm:ss");

                await RunTransactionAsync(conn, txOptions, async tx =>
                {
                    await ExecWithParams(conn, DebitSql,
                    [
                        P("@amount", ColumnType.Integer64, amount),
                        P("@id", ColumnType.Integer64, (long)from),
                    ], tx, ct);

                    await ExecWithParams(conn, CreditSql,
                    [
                        P("@amount", ColumnType.Integer64, amount),
                        P("@id", ColumnType.Integer64, (long)to),
                    ], tx, ct);

                    await ExecWithParams(conn, TransferInsertSql,
                    [
                        P("@id", ColumnType.Integer64, txId),
                        P("@debit_account", ColumnType.Integer64, (long)from),
                        P("@credit_account", ColumnType.Integer64, (long)to),
                        P("@amount", ColumnType.Integer64, amount),
                        P("@created_at", ColumnType.String, ts),
                    ], tx, ct);
                }, ct);
            };
        });
    }
}
