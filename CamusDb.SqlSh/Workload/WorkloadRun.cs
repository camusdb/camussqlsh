
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Spectre.Console;
using System.Diagnostics;

/// <summary>
/// The counts of a <c>run</c> phase. <see cref="Unknown"/> counts the operations whose commit went out
/// and got no verdict: the server can have applied each of them.
/// </summary>
internal readonly record struct RunTotals(long Ops, long Errors, long Unknown, double Seconds);

/// <summary>
/// The <c>run</c> phase that all the workloads share: the workers, the deadline, Ctrl+C, the counts,
/// the line for each second, and the summary.
///
/// <para>The deadline stops a worker only between two operations. The calls of an operation do not get
/// the deadline token. A cancel does not stop a commit that went out, so the server can apply it. If the
/// deadline cancels the commit, the report counts an error, and the table holds the row of that
/// operation too. A call that hangs ends at the <c>Timeout</c> of the connection.</para>
///
/// <para>The first Ctrl+C stops the workers as the deadline does. A second Ctrl+C cancels the calls in
/// flight. An operation that it cancels before the commit counts nowhere, because nothing applied.</para>
/// </summary>
internal static class WorkloadRun
{
    /// <summary>
    /// Runs <paramref name="concurrency"/> workers for <paramref name="durationSeconds"/>, and prints the
    /// counts. <paramref name="createWorker"/> gets the index of a worker and gives its operation. The
    /// operation gets the token of the second Ctrl+C.
    /// </summary>
    internal static async Task<RunTotals> RunAsync(
        int concurrency,
        int durationSeconds,
        Func<int, Func<CancellationToken, Task>> createWorker,
        string rateUnit = "ops/sec")
    {
        AnsiConsole.MarkupLine("Press [grey]Ctrl+C[/] to stop early.\n");

        using CancellationTokenSource stop = new(TimeSpan.FromSeconds(durationSeconds));
        using CancellationTokenSource abort = new();

        void OnCancelKeyPress(object? sender, ConsoleCancelEventArgs e)
        {
            e.Cancel = true;

            if (stop.IsCancellationRequested)
            {
                abort.Cancel();
                return;
            }

            stop.Cancel();
            AnsiConsole.MarkupLine("[grey]Stopping after the operations in flight. Press Ctrl+C again to cancel them.[/]");
        }

        Counts counts = new();
        Stopwatch sw = Stopwatch.StartNew();

        Console.CancelKeyPress += OnCancelKeyPress;

        try
        {
            Task statsPrinter = PrintEachSecondAsync(counts, sw, stop.Token);

            Task[] workers = Enumerable.Range(0, concurrency)
                .Select(workerIdx => Task.Run(() => WorkAsync(createWorker(workerIdx), counts, stop.Token, abort.Token)))
                .ToArray();

            await Task.WhenAll(workers);
            await statsPrinter;
        }
        finally
        {
            Console.CancelKeyPress -= OnCancelKeyPress;
        }

        RunTotals totals = new(counts.Ops, counts.Errors, counts.Unknown, sw.Elapsed.TotalSeconds);

        AnsiConsole.MarkupLine("\n[green]Done:[/] {0} ops in {1:F1}s ({2:F1} {3}), {4} errors, {5} unknown",
            totals.Ops, totals.Seconds, totals.Seconds > 0 ? totals.Ops / totals.Seconds : 0, rateUnit, totals.Errors, totals.Unknown);

        if (totals.Unknown > 0)
        {
            AnsiConsole.MarkupLine(
                "[grey]Unknown: the commit went out, but no answer came back. The server can have applied it, " +
                "so the tables can hold up to {0} more operations than the ops count.[/]", totals.Unknown);
        }

        return totals;
    }

    private static async Task WorkAsync(Func<CancellationToken, Task> operation, Counts counts, CancellationToken stop, CancellationToken abort)
    {
        while (!stop.IsCancellationRequested)
        {
            try
            {
                await operation(abort);
                Interlocked.Increment(ref counts.Ops);
            }
            catch (CommitOutcomeUnknownException)
            {
                Interlocked.Increment(ref counts.Unknown);
            }
            catch (OperationCanceledException) when (abort.IsCancellationRequested)
            {
                // The second Ctrl+C cancelled the operation before its commit: nothing applied.
            }
            catch (Exception)
            {
                Interlocked.Increment(ref counts.Errors);
            }
        }
    }

    private static async Task PrintEachSecondAsync(Counts counts, Stopwatch sw, CancellationToken stop)
    {
        long lastOps = 0;

        while (!stop.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(1000, stop);
            }
            catch (OperationCanceledException)
            {
                return;
            }

            long ops = Interlocked.Read(ref counts.Ops);
            AnsiConsole.MarkupLine("  {0,6:F1}s  ops: [green]{1,8}[/]  ops/sec: [green]{2,6}[/]  errors: [red]{3}[/]  unknown: [yellow]{4}[/]",
                sw.Elapsed.TotalSeconds, ops, ops - lastOps, Interlocked.Read(ref counts.Errors), Interlocked.Read(ref counts.Unknown));
            lastOps = ops;
        }
    }

    private sealed class Counts
    {
        public long Ops;

        public long Errors;

        public long Unknown;
    }
}
