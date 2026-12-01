/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Client;
using NUnit.Framework;

namespace CamusDb.SqlSh.Tests;

// `workload run bank` gave the duration token to each statement and to the commit. At the deadline, the
// token cancelled the commit that was in flight, and the run counted an error. But the server still
// applied the commit, so the `transactions` table held more rows than the ops of the report. Now the
// deadline stops a worker between two transfers only, and a commit that gets no answer counts as
// "unknown", not as an error. A fake REST node plays the server: it applies each commit that it gets.
public sealed class TestWorkloadRunCounts
{
    private const int Accounts = 10;

    private const int Workers = 4;

    [Test]
    public async Task TestDeadlineAddsNoErrors()
    {
        // Most of the time of a transfer is in the commit, so the deadline comes during a commit.
        BankNode bank = new(commitDelay: TimeSpan.FromMilliseconds(20));
        await using FakeRestNode node = new(respond: bank.Respond);

        RunTotals totals = await RunBankAsync(node);

        Assert.That(totals.Ops, Is.GreaterThan(0));
        Assert.That(totals.Errors, Is.Zero);
        Assert.That(totals.Unknown, Is.Zero);
        Assert.That(bank.Applied, Is.EqualTo(totals.Ops));
    }

    // The node applies the commit, but the answer is lost: a proxy in front of the node answers 504 with
    // no body. The client gives that the code CADB0000, the same code as a cut connection over REST.
    [Test]
    public async Task TestCommitWithNoAnswerCountsAsUnknown()
    {
        BankNode bank = new(loseEachReply: 5);
        await using FakeRestNode node = new(respond: bank.Respond);

        RunTotals totals = await RunBankAsync(node);

        Assert.That(bank.Lost, Is.GreaterThan(0));
        Assert.That(totals.Unknown, Is.EqualTo(bank.Lost));
        Assert.That(totals.Errors, Is.Zero);
        Assert.That(bank.Applied, Is.EqualTo(totals.Ops + totals.Unknown));
    }

    [Test]
    public async Task TestSummaryShowsUnknown()
    {
        BankNode bank = new(loseEachReply: 5);
        await using FakeRestNode node = new(respond: bank.Respond);

        RunTotals totals = default;
        string output = await ConsoleCapture.CaptureAsync(async () => totals = await RunBankAsync(node, capture: false));

        Assert.That(output, Does.Contain($", {totals.Errors} errors, {totals.Unknown} unknown"));
        Assert.That(output, Does.Contain("Unknown: the commit went out, but no answer came back."));
    }

    // A conflict and a refusal are verdicts of the server: nothing applied. A connect failure means the
    // commit never went out.
    [TestCase("CADB0502", "Transaction conflict")]
    [TestCase("CADB0504", "Transaction must retry")]
    [TestCase("CADB0402", "Duplicate primary key")]
    [TestCase("CADB0001", "Endpoint unreachable")]
    [TestCase("", "Table not found")]
    public void TestVerdictIsNotUnknown(string code, string message)
    {
        Assert.That(CommitOutcome.IsUnknown(new CamusException(code, message)), Is.False);
    }

    // No answer, or an answer that says the outcome is not known: the server can have applied the commit.
    [TestCase("CADB0509", "Commit outcome unresolved")]
    [TestCase("CADB0501", "Transaction already completed")]
    [TestCase("CADB0000", "Call failed. An error occurred while sending the request.")]
    [TestCase("", "Status(StatusCode=\"DeadlineExceeded\", Detail=\"\")")]
    [TestCase("", "Status(StatusCode=\"Unavailable\", Detail=\"Error reading next message\")")]
    [TestCase("", "Status(StatusCode=\"Cancelled\", Detail=\"Call canceled by the client.\")")]
    public void TestNoVerdictIsUnknown(string code, string message)
    {
        Assert.That(CommitOutcome.IsUnknown(new CamusException(code, message)), Is.True);
    }

    [Test]
    public void TestClientFailureIsUnknown()
    {
        Assert.That(CommitOutcome.IsUnknown(new OperationCanceledException()), Is.True);
        Assert.That(CommitOutcome.IsUnknown(new TaskCanceledException()), Is.True);
        Assert.That(CommitOutcome.IsUnknown(new IOException("Connection reset by peer")), Is.True);
    }

    private static async Task<RunTotals> RunBankAsync(FakeRestNode node, bool capture = true)
    {
        string connectionString = $"Endpoint={node.Endpoint};Protocol=rest;Database=bank;MaxAutoPrepare=0";
        CamusConnection connection = await ConnectionHelper.OpenAsync(connectionString);

        RunTotals totals = default;
        Func<Task> run = async () => totals = await BankWorkload.RunAsync(connection, Workers, durationSeconds: 1, new CamusTransactionOptions());

        if (capture)
            await ConsoleCapture.CaptureAsync(run);
        else
            await run();

        return totals;
    }

    // The replies of a server that holds the bank tables. A transfer is one transaction, so each commit
    // that the node gets adds one row to `transactions`, also a commit whose answer is lost.
    private sealed class BankNode(TimeSpan commitDelay = default, int loseEachReply = 0)
    {
        private long nextTxnId;

        private long applied;

        private long lost;

        public long Applied => Interlocked.Read(ref applied);

        public long Lost => Interlocked.Read(ref lost);

        public (int Status, string Body)? Respond(FakeRequest request)
        {
            switch (request.Path)
            {
                case "/execute-sql-query":
                    return (200, $$"""{"status":"ok","total":1,"columns":[{"name":"cnt","type":2}],"rows":[[{{Accounts}}]]}""");

                case "/start-transaction":
                    return (200, $$"""{"status":"ok","txnIdPT":{{Interlocked.Increment(ref nextTxnId)}},"txnIdCounter":0}""");

                case "/commit-transaction":
                    long commit = Interlocked.Increment(ref applied);

                    if (commitDelay > TimeSpan.Zero)
                        Thread.Sleep(commitDelay);

                    if (loseEachReply > 0 && commit % loseEachReply == 0)
                    {
                        Interlocked.Increment(ref lost);
                        return (504, "");
                    }

                    return (200, """{"status":"ok"}""");

                case "/rollback-transaction":
                    return (200, """{"status":"ok"}""");

                default:
                    return null;
            }
        }
    }
}
