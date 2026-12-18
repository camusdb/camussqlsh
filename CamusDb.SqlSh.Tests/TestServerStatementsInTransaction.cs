/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Text.Json;
using CamusDB.Client;
using CamusDb.SqlSh.Tui;
using NUnit.Framework;

namespace CamusDb.SqlSh.Tests;

// A statement for the whole server (a database, a user, a grant, a cluster setting) commits at once, so a
// later ROLLBACK cannot undo it. In an open transaction the shell sends it with the transaction, and the
// server refuses it with CADB0538. Sent with no transaction, it ran, and BEGIN; DROP DATABASE x; ROLLBACK
// dropped x. A cancel, a kill and a flush still go with no transaction: the server runs them beside it.
public sealed class TestServerStatementsInTransaction
{
    private const string WithDatabase = "Endpoint=http://localhost:5096;Database=shop";

    private const string StatementNotAllowedInTransaction = "CADB0538";

    private const string TransactionReply = """{"status":"ok","txnIdPT":1,"txnIdCounter":1,"txnIdNode":0}""";

    private const string Refusal =
        """{"status":"failed","code":"CADB0538","message":"DROP DATABASE cannot run inside an explicit transaction"}""";

    [TestCase("DROP DATABASE scratch")]
    [TestCase("drop database if exists scratch;")]
    [TestCase("CREATE DATABASE scratch")]
    [TestCase("RENAME DATABASE scratch TO other")]
    [TestCase("ALTER DATABASE shop COMPLETE EDITION 'v2'")]
    [TestCase("COMMENT ON DATABASE shop IS 'x'")]
    [TestCase("CREATE USER app IDENTIFIED BY 'x'")]
    [TestCase("DROP USER app")]
    [TestCase("GRANT SELECT ON shop.* TO app")]
    [TestCase("REVOKE MONITOR ON *.* FROM app")]
    [TestCase("SET CLUSTER SETTING statement_timeout_ms = 1000")]
    [TestCase("RESET CLUSTER SETTING statement_timeout_ms")]
    public void TestInATransactionItGoesWithTheTransaction(string sql)
    {
        Assert.That(SqlKind.RunsOnEndpoint(sql, WithDatabase, inTransaction: true), Is.False);
        Assert.That(SqlKind.IsDDL(sql), Is.True, "it goes with the DDL of the database, in the open transaction");

        // Outside a transaction it still goes on a connection with no database.
        Assert.That(SqlKind.RunsOnEndpoint(sql, WithDatabase), Is.True);
    }

    [TestCase("CANCEL QUERY 'n1-42'")]
    [TestCase("KILL TRANSACTION 'n1-42'")]
    [TestCase("FLUSH PRIVILEGES")]
    [TestCase("flush  sessions;")]
    public void TestACancelAKillOrAFlushRunsBesideTheTransaction(string sql)
    {
        Assert.That(SqlKind.RunsBesideTransaction(sql), Is.True);
        Assert.That(SqlKind.RunsOnEndpoint(sql, WithDatabase, inTransaction: true), Is.True);
    }

    // -e runs its text through ExecuteSql. The server refuses DROP DATABASE, and ROLLBACK does not run.
    [Test]
    public async Task TestShellSendsDropDatabaseWithTheTransaction()
    {
        await using FakeRestNode node = new(respond: request => request.Path == "/execute-sql-ddl" ? (400, Refusal) : Respond(request));
        ShellSession session = await NewShellSessionAsync(node);

        CamusException? ex = Assert.ThrowsAsync<CamusException>(() => session.ExecuteSql("BEGIN; DROP DATABASE scratch; ROLLBACK"));

        Assert.That(ex!.Code, Is.EqualTo(StatementNotAllowedInTransaction));
        Assert.That(node.Statements("/execute-sql-ddl"), Is.EqualTo(new[] { "DROP DATABASE scratch" }));
        Assert.That(TransactionIds("/execute-sql-ddl", node), Is.EqualTo(new long[] { 1 }), "the statement carries the transaction");
    }

    [Test]
    public async Task TestShellSendsFlushWithNoTransaction()
    {
        await using FakeRestNode node = new(respond: Respond);
        ShellSession session = await NewShellSessionAsync(node);

        await ConsoleCapture.CaptureAsync(() => session.ExecuteSql("BEGIN; FLUSH PRIVILEGES; ROLLBACK"));

        Assert.That(node.Statements("/execute-sql-ddl"), Is.EqualTo(new[] { "FLUSH PRIVILEGES" }));
        Assert.That(TransactionIds("/execute-sql-ddl", node), Is.EqualTo(new long[] { 0 }));
        Assert.That(node.Count("/rollback-transaction"), Is.EqualTo(1));
    }

    [Test]
    public async Task TestTuiSendsDropDatabaseWithTheTransaction()
    {
        await using FakeRestNode node = new(respond: request => request.Path == "/execute-sql-ddl" ? (400, Refusal) : Respond(request));
        string connectionString = ConnectionString(node);
        TuiSession session = new(await ConnectionHelper.OpenAsync(connectionString), connectionString);
        TuiContext context = new(_ => "");
        StatementRunner runner = new(session, context, new CatalogPane(session, context, completion: null), completion: null);

        await runner.RunStatementAsync(new ResultView(context), "BEGIN", new RunLog(), CancellationToken.None);

        CamusException? ex = Assert.ThrowsAsync<CamusException>(
            () => runner.RunStatementAsync(new ResultView(context), "DROP DATABASE scratch", new RunLog(), CancellationToken.None));

        Assert.That(ex!.Code, Is.EqualTo(StatementNotAllowedInTransaction));
        Assert.That(TransactionIds("/execute-sql-ddl", node), Is.EqualTo(new long[] { 1 }));
    }

    private static (int Status, string Body)? Respond(FakeRequest request) => request.Path switch
    {
        "/start-transaction" or "/commit-transaction" or "/rollback-transaction" => (200, TransactionReply),
        _ => null,
    };

    // The txnIdPT of each request to `path`: 0 for a request with no transaction.
    private static long[] TransactionIds(string path, FakeRestNode node) => node.RawRequests(path)
        .Select(request =>
        {
            using JsonDocument body = JsonDocument.Parse(request.Body);
            return body.RootElement.TryGetProperty("txnIdPT", out JsonElement id) && id.ValueKind == JsonValueKind.Number ? id.GetInt64() : 0;
        })
        .ToArray();

    private static string ConnectionString(FakeRestNode node) =>
        $"Endpoint={node.Endpoint};Protocol=rest;MaxAutoPrepare=0;Database=shop";

    private static async Task<ShellSession> NewShellSessionAsync(FakeRestNode node)
    {
        string connectionString = ConnectionString(node);

        return new ShellSession(await ConnectionHelper.OpenAsync(connectionString), connectionString, editor: null, history: null, new ResultWriter(null));
    }
}
