/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Client;
using CamusDb.SqlSh.Tui;
using NUnit.Framework;

namespace CamusDb.SqlSh.Tests;

// Schema editions and database aliases. BEGIN EDITION is a schema statement inside the open transaction.
// Before, the shell took it as a second BEGIN, printed a message and did not send it, so the next
// statements changed the schema with no edition. A fake REST node sends the replies, so the tests need no
// CamusDB server.
public sealed class TestSchemaEditions
{
    private const string TransactionReply = """{"status":"ok","txnIdPT":1,"txnIdCounter":1,"txnIdNode":0}""";

    // SHOW EDITIONS during a live migration, with the columns that `\de` reads and one that it does not.
    private const string ShowEditions =
        """
        {"status":"ok","total":2,
         "columns":[{"name":"number","type":2},{"name":"name","type":3},{"name":"state","type":3},{"name":"parent","type":3},
                    {"name":"state_changed_at","type":3},{"name":"deadline","type":3},{"name":"previous_refused_at","type":3},
                    {"name":"last_error","type":3},{"name":"requests","type":2},{"name":"last_request_at","type":3},
                    {"name":"unnamed_requests","type":2},{"name":"last_unnamed_request_at","type":3},{"name":"unanswered_nodes","type":2}],
         "rows":[[1,"v2","Active","base","2026-12-16T01:12:54.398Z","2026-12-18T01:12:54.211Z",null,null,3,"2026-12-16T01:13:18.100Z",6,null,0],
                 [0,"base","Current",null,"1970-01-01T00:00:00.000Z",null,null,null,2,null,0,null,0]]}
        """;

    private const string ShowEdition =
        """
        {"status":"ok","total":3,
         "columns":[{"name":"kind","type":3},{"name":"object","type":3},{"name":"name","type":3},{"name":"previous_name","type":3},
                    {"name":"detail","type":3},{"name":"on_rollback","type":3}],
         "rows":[["renamed_table","customer_orders","customer_orders","orders",null,"renamed back to 'orders'"],
                 ["renamed_column","customer_orders","remark","note",null,"renamed back to 'note'"],
                 ["dropped_column","customer_orders","total","total","The completion drops it","restored"]]}
        """;

    [TestCase("BEGIN EDITION 'v2'", true)]
    [TestCase("  begin\n edition 'v2' with (deadline = '2 days')", true)]
    [TestCase("BEGIN", false)]
    [TestCase("BEGIN READ ONLY", false)]
    [TestCase("begin editions", false)]
    [TestCase("SHOW EDITIONS", false)]
    public void TestIsBeginEdition(string sql, bool expected)
    {
        Assert.That(SqlKind.IsBeginEdition(sql), Is.EqualTo(expected));

        if (expected)
        {
            Assert.That(SqlKind.IsBeginTx(sql), Is.False);
            Assert.That(SqlKind.IsDDL(sql), Is.True);
        }
    }

    [TestCase("ALTER DATABASE shop COMPLETE EDITION 'v2'", true)]
    [TestCase("alter database shop complete edition 'v2' force", true)]
    [TestCase("ALTER DATABASE `order details` ROLLBACK EDITION 'v2'", true)]
    [TestCase("ALTER DATABASE shop ALTER EDITION 'v2' SET (DEADLINE = '6 hours')", true)]
    [TestCase("ALTER DATABASE shop DROP ALIAS old", false)]
    [TestCase("ALTER DATABASE shop RENAME TO store WITH (ALIAS = true)", false)]
    [TestCase("ALTER DATABASE shop SET COMMENT 'complete edition'", false)]
    public void TestLifecycleStatements(string sql, bool expected)
    {
        Assert.That(SqlKind.IsEditionLifecycle(sql), Is.EqualTo(expected));

        // Each one names its database, so it needs no current database and runs outside a transaction.
        Assert.That(SqlKind.RunsOnEndpoint(sql, "Endpoint=http://127.0.0.1:1"), Is.True);
    }

    // These read the server, or name their own database. The other statements read the current one.
    [TestCase("SHOW DATABASE ALIASES", true)]
    [TestCase("SHOW STATEMENT STATS", true)]
    [TestCase("show statement stats like 'select%'", true)]
    [TestCase("SHOW TABLES FROM shop", true)]
    [TestCase("show tables in `order details` like 'a%'", true)]
    [TestCase("SHOW DATABASE", false)]
    [TestCase("SHOW TABLES", false)]
    [TestCase("SHOW TABLES LIKE 'from%'", false)]
    [TestCase("SHOW EDITIONS", false)]
    [TestCase("SHOW EDITION 'v2'", false)]
    [TestCase("SHOW INDEX USAGE", false)]
    public void TestServerLevelQueries(string sql, bool expected)
    {
        Assert.That(SqlKind.IsSystemLevelQuery(sql), Is.EqualTo(expected));
    }

    [TestCase("ALTER DATABASE shop COMPLETE EDITION 'v2'", SqlKind.LongStatementTimeoutSeconds)]
    [TestCase("ALTER TABLE orders ADD COLUMN total INT64 USING (price * 100)", SqlKind.LongStatementTimeoutSeconds)]
    [TestCase("alter table orders drop column note down using ('')", SqlKind.LongStatementTimeoutSeconds)]
    [TestCase("ANALYZE orders", SqlKind.LongStatementTimeoutSeconds)]
    [TestCase("ALTER TABLE orders RENAME COLUMN a TO b", SqlKind.StatementTimeoutSeconds)]
    [TestCase("BEGIN EDITION 'v2'", SqlKind.StatementTimeoutSeconds)]
    [TestCase("DELETE FROM a USING b WHERE a.id = b.id", SqlKind.StatementTimeoutSeconds)]
    [TestCase("SELECT 1", SqlKind.StatementTimeoutSeconds)]
    public void TestTimeout(string sql, int expected)
    {
        Assert.That(SqlKind.TimeoutSeconds(sql), Is.EqualTo(expected));
    }

    [Test]
    public void TestReadOnlyRefusesEditionStatements()
    {
        Assert.That(ReadOnlyGuard.Refusal("BEGIN EDITION 'v2'"), Is.Not.Null);
        Assert.That(ReadOnlyGuard.Refusal("ALTER DATABASE shop COMPLETE EDITION 'v2'"), Is.Not.Null);
        Assert.That(ReadOnlyGuard.Refusal("BEGIN READ ONLY"), Is.Null);
        Assert.That(ReadOnlyGuard.Refusal("BEGIN"), Is.Null);
        Assert.That(ReadOnlyGuard.Refusal("SHOW EDITIONS"), Is.Null);
        Assert.That(ReadOnlyGuard.Refusal("SHOW DATABASE ALIASES"), Is.Null);
    }

    // The edition can be inside the quotes of the name or after them.
    [TestCase("use shop@v2", "shop@v2")]
    [TestCase("use `order details@v2`;", "order details@v2")]
    [TestCase("use `order details`@v2", "order details@v2")]
    [TestCase("use \"order details\"@base ;", "order details@base")]
    [TestCase("use `order details`", "order details")]
    public void TestUseSelectsEdition(string sql, string expected)
    {
        Assert.That(SqlKind.IsUseDatabase(sql, out string database), Is.True);
        Assert.That(database, Is.EqualTo(expected));
    }

    [Test]
    public async Task TestShellSendsTheBlockInOneTransaction()
    {
        await using FakeRestNode node = new(respond: Respond);
        ShellSession session = await NewShellSessionAsync(node, "shop");

        await ConsoleCapture.CaptureAsync(() => session.ExecuteSql(
            "BEGIN; BEGIN EDITION 'v2' WITH (DEADLINE = '2 days'); ALTER TABLE orders RENAME TO customer_orders; COMMIT"));

        Assert.That(node.Statements("/execute-sql-ddl"), Is.EqualTo(new[]
        {
            "BEGIN EDITION 'v2' WITH (DEADLINE = '2 days')",
            "ALTER TABLE orders RENAME TO customer_orders",
        }));
        Assert.That(node.Count("/start-transaction"), Is.EqualTo(1));
        Assert.That(node.Count("/commit-transaction"), Is.EqualTo(1));
        Assert.That(session.Transaction, Is.Null);
    }

    // When the server refuses BEGIN EDITION, the statements after it must not run: without the edition,
    // they would change the schema for the old clients too.
    [Test]
    public async Task TestScriptStopsWhenBeginEditionFails()
    {
        await using FakeRestNode node = new(respond: request => request.Path == "/execute-sql-ddl"
            ? (400, """{"status":"failed","code":"CADB0854","message":"Edition 'v2' exists or existed in this database"}""")
            : Respond(request));
        ShellSession session = await NewShellSessionAsync(node, "shop");

        CamusException? ex = Assert.ThrowsAsync<CamusException>(
            () => session.ExecuteSql("BEGIN; BEGIN EDITION 'v2'; ALTER TABLE orders RENAME TO customer_orders; COMMIT"));

        Assert.That(ex!.Code, Is.EqualTo("CADB0854"));
        Assert.That(node.Statements("/execute-sql-ddl"), Is.EqualTo(new[] { "BEGIN EDITION 'v2'" }));
        Assert.That(node.Count("/commit-transaction"), Is.Zero);
    }

    [Test]
    public async Task TestTuiSendsBeginEditionInTheTransaction()
    {
        await using FakeRestNode node = new(respond: Respond);
        string connectionString = ConnectionString(node, "shop");
        TuiSession session = new(await ConnectionHelper.OpenAsync(connectionString), connectionString);
        TuiContext context = new(_ => "");
        StatementRunner runner = new(session, context, new CatalogPane(session, context, completion: null), completion: null);

        foreach (string sql in new[] { "BEGIN", "BEGIN EDITION 'v2'" })
            await runner.RunStatementAsync(new ResultView(context), sql, new RunLog(), CancellationToken.None);

        Assert.That(session.Transaction, Is.Not.Null);
        Assert.That(node.Statements("/execute-sql-ddl"), Is.EqualTo(new[] { "BEGIN EDITION 'v2'" }));
    }

    // The statements that name their own database run with no current database.
    [Test]
    public async Task TestStatementsWithoutCurrentDatabase()
    {
        await using FakeRestNode node = new(respond: Respond);
        ShellSession session = await NewShellSessionAsync(node, database: null);

        await ConsoleCapture.CaptureAsync(() => session.ExecuteSql(
            "SHOW DATABASE ALIASES; SHOW STATEMENT STATS; SHOW TABLES FROM shop; ALTER DATABASE shop COMPLETE EDITION 'v2'; ALTER DATABASE shop DROP ALIAS old"));

        Assert.That(node.Statements("/execute-sql-query"), Is.EqualTo(new[] { "SHOW DATABASE ALIASES", "SHOW STATEMENT STATS", "SHOW TABLES FROM shop" }));
        Assert.That(node.Statements("/execute-sql-ddl"), Is.EqualTo(new[] { "ALTER DATABASE shop COMPLETE EDITION 'v2'", "ALTER DATABASE shop DROP ALIAS old" }));
    }

    // `use` stops for an edition that the server cannot select. A previous edition whose deadline passed
    // (CADB0858) still answers SHOW EDITIONS, so `use` goes on.
    [TestCase("shop@nope", "CADB0853", false)]
    [TestCase("shop@", "CADB0400", false)]
    [TestCase("shop", "CADB0858", true)]
    [TestCase("shop@base", "CADB0858", true)]
    [TestCase("shop", "CADB0400", true)]
    public async Task TestUseChecksTheEdition(string database, string code, bool switches)
    {
        await using FakeRestNode node = new(respond: request => request is { Path: "/execute-sql-query", Sql: "SHOW DATABASE" }
            ? (400, $$"""{"status":"failed","code":"{{code}}","message":"The server refused the edition"}""")
            : null);
        ShellSession session = await NewShellSessionAsync(node, "va");

        if (switches)
            await ConsoleCapture.CaptureAsync(() => session.ExecuteStatement($"use {database}", vertical: false));
        else
            Assert.That(Assert.ThrowsAsync<CamusException>(() => session.ExecuteStatement($"use {database}", vertical: false))!.Code, Is.EqualTo(code));

        Assert.That(SqlKind.GetConnValue(session.ConnectionString, "Database"), Is.EqualTo(switches ? database : "va"));
    }

    [TestCase("\\de", true, false, null)]
    [TestCase("/de+;", true, true, null)]
    [TestCase("\\de v*", true, false, "v*")]
    [TestCase("\\dex", false, false, null)]
    [TestCase("\\d e", false, false, null)]
    public void TestDescribeEditionsCommand(string sql, bool expected, bool expectedVerbose, string? expectedPattern)
    {
        Assert.That(SqlKind.IsDescribeEditionsCommand(sql, out bool verbose, out string? pattern), Is.EqualTo(expected));
        Assert.That(verbose, Is.EqualTo(expectedVerbose));
        Assert.That(pattern, Is.EqualTo(expectedPattern));
    }

    [Test]
    public async Task TestListEditions()
    {
        await using FakeRestNode node = new(respond: Respond);
        ShellSession session = await NewShellSessionAsync(node, "shop");

        string output = await ConsoleCapture.CaptureAsync(() => session.ExecuteStatement("\\de", vertical: false));

        Assert.That(Rows(output), Is.EqualTo(new[]
        {
            "Name|State|Parent|Deadline|Requests|Unnamed requests",
            "v2|Active|base|2026-12-18 01:12:54|3|6",
            "base|Current|||2|0",
        }));
        Assert.That(node.Statements("/execute-sql-query"), Is.EqualTo(new[] { "show editions" }));

        Assert.That(
            await ConsoleCapture.CaptureAsync(() => session.ExecuteStatement("\\de nothing", vertical: false)),
            Does.StartWith("Did not find any editions named \"nothing\"."));
    }

    // `\de+` asks for the changes of the live migration only.
    [Test]
    public async Task TestVerboseListShowsChanges()
    {
        await using FakeRestNode node = new(respond: Respond);
        ShellSession session = await NewShellSessionAsync(node, "shop");

        string output = await ConsoleCapture.CaptureAsync(() => session.ExecuteStatement("\\de+", vertical: false));

        Assert.That(node.Statements("/execute-sql-query"), Is.EqualTo(new[] { "show editions", "show edition 'v2'" }));
        Assert.That(output, Does.Contain("    Last request: 2026-12-16 01:13:18"));
        Assert.That(output, Does.Contain("      renamed table customer_orders (was orders)"));
        Assert.That(output, Does.Contain("      renamed column customer_orders.remark (was note)"));
        Assert.That(output, Does.Contain("      dropped column customer_orders.total: The completion drops it"));
        Assert.That(output, Does.Not.Contain("1970"));
    }

    // A column for a problem shows only when an edition has the problem.
    [Test]
    public async Task TestListShowsProblems()
    {
        string reply = ShowEditions
            .Replace("\"2026-12-18T01:12:54.211Z\",null,null,3", "\"2026-12-18T01:12:54.211Z\",\"2026-12-18T01:12:55.000Z\",\"disk full\",3")
            .Replace("6,null,0]", "6,null,2]");

        await using FakeRestNode node = new(respond: request => request.Path == "/execute-sql-query" ? (200, reply) : null);
        ShellSession session = await NewShellSessionAsync(node, "shop");

        string output = await ConsoleCapture.CaptureAsync(() => session.ExecuteStatement("\\de v2", vertical: false));

        Assert.That(Rows(output), Is.EqualTo(new[]
        {
            "Name|State|Parent|Deadline|Requests|Unnamed requests|Previous edition closed|Error|Unanswered nodes",
            "v2|Active|base|2026-12-18 01:12:54|3|6|2026-12-18 01:12:55|disk full|2",
        }));
    }

    [TestCase("CADB0853", "Edition 'v9' does not exist in database 'shop'; the current edition is 'base'", "use shop, then \\de")]
    [TestCase("CADB0853", "Edition 'base' of database 'shop' is Retired since 2026-12-16T01:15:13.630Z and takes no requests", "use shop, then \\de")]
    [TestCase("CADB0859", "Edition 'v2' of database 'shop' is not completed: … Move them to edition 'v2' (shop@v2), or run …", "Run use shop@v2, wait")]
    [TestCase("CADB0517", "The slow query log requires a superuser or the MONITOR privilege", "GRANT MONITOR ON *.* TO <user>")]
    public void TestHints(string code, string message, string expected)
    {
        string output = ConsoleCapture.Capture(() => ErrorReporter.WriteStatementError(new CamusException(code, message), "SELECT 1"));

        Assert.That(output, Does.Contain(expected));
        Assert.That(output, Does.Not.Contain("ON db.*"));
    }

    // The server gives a time only when the account made too many login attempts.
    [TestCase(11.2, "Wait 12 s and retry.")]
    [TestCase(null, "Wait and retry.")]
    public void TestLoginRateLimitShowsTheTime(double? seconds, string expected)
    {
        CamusException ex = new("CADB0518", "Too many login attempts")
        {
            RetryAfter = seconds is { } s ? TimeSpan.FromSeconds(s) : null,
        };

        Assert.That(ConsoleCapture.Capture(() => ErrorReporter.WriteConnectionError(ex)), Does.Contain(expected));
    }

    // The words of the new statements complete and have the color of a keyword.
    [Test]
    public void TestVocabulary()
    {
        Assert.That(SqlVocabulary.Keywords, Is.SupersetOf(new[]
        {
            "edition", "editions", "deadline", "complete", "type", "down", "alias", "aliases", "monitor", "both", "leading", "trailing",
        }));
        Assert.That(SqlVocabulary.Keywords, Is.Unique);
        Assert.That(SqlVocabulary.SlashCommands, Does.Contain("\\de"));
    }

    private static (int Status, string Body)? Respond(FakeRequest request) => request.Path switch
    {
        "/start-transaction" or "/commit-transaction" or "/rollback-transaction" => (200, TransactionReply),
        "/execute-sql-query" when request.Sql == "show editions" => (200, ShowEditions),
        "/execute-sql-query" when request.Sql == "show edition 'v2'" => (200, ShowEdition),
        _ => null,
    };

    // The cells of each table row, with no border and no padding.
    private static string[] Rows(string output) => output
        .Split('\n')
        .Where(line => line.StartsWith('│'))
        .Select(line => string.Join('|', line.Trim().Trim('│').Split('│').Select(cell => cell.Trim())))
        .ToArray();

    private static string ConnectionString(FakeRestNode node, string? database) =>
        $"Endpoint={node.Endpoint};Protocol=rest;MaxAutoPrepare=0" + (database is null ? "" : $";Database={database}");

    private static async Task<ShellSession> NewShellSessionAsync(FakeRestNode node, string? database)
    {
        string connectionString = ConnectionString(node, database);

        return new ShellSession(await ConnectionHelper.OpenAsync(connectionString), connectionString, editor: null, history: null, new ResultWriter(null));
    }
}
