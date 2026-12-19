/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Client;
using NUnit.Framework;

namespace CamusDb.SqlSh.Tests;

// Inline procedures: CREATE PROCEDURE … LANGUAGE csharp, `\dp`, the completion of procedure names, and the
// errors of a body. A fake REST node sends the replies, so the tests need no CamusDB server.
public sealed class TestInlineProcedures
{
    // SHOW PROCEDURES of a database with two inline procedures, one extension procedure, and the code of a
    // dropped procedure that is still in memory.
    private const string ShowProcedures =
        """
        {"status":"ok","total":4,
         "columns":[{"name":"name","type":3},{"name":"arguments","type":3},{"name":"form","type":3},{"name":"extension","type":3},
                    {"name":"owner","type":3},{"name":"generation","type":2},{"name":"state","type":3}],
         "rows":[["order","","csharp",null,"ada",0,"compiled"],
                 ["audit_all",null,"extension","audit",null,null,null],
                 ["transfer","source STRING, amount INT64","csharp",null,"ada",2,"not compiled"],
                 ["old_one",null,null,null,null,null,"unloading"]]}
        """;

    [TestCase("CREATE PROCEDURE p() LANGUAGE csharp AS $$ return; $$", true, true)]
    [TestCase("create  or replace\nprocedure p() language csharp as $$ return; $$", true, true)]
    [TestCase("DROP PROCEDURE IF EXISTS p", true, true)]
    [TestCase("ALTER PROCEDURE p OWNER TO ada", true, false)]
    [TestCase("CALL p()", false, false)]
    [TestCase("SHOW PROCEDURES", false, false)]
    [TestCase("SHOW CREATE PROCEDURE p", false, false)]
    public void TestStatementKind(string sql, bool ddl, bool changesNames)
    {
        Assert.That(SqlKind.IsDDL(sql), Is.EqualTo(ddl));
        Assert.That(SqlKind.ChangesProcedureSet(sql), Is.EqualTo(changesNames));
    }

    [TestCase("\\dp", true, false, null)]
    [TestCase("/dp+;", true, true, null)]
    [TestCase("\\dp trans*", true, false, "trans*")]
    [TestCase("\\dp+ `order` ;", true, true, "`order`")]
    [TestCase("\\dpx", false, false, null)]
    [TestCase("\\df", false, false, null)]
    public void TestDescribeCommand(string sql, bool expected, bool expectedVerbose, string? expectedPattern)
    {
        Assert.That(SqlKind.IsDescribeProceduresCommand(sql, out bool verbose, out string? pattern), Is.EqualTo(expected));
        Assert.That(verbose, Is.EqualTo(expectedVerbose));
        Assert.That(pattern, Is.EqualTo(expectedPattern));
    }

    // The DDL goes to the DDL endpoint, and CALL goes to the non-query endpoint.
    [Test]
    public async Task TestEndpoints()
    {
        await using FakeRestNode node = new();

        await RunAsync(node, "CREATE PROCEDURE p() LANGUAGE csharp AS $$ return; $$; CALL p(); DROP PROCEDURE p");

        Assert.That(node.Statements("/execute-sql-ddl"), Is.EqualTo(new[] { "CREATE PROCEDURE p() LANGUAGE csharp AS $$ return; $$", "DROP PROCEDURE p" }));
        Assert.That(node.Statements("/execute-sql-non-query"), Is.EqualTo(new[] { "CALL p()" }));
    }

    [Test]
    public async Task TestListShowsInlineAndExtensionProcedures()
    {
        await using FakeRestNode node = NewNode();

        string output = await RunAsync(node, "\\dp");

        Assert.That(Rows(output), Is.EqualTo(new[]
        {
            "Name|Arguments|Form|Extension|Owner",
            "order||csharp||ada",
            "audit_all||extension|audit|",
            "transfer|source STRING, amount INT64|csharp||ada",
        }));
        Assert.That(output, Does.StartWith("List of procedures"));
        Assert.That(output, Does.Contain("3 rows in set"));
    }

    // With no extension procedure in the list, the Extension column is not there.
    [Test]
    public async Task TestListWithPattern()
    {
        await using FakeRestNode node = NewNode();

        Assert.That(Rows(await RunAsync(node, "\\dp trans*")), Is.EqualTo(new[]
        {
            "Name|Arguments|Form|Owner",
            "transfer|source STRING, amount INT64|csharp|ada",
        }));
        Assert.That(await RunAsync(node, "\\dp nothing"), Does.StartWith("Did not find any procedures named \"nothing\"."));
    }

    // `\dp+` asks for the source of the inline procedures only. A name that is a keyword needs its quotes.
    [Test]
    public async Task TestVerboseListShowsSource()
    {
        await using FakeRestNode node = NewNode();

        string output = await RunAsync(node, "\\dp+");

        Assert.That(Rows(output), Is.EqualTo(new[]
        {
            "Name|Arguments|Form|Extension|Owner|Generation|State",
            "order||csharp||ada|0|compiled",
            "audit_all||extension|audit|||",
            "transfer|source STRING, amount INT64|csharp||ada|2|not compiled",
            "old_one||||||unloading",
        }));
        Assert.That(node.Statements("/execute-sql-query").Skip(1), Is.EqualTo(new[] { "show create procedure `order`", "show create procedure `transfer`" }));
        Assert.That(output, Does.Contain("Source of \"order\":"));
        Assert.That(output, Does.Contain("    CREATE PROCEDURE x()"));
    }

    // `call` takes the inline procedures and, for a superuser, the procedures of the loaded extensions. The
    // other statements name an inline procedure.
    [Test]
    public async Task TestCompletion()
    {
        await using FakeRestNode node = NewNode();

        CamusConnection connection = await OpenAsync(node);
        SqlCompletion completion = new(["select"]);

        Assert.That(completion.GetCompletions("call ", "", ""), Is.EqualTo(new[] { "select" }));

        await completion.RefreshTablesAsync(connection);

        string[] inline = ["order", "transfer"];

        foreach (string prefix in new[]
                 {
                     "call ", "drop procedure ", "drop procedure if exists ", "alter procedure ", "show create procedure ",
                     "create or replace procedure ", "\\dp ", "\\dp+ ", "/dp ",
                 })
            Assert.That(completion.GetCompletions(prefix, "", ""), Is.EqualTo(inline), prefix);

        Assert.That(completion.GetCompletions("create procedure ", "", ""), Is.EqualTo(new[] { "select" }));
        Assert.That(completion.GetCompletions("drop function ", "", ""), Is.EqualTo(new[] { "select" }));
        Assert.That(completion.GetCompletions("\\df ", "", ""), Is.EqualTo(new[] { "select" }));

        await completion.RefreshExtensionsAsync(connection);

        Assert.That(completion.GetCompletions("call ", "", ""), Is.EqualTo(new[] { "audit_all", "order", "transfer" }));
        Assert.That(completion.GetCompletions("drop procedure ", "", ""), Is.EqualTo(inline));
    }

    // A server that predates SHOW PROCEDURES refuses it. The completion keeps the extension procedures.
    [Test]
    public async Task TestCompletionWithOlderServer()
    {
        await using FakeRestNode node = new(respond: request => request.Sql switch
        {
            "show procedures" => (400, """{"status":"failed","code":"CADB0400","message":"Expected: SHOW VARIABLES"}"""),
            "show extensions" => (200, ShowExtensions),
            _ => null,
        });

        CamusConnection connection = await OpenAsync(node);
        SqlCompletion completion = new(["select"]);

        await completion.RefreshTablesAsync(connection);
        await completion.RefreshExtensionsAsync(connection);

        Assert.That(completion.GetCompletions("call ", "", ""), Is.EqualTo(new[] { "audit_all" }));
        Assert.That(completion.GetCompletions("drop procedure ", "", ""), Is.EqualTo(new[] { "select" }));
    }

    // The server counts the lines from the text after $$. The caret goes under the text of the statement.
    [TestCase("create procedure badp(x int64) language csharp as $$\n  var y = z + x;\n$$", "does not compile", "CADB0838")]
    [TestCase("select 1; create or replace procedure `badp`() language csharp as $$\n  var y = z + x;\n$$", "is refused", "CADB0839")]
    public void TestBodyErrorHasCaret(string sql, string verdict, string code)
    {
        string[] lines = ErrorLines(sql, code, $"Procedure 'badp' {verdict}: (2,11): the problem");

        int source = Array.IndexOf(lines, "    var y = z + x;");

        Assert.That(source, Is.GreaterThan(0));
        Assert.That(lines[source + 1], Is.EqualTo("            ^ the problem"));
    }

    private const string GrantHint = "Grant it with GRANT … ON db.* TO <user>, as a superuser.";

    // A GRANT gives a privilege. The rights of an owner and of a superuser have no GRANT.
    [TestCase("Missing Select privilege on table 'shop.orders'", GrantHint)]
    [TestCase("Missing Select privilege on table 'shop.superuser'", GrantHint)]
    [TestCase("Only a superuser or the owner may call procedure 'shop.p1'", "A GRANT cannot give this right. Run the statement as the owner or a superuser.")]
    [TestCase("Only a superuser or the owner may drop function 'shop.privilege'", "A GRANT cannot give this right. Run the statement as the owner or a superuser.")]
    [TestCase("CALL of procedure 'p2' requires a superuser, because an extension defines it", "A GRANT cannot give this right. Run the statement as a superuser.")]
    [TestCase("Loaded extensions require a superuser", "A GRANT cannot give this right. Run the statement as a superuser.")]
    [TestCase("Only a superuser or the owner may grant or revoke EXECUTE on function 'shop.f'", "A GRANT cannot give this right. Run the statement as the owner or a superuser.")]
    [TestCase("Missing EXECUTE privilege on procedure 'shop.p1' for user 'app'", "Grant it with GRANT EXECUTE ON PROCEDURE shop.p1 TO app, as its owner or a superuser.")]
    [TestCase("Missing EXECUTE privilege on extension 'shop.geo' for user 'app': it defines function 'distance'", "Grant it with GRANT EXECUTE ON EXTENSION shop.geo TO app, as a superuser.")]
    public void TestPrivilegeHint(string message, string hint)
    {
        string[] lines = ErrorLines("call p1()", "CADB0517", message);

        Assert.That(lines[0], Is.EqualTo($"CamusException (CADB0517): {message}"));
        Assert.That(lines[1], Does.EndWith(hint));
        Assert.That(lines.Count(line => line.Contains("GRANT")), Is.EqualTo(1));
    }

    // The SQL of an inline trigger or procedure runs with the rights of its owner, so the GRANT names the owner.
    [TestCase(
        "Trigger 'audit' on table 'posts' runs its SQL as its owner 'author', and that SQL was refused: Missing Insert privilege on table 'shop.audit_log'. Grant the missing privilege, or create the trigger again as a user who has it",
        "The SQL runs with the rights of the owner 'author', not with yours. Grant it with GRANT INSERT ON shop.audit_log TO author, as a superuser.")]
    [TestCase(
        "Procedure 'transfer' runs its SQL as its owner 'teller', and that SQL was refused: Missing EXECUTE privilege on function 'shop.fee' for user 'teller'. Grant the missing privilege, or a superuser gives the procedure an owner who has it, with ALTER PROCEDURE transfer OWNER TO",
        "The SQL runs with the rights of the owner 'teller', not with yours. Grant it with GRANT EXECUTE ON FUNCTION shop.fee TO teller, as its owner or a superuser.")]
    [TestCase(
        "Trigger 'audit' on table 'posts' runs its SQL as its owner 'author', who has no privilege on database 'shop_dev'. Grant the missing privilege, or create the trigger again as a user who has it",
        "The SQL runs with the rights of the owner 'author', not with yours. Grant it with GRANT … ON shop_dev.* TO author, as a superuser.")]
    [TestCase(
        "Procedure 'transfer' runs its SQL as its owner 'teller', and that SQL was refused: Missing Select or Create privilege on database 'shop' to list its functions. Grant the missing privilege, or a superuser gives the procedure an owner who has it, with ALTER PROCEDURE transfer OWNER TO",
        "The SQL runs with the rights of the owner 'teller', not with yours. Grant it with GRANT … TO teller, as a superuser.")]
    public void TestOwnerPrivilegeHint(string message, string hint)
    {
        string[] lines = ErrorLines("insert into posts (id) values (1)", "CADB0517", message);

        Assert.That(lines[1], Does.EndWith(hint));
        Assert.That(lines.Count(line => line.Contains("GRANT")), Is.EqualTo(1));
    }

    private const string ShowExtensions =
        """{"status":"ok","total":1,"columns":[{"name":"functions","type":3},{"name":"procedures","type":3},{"name":"triggers","type":3}],"rows":[["","audit_all",""]]}""";

    private const string Empty = """{"status":"ok","total":0,"columns":[{"name":"name","type":3}],"rows":[]}""";

    private static FakeRestNode NewNode() => new(respond: request => request.Sql switch
    {
        "show procedures" => (200, ShowProcedures),
        "show extensions" => (200, ShowExtensions),
        { } sql when sql.StartsWith("show create procedure", StringComparison.Ordinal) =>
            (200, """{"status":"ok","total":1,"columns":[{"name":"procedure","type":3},{"name":"create procedure","type":3}],"rows":[["x","CREATE PROCEDURE x()"]]}"""),
        { } sql when sql.StartsWith("show", StringComparison.Ordinal) => (200, Empty),
        _ => null,
    });

    private static string ConnectionString(FakeRestNode node) => $"Endpoint={node.Endpoint};Protocol=rest;Database=shop;MaxAutoPrepare=0";

    private static Task<CamusConnection> OpenAsync(FakeRestNode node) => ConnectionHelper.OpenAsync(ConnectionString(node));

    // Runs `sql` the way -e runs it, against `node`, and returns what the shell wrote.
    private static async Task<string> RunAsync(FakeRestNode node, string sql)
    {
        ShellSession session = new(await OpenAsync(node), ConnectionString(node), editor: null, history: null, new ResultWriter(null));

        return await ConsoleCapture.CaptureAsync(() => session.ExecuteSql(sql));
    }

    private static string[] ErrorLines(string sql, string code, string message)
    {
        string output = ConsoleCapture.Capture(() => ErrorReporter.WriteStatementError(new CamusException(code, message), sql));

        return output.Replace("\r\n", "\n").Split('\n').Select(line => line.TrimEnd()).ToArray();
    }

    // The rows of a table, the header too, with the cells joined by '|'.
    private static string[] Rows(string output)
    {
        return output.Split('\n')
            .Where(line => line.StartsWith('│'))
            .Select(line => string.Join('|', line.TrimEnd().Trim('│').Split('│').Select(cell => cell.Trim())))
            .ToArray();
    }
}
