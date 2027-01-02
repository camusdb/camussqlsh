/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Client;
using NUnit.Framework;
using System.Text;

namespace CamusDb.SqlSh.Tests;

// `\l` and `\list`, which list the databases. Before, `\l` took no pattern, `\l+` gave the same as `\l`, and
// `\list` went to the server as SQL. A fake REST node sends the replies, so the tests need no CamusDB server.
public sealed class TestListDatabases
{
    // The server gives the databases in no order.
    private const string ShowDatabases =
        """{"status":"ok","total":3,"columns":[{"name":"Database","type":3}],"rows":[["store"],["Feature_x"],["feature_y"]]}""";

    private const string ShowAliases =
        """
        {"status":"ok","total":3,
         "columns":[{"name":"alias","type":3},{"name":"database","type":3},{"name":"created_at","type":3},{"name":"deadline","type":3}],
         "rows":[["old_shop","store","2026-12-16T01:12:54.398Z","never"],["shop","store","2026-12-17T01:12:54.398Z","never"],
                 ["lost","not_listed","2026-12-17T01:12:54.398Z","never"]]}
        """;

    private const string AncestorColumns =
        """[{"name":"database","type":3},{"name":"id","type":3},{"name":"depth","type":2},{"name":"fork_timestamp","type":3}]""";

    [TestCase("\\l", true, false, null)]
    [TestCase("/l;", true, false, null)]
    [TestCase("\\l+", true, true, null)]
    [TestCase("\\l shop*", true, false, "shop*")]
    [TestCase("\\l+  \"shop\" ;", true, true, "\"shop\"")]
    [TestCase("\\list", true, false, null)]
    [TestCase("/list+", true, true, null)]
    [TestCase("\\list+ s?op", true, true, "s?op")]
    [TestCase("\\li", false, false, null)]
    [TestCase("\\lx", false, false, null)]
    [TestCase("\\lists", false, false, null)]
    [TestCase("\\l+x", false, false, null)]
    [TestCase("list", false, false, null)]
    public void TestCommand(string sql, bool expected, bool expectedVerbose, string? expectedPattern)
    {
        Assert.That(SqlKind.IsListDatabasesCommand(sql, out bool verbose, out string? pattern), Is.EqualTo(expected));
        Assert.That(verbose, Is.EqualTo(expectedVerbose));
        Assert.That(pattern, Is.EqualTo(expectedPattern));
    }

    // The list needs no current database and sends one statement.
    [TestCase("\\l", "Feature_x,feature_y,store")]
    [TestCase("\\list", "Feature_x,feature_y,store")]
    [TestCase("\\l FEATURE_*", "Feature_x,feature_y")]
    [TestCase("\\list `store`", "store")]
    public async Task TestList(string command, string expected)
    {
        await using FakeRestNode node = new(respond: Respond);

        (_, string console) = await RunAsync(node, command, database: null);

        Assert.That(console, Does.StartWith("List of databases"));
        Assert.That(Rows(console), Is.EqualTo(expected.Split(',').Prepend("Name")));
        Assert.That(node.Statements("/execute-sql-query"), Is.EqualTo(new[] { "show databases" }));
    }

    [Test]
    public async Task TestVerboseList()
    {
        await using FakeRestNode node = new(respond: Respond);

        (_, string console) = await RunAsync(node, "\\l+", database: "other");

        Assert.That(Rows(console), Is.EqualTo(new[]
        {
            "Name|Parent|Aliases|Description",
            "Feature_x|store||",
            "feature_y|Feature_x||For [QA]",
            "store||old_shop, shop|Main store",
        }));
        Assert.That(console, Does.Contain("3 rows in set"));

        // The comment of a database comes from a request that names the database.
        Assert.That(
            node.Requests("/execute-sql-query").Where(r => r.Sql == "show database").Select(r => r.Database),
            Is.EqualTo(new[] { "Feature_x", "feature_y", "store" }));
    }

    // The pattern comes first, so the shell does not ask the other databases.
    [Test]
    public async Task TestVerboseListAsksOnlyTheMatches()
    {
        await using FakeRestNode node = new(respond: Respond);

        await RunAsync(node, "\\list+ store", database: null);

        Assert.That(node.Statements("/execute-sql-query"), Is.EqualTo(new[]
        {
            "show databases", "show database aliases", "show ancestors from `store`", "show database",
        }));
    }

    [TestCase("\\l nope", "Did not find any databases named \"nope\".")]
    [TestCase("\\l+ [x]", "Did not find any databases named \"[x]\".")]
    public async Task TestNoMatch(string command, string expected)
    {
        await using FakeRestNode node = new(respond: Respond);

        (_, string console) = await RunAsync(node, command, database: null);

        Assert.That(console.Trim(), Is.EqualTo(expected));
        Assert.That(node.Statements("/execute-sql-query"), Is.EqualTo(new[] { "show databases" }));
    }

    // A grant on one table shows the database in the list, but SHOW DATABASE needs SELECT on all of it. The
    // list goes on, and the error shows below it.
    [Test]
    public async Task TestRefusedDetailsKeepTheDatabase()
    {
        await using FakeRestNode node = new(respond: request => request is { Sql: "show database", Database: "Feature_x" }
            ? (403, """{"status":"failed","code":"CADB0517","message":"Missing Select privilege on database 'Feature_x'"}""")
            : Respond(request));

        (_, string console) = await RunAsync(node, "\\l+", database: null);

        Assert.That(Rows(console), Does.Contain("Feature_x|store||").And.Contain("store||old_shop, shop|Main store"));
        Assert.That(console, Does.Contain("Feature_x: CADB0517: Missing Select privilege on database 'Feature_x'"));
    }

    // The server leaves out an ancestor that the user cannot see. A grandparent is not the parent.
    [Test]
    public async Task TestHiddenParentIsNotReplacedByGrandparent()
    {
        await using FakeRestNode node = new(respond: request => request.Sql == "show ancestors from `feature_y`"
            ? Ancestors("""["store","1",2,"HLC(1:1:0)"]""")
            : Respond(request));

        (_, string console) = await RunAsync(node, "\\l+ feature_y", database: null);

        Assert.That(Rows(console), Does.Contain("feature_y|||For [QA]"));
    }

    // A server that is older than the aliases refuses SHOW DATABASE ALIASES.
    [Test]
    public async Task TestServerWithoutAliases()
    {
        await using FakeRestNode node = new(respond: request => request.Sql == "show database aliases"
            ? (400, """{"status":"failed","code":"CADB0400","message":"Syntax error"}""")
            : Respond(request));

        (_, string console) = await RunAsync(node, "\\l+ store", database: null);

        Assert.That(Rows(console), Does.Contain("store|||Main store"));
        Assert.That(console, Does.Not.Contain("CADB0400"));
    }

    // `\l` gives the document that SHOW DATABASES gives, and `\l+` adds fields to it.
    [Test]
    public async Task TestJson()
    {
        await using FakeRestNode node = new(respond: Respond);

        (string list, _) = await RunAsync(node, "\\l store", database: null, OutputFormat.Json);
        (string verbose, _) = await RunAsync(node, "\\l+ store", database: null, OutputFormat.Json);
        (string none, _) = await RunAsync(node, "\\l nope", database: null, OutputFormat.Json);

        Assert.That(Compact(list), Is.EqualTo("""[{"Database":"store"}]"""));
        Assert.That(Compact(verbose), Is.EqualTo("""[{"Database":"store","Parent":null,"Aliases":["old_shop","shop"],"Description":"Mainstore"}]"""));
        Assert.That(Compact(none), Is.EqualTo("[]"));
    }

    [Test]
    public async Task TestVerticalOutput()
    {
        await using FakeRestNode node = new(respond: Respond);

        (_, string console) = await RunAsync(node, "\\l+ store\\G", database: null);

        Assert.That(console, Does.Contain("1. row"));
        Assert.That(console, Does.Contain("    Aliases: [old_shop, shop]"));
        Assert.That(console, Does.Not.Contain("List of databases"));
    }

    // The prompt colors the command as the other shell commands. The same letters in SQL stay plain.
    [Test]
    public void TestColors()
    {
        foreach (string command in new[] { "\\l", "/l", "\\list", "/list" })
            Assert.That(StyleOf(command, command), Is.Not.Null.And.EqualTo(StyleOf("\\dt", "\\dt")), command);

        Assert.That(StyleOf("SELECT a / list FROM t", "list"), Is.Null);
    }

    private static object? StyleOf(string line, string text)
    {
        SqlLexState state = default;
        int at = line.IndexOf(text, StringComparison.Ordinal);

        return SqlColors.Lines.HighlightLine(line, ref state).SelectMany(p => p.Text.Select(_ => p.Style)).ElementAt(at + text.Length - 1);
    }

    private static (int Status, string Body)? Respond(FakeRequest request) => request.Sql switch
    {
        "show databases" => (200, ShowDatabases),
        "show database aliases" => (200, ShowAliases),
        "show ancestors from `Feature_x`" => Ancestors("""["store","1",1,"HLC(1:1:0)"]"""),
        "show ancestors from `feature_y`" => Ancestors("""["Feature_x","2",1,"HLC(1:2:0)"],["store","1",2,"HLC(1:1:0)"]"""),
        "show ancestors from `store`" => Ancestors(""),
        // The server gives an empty comment for a database that has none.
        "show database" => (200, $$"""
            {"status":"ok","total":1,"columns":[{"name":"database","type":3},{"name":"comment","type":3}],
             "rows":[["{{request.Database}}","{{request.Database switch { "store" => "Main store", "feature_y" => "For [QA]", _ => "" }}}"]]}
            """),
        _ => null,
    };

    private static (int Status, string Body) Ancestors(string rows) =>
        (200, $$"""{"status":"ok","columns":{{AncestorColumns}},"rows":[{{rows}}]}""");

    // The cells of each table row, with no border and no padding.
    private static string[] Rows(string output) => output
        .Split('\n')
        .Where(line => line.StartsWith('│'))
        .Select(line => string.Join('|', line.Trim().Trim('│').Split('│').Select(cell => cell.Trim())))
        .ToArray();

    private static string Compact(string json) => string.Concat(json.Where(c => !char.IsWhiteSpace(c)));

    private static async Task<(string Output, string Console)> RunAsync(
        FakeRestNode node, string sql, string? database, OutputFormat format = OutputFormat.Table)
    {
        string connectionString = $"Endpoint={node.Endpoint};Protocol=rest;MaxAutoPrepare=0" + (database is null ? "" : $";Database={database}");
        using MemoryStream stream = new();
        ResultWriter results = new(format == OutputFormat.Table ? null : new StructuredResultWriter(format, stream));
        ShellSession session = new(await ConnectionHelper.OpenAsync(connectionString), connectionString, editor: null, history: null, results);

        string console = await ConsoleCapture.CaptureAsync(() => session.ExecuteSql(sql));

        return (Encoding.UTF8.GetString(stream.ToArray()), console);
    }
}
