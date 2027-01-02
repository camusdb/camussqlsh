/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Client;
using NUnit.Framework;

namespace CamusDb.SqlSh.Tests;

// A shell command such as `\plan table` ends at the end of its line, as in psql, and a ';' after it is
// optional. Before, a command with no ';' took the statement on the next line as its argument: that
// statement did not run, and the script exited with status 0. A shell command with a bad argument now
// stops a script with exit status 1.
public sealed class TestShellCommandLineEnd
{
    private const string Insert = "INSERT INTO src (id, v) VALUES (100, 'zz')";

    // Each shell command that ends at its line, as the first line of a script.
    private static readonly string[] LineCommands =
    [
        "\\plan table",
        "\\plan",
        "/plan flow",
        "\\dt",
        "\\d src",
        "\\d+ src",
        "\\dtv src*",
        "/d src",
        "\\de",
        "/de+ v*",
        "\\df",
        "/df+ slug*",
        "\\dp",
        "/dp+ trans*",
        "\\l",
        "\\l+",
        "\\l shop*",
        "\\list",
        "/list+ shop*",
        "\\stats",
        "/stats",
        "\\?",
        "use shop",
        "USE `order details`",
        "backup list",
        "backup",
        "exit",
        "QUIT",
    ];

    [TestCaseSource(nameof(LineCommands))]
    public async Task TestCommandWithoutTerminatorEndsAtLineBreak(string command)
    {
        List<SqlStatement> statements = await SplitAsScript($"{command}\n{Insert};\nSELECT 1;\n");

        Assert.That(statements.Select(s => s.Sql), Is.EqualTo(new[] { command, Insert, "SELECT 1" }));
        Assert.That(statements.Select(s => s.Line), Is.EqualTo(new[] { 1, 2, 3 }));
    }

    [TestCaseSource(nameof(LineCommands))]
    public async Task TestCommandWithTerminator(string command)
    {
        List<SqlStatement> statements = await SplitAsScript($"{command};\n{Insert};\n");

        Assert.That(statements.Select(s => s.Sql), Is.EqualTo(new[] { command, Insert }));
    }

    // -e and the editor of the TUI split all the text at one time, not line by line.
    [TestCaseSource(nameof(LineCommands))]
    public void TestCommandEndsAtLineBreakInExecute(string command)
    {
        List<SqlStatement> statements = SplitAsShell($"{command}\n{Insert}");

        Assert.That(statements.Select(s => s.Sql), Is.EqualTo(new[] { command, Insert }));
    }

    // A ';' still ends a command, so -e "\plan table; EXPLAIN SELECT 1" keeps working.
    [Test]
    public void TestSemicolonEndsCommandOnOneLine()
    {
        List<SqlStatement> statements = SplitAsShell("\\plan table; EXPLAIN SELECT 1");

        Assert.That(statements.Select(s => s.Sql), Is.EqualTo(new[] { "\\plan table", "EXPLAIN SELECT 1" }));
    }

    // A comment or an open quote on the line of a command does not continue the command on the next line.
    [TestCase("\\plan table -- the view for the report", "\\plan table")]
    [TestCase("\\d o'brien", "\\d o'brien")]
    [TestCase("\\d `my table", "\\d `my table")]
    [TestCase("\\d t /* note", "\\d t")]
    public async Task TestCommandEndsAfterCommentOrOpenQuote(string line, string command)
    {
        List<SqlStatement> statements = await SplitAsScript($"{line}\n{Insert};\n");

        Assert.That(statements.Select(s => s.Sql), Is.EqualTo(new[] { command, Insert }));
    }

    // \export ends at a ';', as SQL does: its last argument is a query, and a query can take more than
    // one line.
    [Test]
    public async Task TestExportQueryCanTakeMoreThanOneLine()
    {
        List<SqlStatement> statements = await SplitAsScript("\\export csv to out.csv select id, v\nfrom src\nwhere id = 100;\nSELECT 1;\n");

        Assert.That(statements.Select(s => s.Sql), Is.EqualTo(new[] { "\\export csv to out.csv select id, v\nfrom src\nwhere id = 100", "SELECT 1" }));
    }

    // Text that only looks like a command stays SQL.
    [TestCase("SELECT a\n/d\nFROM t")]
    [TestCase("UPDATE t SET a = 1\nWHERE b = 2")]
    [TestCase("UPSERT INTO users (id) VALUES (1)\n")]
    [TestCase("/foo\nSELECT 1")]
    [TestCase("SELECT 1\nuse")]
    public async Task TestSqlIsNotCommand(string sql)
    {
        List<SqlStatement> statements = await SplitAsScript(sql + ";\n");

        Assert.That(statements.Select(s => s.Sql), Is.EqualTo(new[] { sql.Trim() }));
    }

    // \G ends a statement and asks for vertical output, as before.
    [Test]
    public async Task TestVerticalTerminatorIsNotCommand()
    {
        List<SqlStatement> statements = await SplitAsScript("SELECT 1\\G\nSELECT 2;\n");

        Assert.That(statements.Select(s => (s.Sql, s.Vertical)), Is.EqualTo(new[] { ("SELECT 1", true), ("SELECT 2", false) }));
    }

    // The TUI runs the statement at the cursor. The line break is not part of the command, so a cursor
    // at the start of the next line is on the next statement.
    [Test]
    public void TestCommandEndsBeforeLineBreak()
    {
        const string text = "\\plan table\nSELECT 1;";
        List<SqlStatement> statements = SplitAsShell(text);

        Assert.That(text[statements[0].Start..(statements[0].End + 1)], Is.EqualTo("\\plan table"));
        Assert.That(statements[1].Start, Is.EqualTo(text.IndexOf('S')));
    }

    // At the prompt, a command is complete at its line, also with an open quote. \export is SQL, so an
    // open parenthesis continues it.
    [Test]
    public void TestPromptCompleteness()
    {
        Assert.That(SqlScript.IsIncomplete("\\d 'my table"), Is.False);
        Assert.That(SqlScript.IsIncomplete("\\plan table"), Is.False);
        Assert.That(SqlScript.IsIncomplete("\\export csv select count("), Is.True);
        Assert.That(SqlScript.IsIncomplete("SELECT 'a"), Is.True);
    }

    // The smart quotes of the next line fold, also after an open quote on the line of a command.
    [Test]
    public async Task TestSmartQuotesFoldAfterCommand()
    {
        List<SqlStatement> statements = await SplitAsScript("\\d o'brien\nSELECT ‘x’;\n");

        Assert.That(statements.Select(s => s.Sql), Is.EqualTo(new[] { "\\d o'brien", "SELECT 'x'" }));
    }

    // The bug report's script, run as -f runs it. Each statement after a command reaches the server,
    // with and without a ';' after the command.
    [TestCase("")]
    [TestCase(";")]
    public async Task TestScriptRunsStatementAfterCommand(string terminator)
    {
        await using FakeRestNode node = new();

        string script =
            $"\\plan table{terminator}\n" +
            "INSERT INTO src (id, v) VALUES (100, 'zz');\n" +
            $"use va{terminator}\n" +
            "INSERT INTO src (id, v) VALUES (101, 'zz');\n" +
            $"\\l{terminator}\n" +
            "INSERT INTO src (id, v) VALUES (102, 'zz');\n" +
            $"/plan flow{terminator}\n" +
            "INSERT INTO src (id, v) VALUES (103, 'zz');\n";

        int exitCode = await RunScriptAsync(node, script);

        Assert.That(exitCode, Is.Zero);
        Assert.That(node.Statements("/execute-sql-non-query"), Is.EqualTo(new[]
        {
            "INSERT INTO src (id, v) VALUES (100, 'zz')",
            "INSERT INTO src (id, v) VALUES (101, 'zz')",
            "INSERT INTO src (id, v) VALUES (102, 'zz')",
            "INSERT INTO src (id, v) VALUES (103, 'zz')",
        }));
        // `use va` checks that the database exists, then `\l` lists the databases.
        Assert.That(node.Statements("/execute-sql-query"), Is.EqualTo(new[] { "SHOW DATABASE", "show databases" }));
    }

    // A shell command with a bad argument stops the script with exit status 1. The statement after it
    // does not run.
    [TestCase("\\plan tables")]
    [TestCase("/plan tables;")]
    [TestCase("\\export xml select 1")]
    [TestCase("\\export csv delete from src;")]
    [TestCase("backup lst")]
    [TestCase("backup list all")]
    [TestCase("backup chain")]
    public async Task TestBadArgumentStopsScript(string command)
    {
        await using FakeRestNode node = new();

        int exitCode = await RunScriptAsync(node, $"{command}\nINSERT INTO src (id, v) VALUES (200, 'zz');\n");

        Assert.That(exitCode, Is.EqualTo(1));
        Assert.That(node.Count("/execute-sql-non-query"), Is.Zero);
    }

    // At the prompt, a bad argument shows its usage. The shell sent nothing, so the caller keeps an
    // open transaction (see InteractiveShell).
    [Test]
    public void TestBadArgumentThrowsUsage()
    {
        ShellSession session = new(
            new CamusConnection(new CamusConnectionStringBuilder("Endpoint=http://127.0.0.1:1;Database=va")),
            "Endpoint=http://127.0.0.1:1;Database=va", editor: null, history: null, new ResultWriter(null));

        ShellUsageException? ex = Assert.ThrowsAsync<ShellUsageException>(() => session.ExecuteStatement("\\plan tables", vertical: false));

        Assert.That(ex!.Message, Is.EqualTo("Usage: \\plan [flow|table]"));
    }

    // `exit` ends a script, as the end of the file does, with exit status 0. Input piped into the
    // shell runs as a script and often ends with `exit`. Before, `exit` went to the server as SQL and
    // failed, and an `exit` with no ';' took the next statement into it.
    [TestCase("exit")]
    [TestCase("exit;")]
    [TestCase("QUIT")]
    [TestCase("quit;")]
    [TestCase("\\q")]
    [TestCase("/exit")]
    [TestCase("/quit;")]
    public async Task TestExitEndsScript(string command)
    {
        await using FakeRestNode node = new();

        int exitCode = await RunScriptAsync(node,
            "INSERT INTO src (id, v) VALUES (300, 'zz');\n" +
            $"{command}\n" +
            "INSERT INTO src (id, v) VALUES (301, 'zz');\n");

        Assert.That(exitCode, Is.Zero);
        Assert.That(node.Statements("/execute-sql-non-query"), Is.EqualTo(new[] { "INSERT INTO src (id, v) VALUES (300, 'zz')" }));
    }

    // Runs `script` the way -f runs a file, against `node`. Returns the exit status.
    private static async Task<int> RunScriptAsync(FakeRestNode node, string script)
    {
        string connectionString = $"Endpoint={node.Endpoint};Protocol=rest;Database=va;MaxAutoPrepare=0";
        string path = Path.Combine(Path.GetTempPath(), $"camus-cli-test-{Guid.NewGuid():N}.sql");

        await File.WriteAllTextAsync(path, script);

        CamusConnection connection = await ConnectionHelper.OpenAsync(connectionString);
        ShellSession session = new(connection, connectionString, editor: null, history: null, new ResultWriter(null));

        try
        {
            Environment.ExitCode = 0;
            await ScriptRunner.RunAsync(session, new Options { File = path });
            return Environment.ExitCode;
        }
        finally
        {
            Environment.ExitCode = 0;
            File.Delete(path);
        }
    }

    // What the shell does with -e: fold the smart quotes, then split the statements.
    private static List<SqlStatement> SplitAsShell(string input)
    {
        SqlScanner scanner = new();
        string folded = SqlKind.NormalizeSmartQuotes(input);

        return scanner.Feed(folded).Concat(scanner.Flush()).ToList();
    }

    // What the shell does with -f and source: fold and feed one line at a time.
    private static async Task<List<SqlStatement>> SplitAsScript(string script)
    {
        List<SqlStatement> statements = [];

        await foreach (SqlStatement statement in SqlScript.ReadStatements(new StringReader(script)))
            statements.Add(statement);

        return statements;
    }
}
