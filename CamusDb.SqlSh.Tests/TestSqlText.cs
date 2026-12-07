/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDb.SqlSh.Tui;
using CamusDB.Client;
using NUnit.Framework;
using Spectre.Console;
using Spectre.Console.Rendering;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;

namespace CamusDb.SqlSh.Tests;

// The SQL in the output has the colors of the prompt: the SHOW CREATE statements, the `sql` column of
// SHOW QUERIES and the others. The colors must not change the text or the places where it wraps, and a
// pipe or a file must get the plain text.
public sealed class TestSqlText
{
    private const string CreateTable =
        "CREATE TABLE `robots` ( `id` OID NOT NULL, `name` STRING(80) NOT NULL DEFAULT('it''s [x]'), " +
        "PRIMARY KEY (`id`), CONSTRAINT `price_ok` CHECK ((price > 0) AND (name <> '')));";

    private const string CreateFunction =
        "CREATE FUNCTION slug(t STRING) RETURNS STRING LANGUAGE csharp AS $$\n" +
        "    // it's -- a [body]\n" +
        "\n" +
        "\treturn select(t);\n" +
        "$$";

    [TestCase("Create Table", ExpectedResult = true)]
    [TestCase("create view", ExpectedResult = true)]
    [TestCase("create materialized view", ExpectedResult = true)]
    [TestCase("create procedure", ExpectedResult = true)]
    [TestCase("sql", ExpectedResult = true)]
    [TestCase("last_sql", ExpectedResult = true)]
    [TestCase("sample_sql", ExpectedResult = true)]
    [TestCase("created_at", ExpectedResult = false)]
    [TestCase("Table", ExpectedResult = false)]
    [TestCase("mysql", ExpectedResult = false)]
    public bool TestIsSqlColumn(string name) => SqlColors.IsSqlColumn(name);

    [Test]
    public void TestColorsOfTokens()
    {
        const string sql = "SELECT count(*), 'a -- b' FROM `t` -- note";
        List<(string Text, Style? Style)> parts = new SqlPainter(sql).Paint(sql);

        Assert.That(string.Concat(parts.Select(p => p.Text)), Is.EqualTo(sql));
        Assert.That(ColorOf(parts, "SELECT"), Is.EqualTo(Color.Blue));
        Assert.That(ColorOf(parts, "count"), Is.EqualTo(Color.Lime));
        Assert.That(ColorOf(parts, "'a -- b'"), Is.EqualTo(Color.LightPink3));
        Assert.That(ColorOf(parts, "`t`"), Is.EqualTo(Color.LightPink3));
        Assert.That(ColorOf(parts, "-- note"), Is.EqualTo(Color.Grey58));
    }

    // A $$ body is one string on all its lines, so a quote or a keyword in it changes nothing.
    [Test]
    public void TestBodyKeepsItsColor()
    {
        SqlPainter painter = new(CreateFunction);

        foreach (string line in CreateFunction.Split('\n'))
        {
            List<(string Text, Style? Style)> parts = painter.Paint(line);

            if (line.StartsWith("CREATE"))
                Assert.That(ColorOf(parts, "RETURNS"), Is.EqualTo(Color.Blue));
            else
                Assert.That(parts.Where(p => p.Text.Trim().Length > 0).Select(p => p.Style?.Foreground), Is.All.EqualTo(Color.LightPink3));
        }
    }

    // The statement is on one line here, but its comment still ends where its line ended.
    [Test]
    public void TestCommentEndsAtItsLineInAbbreviation()
    {
        const string sql = "SELECT 1 -- one\n  FROM robots";
        List<(string Text, Style? Style)> parts = new SqlPainter(sql).Paint(SqlKind.Abbreviate(sql));

        Assert.That(ColorOf(parts, "-- one"), Is.EqualTo(Color.Grey58));
        Assert.That(ColorOf(parts, "FROM"), Is.EqualTo(Color.Blue));
    }

    // The marks that the grid of the full-screen mode adds do not move the colors.
    [Test]
    public void TestMarksOfGridCell()
    {
        const string sql = "SELECT 1\r\nFROM robots WHERE id = 1";
        List<(string Text, Style? Style)> parts = new SqlPainter(sql).Paint(TuiText.Clip(TuiText.OneLine(sql), 20));

        Assert.That(string.Concat(parts.Select(p => p.Text)), Is.EqualTo("SELECT 1↵FROM robot…"));
        Assert.That(ColorOf(parts, "↵"), Is.Null);
        Assert.That(ColorOf(parts, "FROM"), Is.EqualTo(Color.Blue));
    }

    // A wrap can cut a word in two. Both pieces keep the color of the word.
    [Test]
    public void TestWordCutByWrap()
    {
        SqlPainter painter = new("SELECT name");

        Assert.That(ColorOf(painter.Paint("SEL"), "SEL"), Is.EqualTo(Color.Blue));
        Assert.That(ColorOf(painter.Paint("ECT name"), "ECT"), Is.EqualTo(Color.Blue));
    }

    [Test]
    public void TestWrapsAsPlainText([Values(12, 40, 80, 200)] int width, [Values(CreateTable, CreateFunction)] string sql)
    {
        string plain = Render(new Markup("[blue]x[/]: " + Markup.Escape(sql)), width, terminal: true);
        string colored = Render(new SqlText(sql, ("x", new Style(Color.Blue)), (": ", null)), width, terminal: true);

        Assert.That(colored, Does.Contain("\u001b["));
        Assert.That(StripAnsi(colored), Is.EqualTo(StripAnsi(plain)));
    }

    // --force-rich turns the colors on when the output is a pipe. The SQL stays plain there, and the
    // text in front of it keeps its style.
    [Test]
    public void TestPipeGetsPlainSql()
    {
        string output = Render(new SqlText(CreateTable, ("x", new Style(Color.Blue)), (": ", null)), 1000, terminal: false);

        Assert.That(output, Does.Contain(": " + CreateTable));
        Assert.That(StripAnsi(output), Is.Not.EqualTo(output));
    }

    // The line of an error can be inside a string that a line above it opened.
    [Test]
    public void TestLineReadsTheLinesAbove()
    {
        string output = Render(SqlText.Line(["SELECT 'a", "FROM b' FROM t"], 1), 80, terminal: true);
        string inString = Render(new Text("FROM b'", new Style(Color.LightPink3)), 80, terminal: true);

        Assert.That(output, Does.StartWith(inString[..inString.IndexOf("FROM", StringComparison.Ordinal)]));
    }

    [Test]
    public async Task TestShowCreateTable([Values] bool vertical)
    {
        string reply = $$"""{"status":"ok","total":1,"columns":[{"name":"Table","type":3},{"name":"Create Table","type":3}],"rows":[["robots",{{JsonSerializer.Serialize(CreateTable)}}]]}""";

        await using FakeRestNode node = new(respond: r => r.Path == "/execute-sql-query" ? (200, reply) : null);
        string connectionString = $"Endpoint={node.Endpoint};Protocol=rest;Database=va;MaxAutoPrepare=0";
        CamusConnection connection = await ConnectionHelper.OpenAsync(connectionString);
        ShellSession session = new(connection, connectionString, editor: null, history: null, new ResultWriter(null));

        string output = await CaptureAsync(1000, terminal: true, () => session.ExecuteStatement("SHOW CREATE TABLE robots", vertical));
        string keyword = Render(new Text("PRIMARY", new Style(Color.Blue)), 80, terminal: true);

        Assert.That(output, Does.Contain(keyword));
        Assert.That(StripAnsi(output), Does.Contain(CreateTable));
    }

    // The color of the part that holds `text`, or null when it has none.
    private static Color? ColorOf(List<(string Text, Style? Style)> parts, string text) =>
        parts.First(p => p.Text.Contains(text)).Style?.Foreground;

    private static string StripAnsi(string text) => Regex.Replace(text, "\u001b\\[[0-9;]*m", "");

    private static string Render(IRenderable renderable, int width, bool terminal) => CaptureAsync(width, terminal, () =>
    {
        AnsiConsole.Write(renderable);
        return Task.CompletedTask;
    }).GetAwaiter().GetResult();

    // Records what `write` sends to a console with colors. `terminal` is false for a pipe or a file.
    private static async Task<string> CaptureAsync(int width, bool terminal, Func<Task> write)
    {
        IAnsiConsole previous = AnsiConsole.Console;
        StringWriter recorder = new();

        AnsiConsole.Console = AnsiConsole.Create(new AnsiConsoleSettings
        {
            Ansi = AnsiSupport.Yes,
            ColorSystem = ColorSystemSupport.TrueColor,
            Out = new RecorderOutput(recorder, width, terminal),
        });

        try
        {
            await write();
        }
        finally
        {
            AnsiConsole.Console = previous;
        }

        return recorder.ToString();
    }

    private sealed class RecorderOutput(TextWriter writer, int width, bool terminal) : IAnsiConsoleOutput
    {
        public TextWriter Writer => writer;

        public bool IsTerminal => terminal;

        public int Width => width;

        public int Height => 50;

        public void SetEncoding(Encoding encoding)
        {
        }
    }
}
