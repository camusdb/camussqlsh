/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDb.SqlSh.Tui;
using NUnit.Framework;
using Spectre.Console;
using Spectre.Console.Rendering;

namespace CamusDb.SqlSh.Tests;

// The subcommand of `backup` has the color of `backup`, and a backup id has one color. Before,
// `incremental` had no color, `full` had the color of a SQL keyword, and only the groups of digits in an
// id had a color. Words such as `list` and `chain` are common column names, so they stay plain in SQL.
public sealed class TestBackupColors
{
    private const string Id = "072fbb2d-cfdc-4713-8941-701ea54c4c6c";

    private static readonly Color Command = Color.LightSkyBlue1;
    private static readonly Color Constant = Color.LightPink3;

    [TestCase("backup full", "full")]
    [TestCase("BACKUP FULL;", "FULL")]
    [TestCase("  backup coordinated", "coordinated")]
    [TestCase("backup list -- note", "list")]
    [TestCase("backup help", "help")]
    [TestCase("backup gc", "gc")]
    [TestCase("backup gc preview", "preview")]
    [TestCase("backup gc --dry-run", "--dry-run")]
    [TestCase("backup incremental " + Id, "incremental")]
    [TestCase("backup chain " + Id, "chain")]
    [TestCase("backup restore " + Id + " to '/data/r' at '2026-12-16 18:13:07'", "restore")]
    [TestCase("backup restore " + Id + " to '/data/r' at '2026-12-16 18:13:07'", "to")]
    [TestCase("backup restore " + Id + " TO /data/r AT 1750000000000", "AT")]
    [TestCase("SELECT 1; backup list", "list")]
    public void TestSubcommand(string line, string word)
    {
        Assert.That(ColorsOf(word, line), Is.All.EqualTo(Command));
        Assert.That(ColorsOf(line.Contains("BACKUP") ? "BACKUP" : "backup", line), Is.All.EqualTo(Command));
    }

    [TestCase("backup incremental " + Id, Id)]
    [TestCase("backup chain " + Id + ";", Id)]
    [TestCase("backup chain '" + Id + "'", "'" + Id + "'")]
    [TestCase("backup chain `" + Id + "`", "`" + Id + "`")]
    [TestCase("backup restore " + Id + " to '/data/r'", Id)]
    [TestCase("backup restore " + Id + " to '/data/my r' at 1750000000000", "'/data/my r'")]
    [TestCase("backup restore " + Id + " to /data/r at 1750000000000", "/data/r")]
    [TestCase("backup restore " + Id + " to /data/r at '2026-12-16 18:13:07'", "'2026-12-16 18:13:07'")]
    public void TestValueHasOneColor(string line, string value)
    {
        Assert.That(ColorsOf(value, line), Is.All.EqualTo(Constant));
    }

    // The words are not commands in SQL, also at the start of a line and next to a table named `backup`.
    [TestCase("SELECT list, chain FROM backup", "list")]
    [TestCase("SELECT list, chain FROM backup", "chain")]
    [TestCase("SELECT incremental FROM t", "incremental")]
    [TestCase("backup list; SELECT chain", "chain")]
    [TestCase("SELECT a FROM\nbackup list", "list")]
    [TestCase("backups list", "list")]
    [TestCase("backup lst", "lst")]
    [TestCase("backup list chain", "chain")]
    public void TestWordStaysPlain(string text, string word)
    {
        Assert.That(ColorsOf(word, text.Split('\n')), Is.All.Null);
    }

    // FULL is also a SQL keyword.
    [Test]
    public void TestFullStaysKeywordInSql()
    {
        Assert.That(ColorsOf("FULL", "SELECT 1 FROM a FULL JOIN b"), Is.All.EqualTo(Color.Blue));
    }

    // A shell command ends at its line break, so the next line starts a statement.
    [TestCase("backup full")]
    [TestCase("\\dt")]
    [TestCase("use shop")]
    [TestCase("\\d o'brien")]
    [TestCase("\\d t /* note")]
    public void TestCommandAfterCommandLine(string before)
    {
        Assert.That(ColorsOf("list", before, "backup list"), Is.All.EqualTo(Command));
    }

    // A string or a comment that SQL opens still continues on the next line.
    [TestCase("SELECT 'a", "backup list'")]
    [TestCase("\\plan; /* note", "backup list */")]
    public void TestOpenTextContinues(string first, string second)
    {
        Assert.That(ColorsOf("list", first, second), Is.All.Not.EqualTo(Command).And.All.Not.Null);
    }

    [TestCase("backup full")]
    [TestCase("backup gc --dry-run; -- note")]
    [TestCase("backup chain\t" + Id + "\\G")]
    [TestCase("backup \\ a\\b $$ \"x")]
    public void TestTokensCoverTheLine(string line)
    {
        SqlLexState state = default;

        Assert.That(string.Concat(SqlColors.Lines.HighlightLine(line, ref state).Select(p => p.Text)), Is.EqualTo(line));
    }

    // The colors of the characters of `word` on the last of `lines`. The prompt and the full-screen editor
    // must give the same ones.
    private static List<Color?> ColorsOf(string word, params string[] lines)
    {
        List<Color?> prompt = SqlColors.Lines.HighlightLine(lines, lines.Length - 1)
            .SelectMany(p => p.Text.Select(_ => p.Style?.Foreground))
            .ToList();

        int at = lines[^1].LastIndexOf(word, StringComparison.Ordinal);
        List<Color?> colors = prompt.GetRange(at, word.Length);

        Assert.That(FullScreenColorsOf(word, lines), Is.EqualTo(colors));

        return colors;
    }

    private static List<Color?> FullScreenColorsOf(string word, string[] lines)
    {
        EditorBuffer buffer = new();
        buffer.SetText(string.Join('\n', lines));

        IRenderable panel = new EditorRenderer(SqlColors.Words).Render(buffer, height: 10, width: 120, focused: false, header: "");
        IAnsiConsole console = AnsiConsole.Create(new AnsiConsoleSettings
        {
            Ansi = AnsiSupport.Yes,
            ColorSystem = ColorSystemSupport.TrueColor,
            Out = new AnsiConsoleOutput(new StringWriter()),
        });

        List<(char Char, Color? Color)> cells = panel.Render(RenderOptions.Create(console), 120)
            .SelectMany(s => s.Text.Select(c => (c, s.Style.Foreground == Color.Default ? (Color?)null : s.Style.Foreground)))
            .ToList();

        int at = string.Concat(cells.Select(c => c.Char)).LastIndexOf(word, StringComparison.Ordinal);

        return cells.GetRange(at, word.Length).Select(c => c.Color).ToList();
    }
}
