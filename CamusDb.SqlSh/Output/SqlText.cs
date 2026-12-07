/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Spectre.Console;
using Spectre.Console.Rendering;

// SQL text with the colors of the prompt. Spectre lays it out as plain text and the colors go on
// after that, so a statement wraps at the same places with and without colors.
internal sealed class SqlText : Renderable
{
    private readonly string sql;
    private readonly SqlLexState start;
    private readonly (string Text, Style? Style)[] before;
    private readonly IRenderable content;

    // `before` is the text in front of the SQL on its first line, such as a label, with its own styles.
    public SqlText(string sql, params (string Text, Style? Style)[] before)
        : this(sql, sql, default, before)
    {
    }

    // `shown` is the form of `sql` to write, for example one line of it.
    private SqlText(string sql, string shown, SqlLexState start, (string Text, Style? Style)[] before)
    {
        this.sql = sql;
        this.start = start;
        this.before = before;

        // The text in front keeps its styles when the SQL gets no colors.
        Paragraph paragraph = new();

        foreach ((string text, Style? style) in before)
            paragraph.Append(text, style);

        content = paragraph.Append(shown);
    }

    // The statement on one line, cut when it is long. The colors come from the whole statement, so a
    // `--` comment ends where its line ended.
    public static SqlText Abbreviated(string sql, params (string Text, Style? Style)[] before)
    {
        return new SqlText(sql, SqlKind.Abbreviate(sql), default, before);
    }

    // One line of a statement. A string, a comment or a $$ body can start on a line above it.
    public static SqlText Line(IReadOnlyList<string> lines, int index, params (string Text, Style? Style)[] before)
    {
        SqlLexState state = default;

        for (int i = 0; i < index; i++)
            SqlLineLexer.Tokenize(lines[i], ref state);

        return new SqlText(lines[index], lines[index], state, before);
    }

    // Writes the text and ends its line.
    public void WriteLine()
    {
        AnsiConsole.Write(this);
        AnsiConsole.WriteLine();
    }

    protected override Measurement Measure(RenderOptions options, int maxWidth) => content.Measure(options, maxWidth);

    protected override IEnumerable<Segment> Render(RenderOptions options, int maxWidth)
    {
        IEnumerable<Segment> segments = content.Render(options, maxWidth);

        // A pipe and a file get the plain text, because a script can read the SQL from there.
        // --force-rich and CAMUS_FORCE_RICH turn the colors on in a pipe too, so the output itself is
        // the check.
        bool colors = options.ColorSystem != ColorSystem.NoColors && AnsiConsole.Profile.Out.IsTerminal;

        return colors ? Paint(segments) : segments;
    }

    private IEnumerable<Segment> Paint(IEnumerable<Segment> segments)
    {
        SqlPainter painter = new(sql, start, before);

        foreach (Segment segment in segments)
        {
            if (segment.IsLineBreak || segment.IsControlCode)
            {
                yield return segment;
                continue;
            }

            foreach ((string text, Style? style) in painter.Paint(segment.Text))
                yield return new Segment(text, style ?? Style.Plain);
        }
    }
}
