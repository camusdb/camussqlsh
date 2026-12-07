/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Spectre.Console;

// Puts the colors of a SQL text on the same text after its layout. The output wraps, clips and
// abbreviates a statement, and a token can then be in two pieces or on two lines. So the painter reads
// the original text, and gives each character that is shown the color of its character there.
//
// The layout can change, add and remove white space, and it can add a mark such as '…' or '↵'. White
// space has no color of its own, and a character that is not next in the original text gets no color.
internal sealed class SqlPainter
{
    private readonly string text;
    private readonly Style?[] styles;

    // The first character of `text` that was not shown yet.
    private int at;

    // `start` is the state of the lexer before `sql`, for a line from the middle of a statement.
    // `before` is the text that is shown in front of the SQL, with its own styles.
    public SqlPainter(string sql, SqlLexState start = default, params (string Text, Style? Style)[] before)
    {
        text = string.Concat(before.Select(part => part.Text)) + sql;
        styles = new Style?[text.Length];

        int offset = 0;

        foreach ((string part, Style? style) in before)
            offset = Fill(offset, part.Length, style);

        foreach (string line in sql.Split('\n'))
        {
            foreach ((string part, Style? style) in SqlColors.Lines.HighlightLine(line, ref start))
                offset = Fill(offset, part.Length, style);

            // The line break.
            offset++;
        }
    }

    // The parts of `shown`, in order, each with its style. Joined, the texts of the parts are `shown`.
    // Each call continues in the original text where the call before it stopped, so the lines of a
    // wrapped text go in one after the other.
    public List<(string Text, Style? Style)> Paint(string shown)
    {
        List<(string Text, Style? Style)> parts = [];
        Style? current = null;
        int start = 0;

        for (int i = 0; i < shown.Length; i++)
        {
            // White space stays in the part before it.
            if (char.IsWhiteSpace(shown[i]))
                continue;

            Style? style = StyleOfNext(shown[i]);

            if (i > start && !EqualityComparer<Style?>.Default.Equals(style, current))
            {
                parts.Add((shown[start..i], current));
                start = i;
            }

            current = style;
        }

        if (start < shown.Length)
            parts.Add((shown[start..], current));

        return parts;
    }

    private Style? StyleOfNext(char shown)
    {
        while (at < text.Length && char.IsWhiteSpace(text[at]))
            at++;

        return at < text.Length && text[at] == shown ? styles[at++] : null;
    }

    private int Fill(int offset, int length, Style? style)
    {
        Array.Fill(styles, style, offset, length);

        return offset + length;
    }
}
