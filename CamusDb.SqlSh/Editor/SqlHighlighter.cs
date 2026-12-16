/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using RadLine;
using Spectre.Console;

// Colors the lines of the prompt editor, and the SQL text in the output. A string, a block comment or a
// $$ function body can start on an earlier line, so each line is read with the lines above it, by the
// lexer that the full-screen editor uses. Words and other tokens get their colors from the word
// highlighter.
internal sealed class SqlHighlighter : ILineHighlighter
{
    private readonly IHighlighter words;
    private readonly Style stringStyle;
    private readonly Style identifierStyle;
    private readonly Style commentStyle;
    private readonly Style commandStyle;

    public SqlHighlighter(IHighlighter words, Style stringStyle, Style identifierStyle, Style commentStyle, Style commandStyle)
    {
        this.words = words;
        this.stringStyle = stringStyle;
        this.identifierStyle = identifierStyle;
        this.commentStyle = commentStyle;
        this.commandStyle = commandStyle;
    }

    public Style? Highlight(string token)
    {
        return words.Highlight(token);
    }

    public IEnumerable<(string Text, Style? Style)> HighlightLine(IReadOnlyList<string> lines, int lineIndex)
    {
        SqlLexState state = default;

        for (int i = 0; i < lineIndex; i++)
            SqlLineLexer.Tokenize(lines[i], ref state);

        return HighlightLine(lines[lineIndex], ref state);
    }

    // Colors one line. `state` comes in as the state at the start of the line and goes out as the state
    // at its end, so a caller that colors every line reads each one only once.
    internal List<(string Text, Style? Style)> HighlightLine(string text, ref SqlLexState state)
    {
        List<(string Text, Style? Style)> parts = [];
        int at = 0;

        foreach ((int start, int length, SqlTokenKind kind) in SqlLineLexer.Tokenize(text, ref state))
        {
            if (start > at)
                parts.Add((text[at..start], null));

            string token = text.Substring(start, length);

            Style? style = kind switch
            {
                SqlTokenKind.String => stringStyle,
                SqlTokenKind.Identifier => identifierStyle,
                SqlTokenKind.Comment => commentStyle,
                SqlTokenKind.Command => commandStyle,
                _ => string.IsNullOrWhiteSpace(token) ? null : words.Highlight(token),
            };

            parts.Add((token, style));
            at = start + length;
        }

        if (at < text.Length)
            parts.Add((text[at..], null));

        return parts;
    }
}
