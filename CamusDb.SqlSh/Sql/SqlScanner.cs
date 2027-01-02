
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Text;
using System.Text.RegularExpressions;

// One statement pulled out of a script, with the line it started on so an error can point at it.
// Start and End are offsets into everything fed so far: the first character of the statement and
// its terminator (the last character, when the text ran out first). Both are inclusive.
public readonly record struct SqlStatement(string Sql, bool Vertical, int Line, int Start = 0, int End = 0);

// Splits SQL text into statements, tracking where a ';' actually terminates one: not inside a
// string, a `quoted identifier`, a $$ dollar-quoted text $$, or a comment. Holding the state in an object (rather than
// re-scanning a whole string) lets callers feed a file line by line instead of loading it whole,
// and lets the prompt ask whether what's been typed so far is finished.
//
// A shell command such as `\plan table`, `\dt`, `use shop` or `backup list` ends at the end of its
// line, as in psql. A ';' after it is optional. Without this rule, a command with no ';' took the
// statement on the next line as its argument, and that statement did not run (see LineCommandAt).
public sealed partial class SqlScanner
{
    private readonly StringBuilder current = new();

    private bool inSingleQuote, inDoubleQuote, inBacktick, inLineComment, inBlockComment;
    private int parenDepth;

    // The quote that opened the dollar-quoted text the scanner is in ($$ or $tag$), or null. The
    // text up to the same quote is raw: the C# body of CREATE FUNCTION holds semicolons, quotes and
    // comments that are not SQL.
    private string? dollarQuote;

    // The line the scanner is reading, and the one the pending statement's first real character
    // sat on — leading blank lines and comments shouldn't shift the reported location.
    private int line = 1;
    private int statementLine = 1;

    // Offsets for SqlStatement.Start and End. `fed` counts the characters of earlier chunks, and
    // `at` is the offset of the character being read.
    private int fed;
    private int at;
    private int statementStart;

    private bool hasContent;
    private char lastContentChar;

    // The pending statement is a shell command that ends at the line break.
    private bool inLineCommand;

    /// <summary>
    /// Inside a string literal, a quoted identifier or a dollar-quoted text, so the statement can't
    /// be over.
    /// </summary>
    public bool InsideQuotes => inSingleQuote || inDoubleQuote || inBacktick || dollarQuote is not null;

    /// <summary>
    /// The pending statement is a shell command that ends at the line break. It is complete as it is:
    /// a quote or a parenthesis in it does not continue it on the next line.
    /// </summary>
    public bool InsideLineCommand => inLineCommand;

    /// <summary>Inside an unterminated /* … */. A line comment self-terminates, so it doesn't count.</summary>
    public bool InsideBlockComment => inBlockComment;

    public int ParenDepth => parenDepth;

    /// <summary>The pending text holds something other than whitespace and comments.</summary>
    public bool HasPendingContent => hasContent;

    /// <summary>Last non-whitespace character outside a comment, for spotting a trailing comma.</summary>
    public char LastContentChar => lastContentChar;

    /// <summary>
    /// Consumes a chunk of SQL and yields whatever statements it completed. Multi-character tokens
    /// (--, /*, */, \G, doubled quotes, $tag$) are looked up within the chunk, so callers must not
    /// split a chunk mid-token; feeding whole lines is always safe, since none of them can span a
    /// newline.
    /// </summary>
    public IEnumerable<SqlStatement> Feed(string text)
    {
        for (int i = 0; i < text.Length; i++)
        {
            at = fed + i;

            char c = text[i];
            char next = i + 1 < text.Length ? text[i + 1] : '\0';

            // The line break ends a shell command, also after a comment or an open quote on its line.
            if (c == '\n' && inLineCommand)
            {
                inSingleQuote = inDoubleQuote = inBacktick = inLineComment = inBlockComment = false;
                dollarQuote = null;

                // The line break is not part of the command. A cursor at the start of the next line is
                // on the next statement.
                if (TryTake(vertical: false, out SqlStatement command, end: at - 1))
                    yield return command;

                Skip(c);
                continue;
            }

            if (inLineComment)
            {
                Skip(c);

                if (c == '\n')
                    inLineComment = false;

                continue;
            }

            if (inBlockComment)
            {
                Skip(c);

                if (c == '*' && next == '/')
                {
                    Skip(next);
                    i++;
                    inBlockComment = false;
                }

                continue;
            }

            // Dollar-quoted text has no escape and no comment. Only the quote that opened it ends it,
            // so in $fn$ … $fn$ a $$ is text.
            if (dollarQuote is not null)
            {
                if (c == '$' && string.CompareOrdinal(text, i, dollarQuote, 0, dollarQuote.Length) == 0)
                {
                    foreach (char q in dollarQuote)
                        Append(q, content: true);

                    i += dollarQuote.Length - 1;
                    dollarQuote = null;
                    continue;
                }

                Append(c, content: true);
                continue;
            }

            if (InsideQuotes)
            {
                // Backslash escapes a character inside a string literal, but a backtick-quoted
                // identifier has no escape other than doubling.
                if (c == '\\' && next != '\0' && !inBacktick)
                {
                    Append(c, content: true);
                    Append(next, content: true);
                    i++;
                    continue;
                }

                char delimiter = inSingleQuote ? '\'' : inDoubleQuote ? '"' : '`';

                if (c == delimiter)
                {
                    // A doubled delimiter ('' "" ``) is a literal one, not the end of the quote.
                    if (next == delimiter)
                    {
                        Append(c, content: true);
                        Append(next, content: true);
                        i++;
                        continue;
                    }

                    inSingleQuote = inDoubleQuote = inBacktick = false;
                }

                Append(c, content: true);
                continue;
            }

            // -- only opens a comment when whitespace follows it, so `a--b` stays arithmetic. The end
            // of a chunk counts as whitespace: callers feed lines, and a trailing -- ends the line.
            if (c == '-' && next == '-' && (i + 2 >= text.Length || char.IsWhiteSpace(text[i + 2])))
            {
                OpenComment();
                Skip(c);
                Skip(next);
                inLineComment = true;
                i++;
                continue;
            }

            if (c == '#' && IsHashComment(hasContent))
            {
                OpenComment();
                Skip(c);
                inLineComment = true;
                continue;
            }

            if (c == '/' && next == '*')
            {
                OpenComment();
                Skip(c);
                Skip(next);
                inBlockComment = true;
                i++;
                continue;
            }

            if (c == '$' && DollarQuoteAt(text, i) is { } quote)
            {
                foreach (char q in quote)
                    Append(q, content: true);

                i += quote.Length - 1;
                dollarQuote = quote;
                continue;
            }

            if (c is '\'' or '"' or '`')
            {
                inSingleQuote = c == '\'';
                inDoubleQuote = c == '"';
                inBacktick = c == '`';
                Append(c, content: true);
                continue;
            }

            if (!hasContent && LineCommandAt(text, i))
                inLineCommand = true;

            // MySQL-style \G terminator: ends the statement and requests vertical output.
            if (c == '\\' && next == 'G')
            {
                i++;
                at = fed + i;

                if (TryTake(vertical: true, out SqlStatement verticalStatement))
                    yield return verticalStatement;

                continue;
            }

            if (c == ';')
            {
                if (TryTake(vertical: false, out SqlStatement statement))
                    yield return statement;

                continue;
            }

            if (c == '(')
                parenDepth++;
            else if (c == ')' && parenDepth > 0)
                parenDepth--;

            Append(c, content: true);
        }

        fed += text.Length;
    }

    /// <summary>
    /// Whether a '#' opens a MySQL line comment. The server reads '#' as XOR, and as the first
    /// character of the jsonb operators <c>#&gt;</c>, <c>#&gt;&gt;</c> and <c>#-</c>. So a '#' after
    /// the first token of a statement is an operator, and it goes to the server as typed: to drop the
    /// rest of the line would run a shorter statement than the one typed. A '#' before the first token
    /// opens a comment. No statement starts with an operator, so the server cannot run that text, and
    /// the '#' comment lines between the statements of a script keep working.
    /// </summary>
    /// <param name="statementHasContent">
    /// The statement holds a character other than white space and comments before the '#'.
    /// </param>
    internal static bool IsHashComment(bool statementHasContent) => !statementHasContent;

    /// <summary>
    /// The dollar quote that starts at <paramref name="start"/>: <c>$$</c>, or <c>$</c>, an identifier
    /// and <c>$</c>, as in <c>$fn$</c>. Null when the <c>$</c> there starts no quote. The rule is the
    /// server lexer's: an identifier never holds a <c>$</c>, so no character before the quote matters.
    /// </summary>
    internal static string? DollarQuoteAt(string text, int start)
    {
        int i = start + 1;

        if (i < text.Length && (char.IsAsciiLetter(text[i]) || text[i] == '_'))
        {
            while (i < text.Length && (char.IsAsciiLetterOrDigit(text[i]) || text[i] == '_'))
                i++;
        }

        return i < text.Length && text[i] == '$' ? text[start..(i + 1)] : null;
    }

    /// <summary>
    /// Whether a shell command that ends at its line break starts at <paramref name="start"/>, the first
    /// character of a statement. These are:
    /// <list type="bullet">
    /// <item>A <c>\</c> and a name, as in <c>\plan</c>, <c>\dt+</c> or <c>\?</c>. No SQL starts with
    /// a backslash.</item>
    /// <item>A <c>/</c> and the name of a shell command, as in <c>/plan</c> or <c>/d</c>. A <c>/</c> and
    /// another name stays SQL.</item>
    /// <item><c>use</c> and <c>backup</c>. They are not SQL: the shell runs them itself.</item>
    /// </list>
    /// <c>\G</c> is a terminator, not a command. <c>\export</c> and <c>/export</c> end at a ';', as SQL
    /// does, because their last argument is a query, and a query can take more than one line.
    /// </summary>
    internal static bool LineCommandAt(string text, int start)
    {
        char first = text[start];

        if (first is '\\' or '/')
        {
            int end = start + 1;

            while (end < text.Length && (char.IsAsciiLetter(text[end]) || text[end] == '?'))
                end++;

            string name = text[(start + 1)..end];

            if (end < text.Length && text[end] == '+')
                end++;

            if (name.Length == 0 || !EndsWord(text, end) || name.Equals("export", StringComparison.OrdinalIgnoreCase))
                return false;

            return first == '\\' ? name != "G" : SlashCommandName().IsMatch(name);
        }

        // No SQL statement starts with `exit` or `quit`. Without this rule, an `exit` with no ';' took the
        // next statement into it, and a script did not stop there.
        return StartsWord(text, start, "use") || StartsWord(text, start, "backup")
               || StartsWord(text, start, "exit") || StartsWord(text, start, "quit");
    }

    // The names that the shell knows after a '/' (see SqlVocabulary.SlashCommands), other than export.
    [GeneratedRegex("^(?:d[tvmsi]*|de|df|dp|l|list|plan|stats|help|quit|exit)$", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex SlashCommandName();

    private static bool StartsWord(string text, int start, string word)
    {
        return string.Compare(text, start, word, 0, word.Length, StringComparison.OrdinalIgnoreCase) == 0
               && EndsWord(text, start + word.Length);
    }

    // A name ends at white space, at a ';', or at the end of the text.
    private static bool EndsWord(string text, int end)
    {
        return end >= text.Length || char.IsWhiteSpace(text[end]) || text[end] == ';';
    }

    /// <summary>Yields a final statement left unterminated at the end of the input, if any.</summary>
    public IEnumerable<SqlStatement> Flush()
    {
        at = Math.Max(0, fed - 1);

        if (TryTake(vertical: false, out SqlStatement statement))
            yield return statement;
    }

    private void Append(char c, bool content)
    {
        current.Append(c);

        if (content && !char.IsWhiteSpace(c))
        {
            if (!hasContent)
            {
                statementLine = line;
                statementStart = at;
                hasContent = true;
            }

            lastContentChar = c;
        }

        if (c == '\n')
            line++;
    }

    // Comment text is dropped rather than forwarded: servers disagree on which comment syntaxes they
    // accept (CamusDB reads '#' as XOR, not as a comment), and a dump full of them shouldn't fail on
    // that. Newlines survive so the statement keeps its shape and the server's "line N, col M" still
    // lands on the right row.
    private void Skip(char c)
    {
        if (c == '\n')
        {
            current.Append(c);
            line++;
        }
    }

    // A comment can sit between two tokens (a/*x*/b), so leave a separator where it was.
    private void OpenComment()
    {
        current.Append(' ');
    }

    // `end` is the offset of the last character of the statement, when it is not the terminator.
    private bool TryTake(bool vertical, out SqlStatement statement, int? end = null)
    {
        string sql = current.ToString().Trim();
        int firstLine = statementLine;
        bool any = hasContent;

        current.Clear();
        parenDepth = 0;
        hasContent = false;
        inLineCommand = false;
        lastContentChar = '\0';
        statementLine = line;

        // Nothing but whitespace and comments: an empty ";;", or a trailing comment at end of file.
        if (!any)
        {
            statement = default;
            return false;
        }

        statement = new SqlStatement(sql, vertical, firstLine, Start: statementStart, End: end ?? at);
        return true;
    }
}
