/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

// What the line lexer is inside of at a point in the text. A string, a block comment or a dollar
// quote can continue on the next line, so this state carries from one line to the next. Dollar is
// the text of a $$ … $$ dollar quote, the C# body of CREATE FUNCTION.
internal enum SqlLexMode { Code, Single, Double, Backtick, Block, Dollar }

// Command is a word that is part of a shell command only in its place there, such as `list` in
// `backup list`. The same word in SQL is a Word.
internal enum SqlTokenKind { Word, Plain, String, Identifier, Comment, Command }

internal readonly record struct SqlToken(int Start, int Length, SqlTokenKind Kind);

// The state at the end of a line. DollarQuote is the quote that opened the dollar-quoted text
// ($$ or $tag$), because only the same quote ends it. InStatement is true when the text after the
// last ';' or \G holds a token other than white space and comments: a '#' there is an operator, not
// a comment (see SqlScanner.IsHashComment). The default is plain code before a statement.
internal record struct SqlLexState(SqlLexMode Mode, string? DollarQuote, bool InStatement = false);

// Splits the lines of the editors into tokens to color. The prompt editor and the full-screen
// editor use it, so a statement has the same colors in both.
internal static class SqlLineLexer
{
    // Splits one line into tokens. The rules are those of SqlScanner, which splits the statements
    // that run: a backslash escapes a character in a string but not in a `quoted identifier`, a
    // doubled delimiter is a literal one, -- opens a comment only before white space or the end of
    // the line, # opens a comment only before the first token of a statement, and a $$ or $tag$
    // quote opens raw text that only the same quote ends. A shell command such as \d or /plan at
    // the start of the line is one word, so it keeps its color. The arguments of `backup` are whole
    // tokens, so a backup id has one color. A shell command that ends at its line break leaves no
    // state for the next line. `state` comes in as the state at the start of the line and goes out
    // as the state at its end.
    internal static List<SqlToken> Tokenize(string text, ref SqlLexState state)
    {
        List<SqlToken> tokens = new();
        int n = text.Length;
        int i = 0;

        // True when the last statement on the line is a shell command that ends at its line break.
        bool lineCommand = false;

        // The subcommand of the `backup` command at this point, empty before it, or null outside of
        // `backup`.
        string? backup = null;

        while (i < n)
        {
            int start = i;

            if (state.Mode == SqlLexMode.Code)
            {
                char c = text[i];
                char next = i + 1 < n ? text[i + 1] : '\0';

                if (!state.InStatement)
                {
                    lineCommand = SqlScanner.LineCommandAt(text, i);
                    backup = null;
                }

                if ((c == '-' && next == '-' && (i + 2 >= n || char.IsWhiteSpace(text[i + 2]))) ||
                    (c == '#' && SqlScanner.IsHashComment(state.InStatement)))
                {
                    tokens.Add(new SqlToken(i, n - i, SqlTokenKind.Comment));
                    break;
                }

                // \G ends a statement, as ';' does (mirrors SqlScanner).
                if (c == '\\' && next == 'G')
                {
                    tokens.Add(new SqlToken(start, 2, SqlTokenKind.Plain));
                    state.InStatement = false;
                    i += 2;
                    continue;
                }

                if (c == '/' && next == '*')
                {
                    state.Mode = SqlLexMode.Block;
                    i += 2;
                }
                else if (c is '\'' or '"' or '`')
                {
                    state.Mode = c == '\'' ? SqlLexMode.Single : c == '"' ? SqlLexMode.Double : SqlLexMode.Backtick;
                    state.InStatement = true;
                    i++;
                }
                else if (backup is not null && c != ';' && !char.IsWhiteSpace(c))
                {
                    do
                        i++;
                    while (i < n && text[i] is not (';' or '\\') && !char.IsWhiteSpace(text[i]));

                    string argument = text[start..i];
                    tokens.Add(new SqlToken(start, i - start, BackupArgumentKind(backup, argument)));

                    if (backup.Length == 0)
                        backup = argument;

                    continue;
                }
                else if (c == '$' && SqlScanner.DollarQuoteAt(text, i) is { } quote)
                {
                    state = new SqlLexState(SqlLexMode.Dollar, quote, InStatement: true);
                    i += quote.Length;
                }
                else if (c is '\\' or '/' && char.IsLetter(next) && string.IsNullOrWhiteSpace(text[..i]))
                {
                    i++;

                    while (i < n && IsWordChar(text[i]))
                        i++;

                    tokens.Add(new SqlToken(start, i - start, SqlTokenKind.Word));
                    state.InStatement = true;
                    continue;
                }
                else if (IsWordChar(c))
                {
                    while (i < n && IsWordChar(text[i]))
                        i++;

                    if (lineCommand && !state.InStatement && text[start..i].Equals("backup", StringComparison.OrdinalIgnoreCase))
                        backup = "";

                    tokens.Add(new SqlToken(start, i - start, SqlTokenKind.Word));
                    state.InStatement = true;
                    continue;
                }
                else
                {
                    tokens.Add(new SqlToken(start, 1, SqlTokenKind.Plain));

                    if (c == ';')
                        state.InStatement = false;
                    else if (!char.IsWhiteSpace(c))
                        state.InStatement = true;

                    i++;
                    continue;
                }
            }

            // A comment or a quoted text is open here. It opened on this line, or it continues from
            // the line before. Its end goes back to code and keeps InStatement: a comment does not
            // change it, and a quoted text already set it.
            SqlTokenKind kind = state.Mode switch
            {
                SqlLexMode.Block => SqlTokenKind.Comment,
                SqlLexMode.Backtick => SqlTokenKind.Identifier,
                _ => SqlTokenKind.String,
            };

            if (state.Mode == SqlLexMode.Dollar)
            {
                string quote = state.DollarQuote!;
                int end = text.IndexOf(quote, i, StringComparison.Ordinal);

                if (end < 0)
                {
                    i = n;
                }
                else
                {
                    i = end + quote.Length;
                    state = state with { Mode = SqlLexMode.Code, DollarQuote = null };
                }
            }
            else if (state.Mode == SqlLexMode.Block)
            {
                int end = text.IndexOf("*/", i, StringComparison.Ordinal);

                if (end < 0)
                {
                    i = n;
                }
                else
                {
                    i = end + 2;
                    state = state with { Mode = SqlLexMode.Code, DollarQuote = null };
                }
            }
            else
            {
                char quote = state.Mode == SqlLexMode.Single ? '\'' : state.Mode == SqlLexMode.Double ? '"' : '`';

                while (i < n)
                {
                    char c = text[i];

                    if (c == '\\' && quote != '`' && i + 1 < n)
                    {
                        i += 2;
                        continue;
                    }

                    if (c == quote)
                    {
                        if (i + 1 < n && text[i + 1] == quote)
                        {
                            i += 2;
                            continue;
                        }

                        i++;
                        state = state with { Mode = SqlLexMode.Code, DollarQuote = null };
                        break;
                    }

                    i++;
                }
            }

            tokens.Add(new SqlToken(start, i - start, kind));
        }

        // The scanner ends the command here, also after an open quote or an open comment.
        if (lineCommand)
            state = default;

        return tokens;
    }

    // The kind of one argument of `backup`. `subcommand` is empty for the first argument. A backup id, a
    // folder or a time is a String, the kind that it also has in quotes. An unknown argument stays
    // Plain.
    private static SqlTokenKind BackupArgumentKind(string subcommand, string argument)
    {
        return subcommand.ToLowerInvariant() switch
        {
            "" when SqlVocabulary.BackupSubcommands.Contains(argument, StringComparer.OrdinalIgnoreCase) => SqlTokenKind.Command,
            "restore" when argument.ToLowerInvariant() is "to" or "at" => SqlTokenKind.Command,
            "incremental" or "chain" or "restore" => SqlTokenKind.String,
            "gc" when argument.ToLowerInvariant() is "preview" or "--dry-run" => SqlTokenKind.Command,
            _ => SqlTokenKind.Plain,
        };
    }

    private static bool IsWordChar(char c) => char.IsLetterOrDigit(c) || c == '_';
}
