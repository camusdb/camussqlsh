/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using RadLine;
using Spectre.Console;

// The colors of SQL text. The prompt, the full-screen editor and the output share them, so a statement
// has the same colors where the user types it and where the shell shows it.
internal static class SqlColors
{
    private static readonly string[] Regexes = [
        @"(?<number>\b\d+(\.\d+)?\b)",
        @"(?<singlequote>'(?:\\'|[^'])*')",
        @"(?<escapedquote>`(?:\\`|[^`])*`)",
        "(?<doublequote>\"(?:\\\\\"|[^\"])*\")"
    ];

    private static readonly string[] CommentRegexes = [
        @"(?<linecomment>--.*$)",
        @"(?<blockcomment>/\*[\s\S]*?(\*/|$))"
    ];

    private static readonly Style KeywordStyle = new(foreground: Color.Blue);
    private static readonly Style CommandStyle = new(foreground: Color.LightSkyBlue1);
    private static readonly Style ConstantStyle = new(foreground: Color.LightPink3);
    private static readonly Style CommentStyle = new(foreground: Color.Grey58);
    private static readonly Style FunctionStyle = new(foreground: Color.Lime);

    // Built at the first use. A script that writes no colored SQL does not pay for the regexes.
    private static readonly Lazy<WordHighlighter> LazyWords = new(BuildWords);

    private static readonly Lazy<SqlHighlighter> LazyLines =
        new(() => new SqlHighlighter(Words, ConstantStyle, ConstantStyle, CommentStyle, CommandStyle));

    // Colors one token at a time.
    internal static WordHighlighter Words => LazyWords.Value;

    // Colors a whole line, with the lines above it as context.
    internal static SqlHighlighter Lines => LazyLines.Value;

    // Colors `function` like a built-in function. The functions of the loaded C# extensions and the
    // inline functions are known only after the connection opens.
    internal static void AddFunction(string function)
    {
        Words.AddWord(function, FunctionStyle);
    }

    // True when the server sends SQL text in the result column `name`: `Create Table`, `create view`
    // and the others of the SHOW CREATE statements, `sql` of SHOW QUERIES and SHOW SLOW QUERIES,
    // `last_sql` of SHOW TRANSACTIONS and `sample_sql` of SHOW STATEMENT STATS. The name decides, not
    // the statement, so a SELECT over such a column has the colors too.
    internal static bool IsSqlColumn(string name)
    {
        return name.StartsWith("create ", StringComparison.OrdinalIgnoreCase) ||
               name.Equals("sql", StringComparison.OrdinalIgnoreCase) ||
               name.EndsWith("_sql", StringComparison.OrdinalIgnoreCase);
    }

    private static WordHighlighter BuildWords()
    {
        WordHighlighter words = new();

        foreach (string keyword in SqlVocabulary.Keywords)
            words.AddWord(keyword, KeywordStyle);

        foreach (string function in SqlVocabulary.Functions)
            words.AddWord(function, FunctionStyle);

        foreach (string command in SqlVocabulary.Commands)
            words.AddWord(command, CommandStyle);

        foreach (string command in SqlVocabulary.SlashCommands)
            words.AddWord(command, CommandStyle);

        foreach (string constant in SqlVocabulary.Constants)
            words.AddWord(constant, ConstantStyle);

        foreach (string regex in CommentRegexes)
            words.AddRegex(regex, CommentStyle);

        foreach (string regex in Regexes)
            words.AddRegex(regex, ConstantStyle);

        return words;
    }
}
