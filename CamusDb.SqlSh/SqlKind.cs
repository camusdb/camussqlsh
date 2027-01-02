/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Text;
using System.Text.RegularExpressions;

/// <summary>
/// Decides what a statement is and where it has to run, plus the connection-string edits
/// those decisions need. Nothing here writes to the console or holds a connection, so the
/// line-editor shell and the full-screen mode classify a statement the same way.
///
/// The shell's classes pull these in with <c>using static SqlKind;</c>, so their call sites
/// read exactly as they did when these were local functions of Program.cs.
/// </summary>
internal static class SqlKind
{
    // Recognizes `use <database>`, with the name bare, `backticked`, or "quoted". A backtick-quoted
    // name is how a database whose name is a keyword or carries spaces is written, and doubled
    // backticks inside it are a literal one. The name can select a schema edition, as in shop@v2. The
    // edition goes inside the quotes or after them: `order details@v2` and `order details`@v2 are the same.
    internal static bool IsUseDatabase(string sql, out string database)
    {
        Match match = Regex.Match(
            sql.Trim(),
            """^use\s+(?:(?:`(?<name>(?:``|[^`])+)`|"(?<name>[^"]+)")(?<edition>@\w+)?|(?<name>[^\s;`"]+))\s*;?$""",
            RegexOptions.IgnoreCase);
    
        database = match.Success ? match.Groups["name"].Value.Replace("``", "`") + match.Groups["edition"].Value : string.Empty;
        return match.Success && database.Length > 0;
    }

    internal static IEnumerable<(string Sql, bool Vertical)> EscapeStringIntoLines(string input)
    {
        SqlScanner scanner = new();
    
        foreach (SqlStatement statement in scanner.Feed(input))
            yield return (statement.Sql, statement.Vertical);
    
        foreach (SqlStatement statement in scanner.Flush())
            yield return (statement.Sql, statement.Vertical);
    }

    internal static char FoldSmartQuote(char c) => c switch
    {
        // Single curly quotes and low-9 variants -> '
        '‘' or '’' or '‚' or '‛' => '\'',
        // Double curly quotes and low-9 variants -> "
        '“' or '”' or '„' or '‟' => '"',
        _ => c,
    };

    // Folds curly quotes into statement text, but only outside string literals: a ’ that is
    // genuinely part of a value must reach the server unchanged, and folding it silently
    // corrupts the data being written (see SmartQuoteFolder).
    internal static string NormalizeSmartQuotes(string input)
    {
        return new SmartQuoteFolder().Fold(input);
    }

    /// <summary>
    /// Folds Unicode curly quotes to the straight delimiters the parser knows, without touching
    /// anything inside a string literal. A string opened by a folded curly is also closed by one
    /// — pasted text like <c>‘bob’</c> carries smart quotes on both sides — while a string opened
    /// by a straight quote treats a curly as data and preserves it.
    /// Instances carry quote state across calls so a script folded line by line keeps multi-line
    /// literals intact; a fresh instance is right for a single self-contained statement. State
    /// survives an unterminated string by design while a script streams in; call <see cref="Reset"/>
    /// when a statement is abandoned so a dangling quote can't stick to later statements.
    /// The text of a <c>$$ … $$</c> dollar quote, the C# body of CREATE FUNCTION, is never folded:
    /// a curly quote there is part of a C# string, and the quotes in it do not open SQL strings.
    /// Comments are not folded either, and a quote or a <c>$$</c> in a comment opens nothing. The
    /// comment rules are SqlScanner's, which drops the comments before a statement runs.
    /// </summary>
    internal sealed class SmartQuoteFolder
    {
        private char inside;           // the straight delimiter of the string we're in, if any
        private bool openedByFold;     // that string was entered through a folded curly quote
        private string? dollarQuote;   // the $$ or $tag$ quote of the dollar-quoted text we're in
        private bool inBlockComment;   // a /* … */ comment, which can span lines
        private bool inStatement;      // a token other than white space and comments since the last ';' or \G
        private bool inLineCommand;    // a shell command such as \plan, which ends at the line break

        internal void Reset()
        {
            inside = '\0';
            openedByFold = false;
            dollarQuote = null;
            inBlockComment = false;
            inStatement = false;
            inLineCommand = false;
        }

        internal string Fold(string input)
        {
            StringBuilder? sb = null;

            // A script is folded one line at a time, with no line break, so a shell command on the last
            // line ended before this call (mirrors SqlScanner).
            if (inLineCommand)
                Reset();

            // A -- or # comment ends at a line break, or at the end of the input: callers fold one
            // line, or one whole entry of the prompt, at a time.
            bool inLineComment = false;

            for (int i = 0; i < input.Length; i++)
            {
                char c = input[i];
                char next = i + 1 < input.Length ? input[i + 1] : '\0';

                // The line break ends a shell command, also after a comment or an open quote on its line
                // (mirrors SqlScanner).
                if (c == '\n' && inLineCommand)
                {
                    sb?.Append(c);
                    inLineComment = false;
                    Reset();
                    continue;
                }

                if (inLineComment)
                {
                    sb?.Append(c);
                    inLineComment = c != '\n';
                    continue;
                }

                if (inBlockComment)
                {
                    sb?.Append(c);

                    if (c == '*' && next == '/')
                    {
                        sb?.Append(next);
                        i++;
                        inBlockComment = false;
                    }

                    continue;
                }

                // Dollar-quoted text is raw up to the quote that opened it (mirrors SqlScanner).
                if (dollarQuote is not null)
                {
                    if (c == '$' && string.CompareOrdinal(input, i, dollarQuote, 0, dollarQuote.Length) == 0)
                    {
                        sb?.Append(dollarQuote);
                        i += dollarQuote.Length - 1;
                        dollarQuote = null;
                        continue;
                    }

                    sb?.Append(c);
                    continue;
                }

                // The comment openers of SqlScanner: -- before white space or the end of the text,
                // a # before the first token of a statement, and /*.
                if (inside == '\0' &&
                    ((c == '-' && next == '-' && (i + 2 >= input.Length || char.IsWhiteSpace(input[i + 2]))) ||
                     (c == '#' && SqlScanner.IsHashComment(inStatement))))
                {
                    sb?.Append(c);
                    inLineComment = true;
                    continue;
                }

                if (inside == '\0' && c == '/' && next == '*')
                {
                    sb?.Append(c);
                    sb?.Append(next);
                    i++;
                    inBlockComment = true;
                    continue;
                }

                if (inside == '\0' && c == '$' && SqlScanner.DollarQuoteAt(input, i) is { } quote)
                {
                    sb?.Append(quote);
                    i += quote.Length - 1;
                    dollarQuote = quote;
                    inStatement = true;
                    continue;
                }

                if (inside == '\0' && !inStatement && SqlScanner.LineCommandAt(input, i))
                    inLineCommand = true;

                // \G ends a statement, as ';' does (mirrors SqlScanner).
                if (inside == '\0' && c == '\\' && next == 'G')
                {
                    sb?.Append(c);
                    sb?.Append(next);
                    i++;
                    inStatement = false;
                    inLineCommand = false;
                    continue;
                }

                if (inside != '\0')
                {
                    // A backslash escapes the next character inside a string literal, but a
                    // backtick-quoted identifier has no escapes (mirrors SqlScanner).
                    if (c == '\\' && inside != '`' && i + 1 < input.Length)
                    {
                        if (sb is not null)
                        {
                            sb.Append(c);
                            sb.Append(input[i + 1]);
                        }

                        i++;
                        continue;
                    }

                    if (c == inside)
                    {
                        // A doubled delimiter is a literal one: the string stays open, and so
                        // does the memory that it was opened by a folded curly.
                        bool doubled = i + 1 < input.Length && input[i + 1] == inside;

                        if (sb is not null)
                            sb.Append(c);

                        if (doubled)
                        {
                            if (sb is not null)
                                sb.Append(input[i + 1]);

                            i++;
                            continue;
                        }

                        inside = '\0';
                        openedByFold = false;
                        continue;
                    }

                    // A curly sibling closes a string that was opened by folding — pasted ‘…’
                    // pairs carry smart quotes on both sides — and is folded on the way out.
                    // In a straight-quoted string a curly is just data and is preserved.
                    if (openedByFold && FoldSmartQuote(c) == inside)
                    {
                        if (sb is not null)
                            sb.Append(inside);

                        inside = '\0';
                        openedByFold = false;
                        continue;
                    }

                    if (sb is not null)
                        sb.Append(c);

                    continue;
                }

                char folded = FoldSmartQuote(c);

                if (folded == ';')
                {
                    inStatement = false;
                    inLineCommand = false;
                }
                else if (!char.IsWhiteSpace(folded))
                    inStatement = true;

                if (folded is '\'' or '"' or '`')
                {
                    inside = folded;
                    openedByFold = folded != c;
                }

                if (folded != c)
                {
                    sb ??= new StringBuilder(input, 0, i, input.Length);
                    sb.Append(folded);
                }
                else
                {
                    sb?.Append(c);
                }
            }

            return sb?.ToString() ?? input;
        }
    }

    // True for the shell's `backup …` family, with everything after the verb handed back as arguments.
    internal static bool IsBackupCommand(string sql, out string arguments)
    {
        arguments = "";
    
        string trimmedSql = sql.Trim().TrimEnd(';').Trim();
    
        if (!trimmedSql.StartsWith("backup", StringComparison.InvariantCultureIgnoreCase))
            return false;
    
        // Only the bare verb or the verb followed by a separator — never a table named `backups`.
        if (trimmedSql.Length > 6 && !char.IsWhiteSpace(trimmedSql[6]))
            return false;
    
        arguments = trimmedSql.Length > 6 ? trimmedSql[6..].Trim() : "";
        return true;
    }

    // The shell's `\plan [flow|table]` (or `/plan`) command, which picks how EXPLAIN shows a plan.
    // `arguments` is the text after the command, empty when there is none.
    internal static bool IsPlanViewCommand(string sql, out string arguments)
    {
        return IsSlashCommand(sql, "plan", out arguments);
    }

    // The shell's `\export <format> [to <file>] <query>` (or `/export`) command, which writes the rows
    // of a query to a file. `arguments` is the text after the command, empty when there is none.
    internal static bool IsExportCommand(string sql, out string arguments)
    {
        return IsSlashCommand(sql, "export", out arguments);
    }

    // The shell's `\stats` (or `/stats`) command, which shows the disk, the CPU and the memory of each node
    // of the connection. `arguments` is the text after the command, empty when there is none.
    internal static bool IsNodeStatsCommand(string sql, out string arguments)
    {
        return IsSlashCommand(sql, "stats", out arguments);
    }

    // The shell's psql-style `\d` family (or `/d`): `\d` lists the relations, `\d <name>` describes one,
    // and `\dt`, `\dv`, `\dm`, `\ds` and `\di` list the tables, views, materialized views, sequences and
    // indexes. The letters combine, as in `\dtv`. A `+` after the letters, as in `\d+ robots`, adds the
    // comments and the view definitions. The pattern takes `*` and `?` wildcards. The letters are
    // case-sensitive, as in psql.
    internal static bool IsDescribeCommand(string sql, out DescribeRequest request)
    {
        request = default;

        Match match = Regex.Match(
            sql.Trim().TrimEnd(';').Trim(),
            """^[\\/]d(?<kinds>[tvmsi]*)(?<verbose>\+?)(?:\s+(?<pattern>\S.*))?$""");

        if (!match.Success)
            return false;

        RelationKinds kinds = RelationKinds.None;

        foreach (char letter in match.Groups["kinds"].Value)
        {
            kinds |= letter switch
            {
                't' => RelationKinds.Tables,
                'v' => RelationKinds.Views,
                'm' => RelationKinds.MaterializedViews,
                's' => RelationKinds.Sequences,
                _ => RelationKinds.Indexes,
            };
        }

        string? pattern = match.Groups["pattern"].Success ? match.Groups["pattern"].Value.Trim() : null;

        request = new DescribeRequest(kinds, match.Groups["verbose"].Value.Length > 0, pattern);
        return true;
    }

    // The psql-style `\df [pattern]` (or `/df`), which lists the inline functions of the current
    // database from SHOW FUNCTIONS. `\df+` adds the compile state and the source of each function.
    internal static bool IsDescribeFunctionsCommand(string sql, out bool verbose, out string? pattern)
    {
        return IsDescribeListCommand(sql, "df", out verbose, out pattern);
    }

    // `\dp [pattern]` (or `/dp`), which lists the procedures that CALL can run in the current database,
    // from SHOW PROCEDURES. `\dp+` adds the compile state and the source of each inline procedure. In
    // psql, `\dp` lists the privileges of the tables.
    internal static bool IsDescribeProceduresCommand(string sql, out bool verbose, out string? pattern)
    {
        return IsDescribeListCommand(sql, "dp", out verbose, out pattern);
    }

    // `\de [pattern]` (or `/de`), which lists the schema editions of the current database, from SHOW
    // EDITIONS. `\de+` adds the times of use and the changes of the live migration. In psql, `\de` lists
    // the foreign tables.
    internal static bool IsDescribeEditionsCommand(string sql, out bool verbose, out string? pattern)
    {
        return IsDescribeListCommand(sql, "de", out verbose, out pattern);
    }

    // `name` is a regular expression for the name of the command.
    private static bool IsDescribeListCommand(string sql, string name, out bool verbose, out string? pattern)
    {
        Match match = Regex.Match(
            sql.Trim().TrimEnd(';').Trim(),
            $"""^[\\/]{name}(?<verbose>\+?)(?:\s+(?<pattern>\S.*))?$""");

        verbose = match.Success && match.Groups["verbose"].Value.Length > 0;
        pattern = match.Success && match.Groups["pattern"].Success ? match.Groups["pattern"].Value.Trim() : null;

        return match.Success;
    }

    // The psql-style `\l [pattern]` and `\list [pattern]` (or `/l` and `/list`), which list the databases from
    // SHOW DATABASES. `\l+` and `\list+` add the parent, the aliases and the comment of each database.
    internal static bool IsListDatabasesCommand(string sql, out bool verbose, out string? pattern)
    {
        return IsDescribeListCommand(sql, "l(?:ist)?", out verbose, out pattern);
    }

    // A shell command that starts with a backslash, the psql way, or with a slash, the way other
    // clients spell it: `\plan` and `/plan` are the same command. `arguments` is the text after the
    // name, empty when there is none.
    private static bool IsSlashCommand(string sql, string name, out string arguments)
    {
        arguments = "";

        string trimmedSql = sql.Trim().TrimEnd(';').Trim();
        int length = name.Length + 1;

        if (trimmedSql.Length < length || (trimmedSql[0] != '\\' && trimmedSql[0] != '/'))
            return false;

        if (!trimmedSql.AsSpan(1, name.Length).Equals(name, StringComparison.InvariantCultureIgnoreCase))
            return false;

        if (trimmedSql.Length > length && !char.IsWhiteSpace(trimmedSql[length]))
            return false;

        arguments = trimmedSql.Length > length ? trimmedSql[length..].Trim() : "";
        return true;
    }

    // Splits the arguments of `\export` into the format word, the optional file and the query. The file
    // may be 'quoted' or "quoted" when its name holds a space. No SQL statement starts with `to`, so
    // the word cannot be part of the query.
    internal static bool TryParseExportArguments(string arguments, out string format, out string? path, out string query)
    {
        Match match = Regex.Match(
            arguments,
            """^(?<format>\w+)\s+(?:to\s+(?:'(?<path>[^']+)'|"(?<path>[^"]+)"|(?<path>\S+))\s+)?(?<query>\S.*)$""",
            RegexOptions.IgnoreCase | RegexOptions.Singleline);

        format = match.Success ? match.Groups["format"].Value : "";
        path = match.Success && match.Groups["path"].Success ? match.Groups["path"].Value : null;
        query = match.Success ? match.Groups["query"].Value : "";

        // `to <file>` with no query after it is a usage mistake, not a query that starts with `to`.
        return match.Success && !StartsWithWords(query, "to");
    }

    // The file name that `\export` suggests: the first table after FROM, or "export" when the query has
    // none, then the date and time, so a second export of the same table does not replace the first.
    // A character that a file name cannot hold becomes '_'.
    internal static string SuggestExportFileName(string query, string extension, DateTime now)
    {
        Match match = Regex.Match(
            query,
            """\bfrom\s+(?:`(?<name>[^`]+)`|"(?<name>[^"]+)"|(?<name>[\w.]+))""",
            RegexOptions.IgnoreCase);

        string name = match.Success ? match.Groups["name"].Value : "export";
        char[] invalid = Path.GetInvalidFileNameChars();

        name = string.Concat(name.Select(c => invalid.Contains(c) || char.IsWhiteSpace(c) ? '_' : c));

        return $"{name}-{now:yyyyMMdd-HHmmss}.{extension}";
    }

    // EXPLAIN in each of its forms: plain, (LOGICAL), (PHYSICAL) and (ANALYZE).
    internal static bool IsExplain(string sql)
    {
        return StartsWithWords(sql, "explain");
    }

    // BEGIN and START TRANSACTION, with or without modes. The words are matched as words, so a
    // statement such as `startup …` is not a BEGIN. BeginStatement reads the modes, and gives an error
    // for a START that TRANSACTION does not follow. BEGIN EDITION opens no transaction.
    internal static bool IsBeginTx(string sql)
    {
        return (StartsWithWords(sql, "begin") && !IsBeginEdition(sql)) || StartsWithWords(sql, "start");
    }

    // BEGIN EDITION '<name>' [WITH (DEADLINE = '<duration>')], the first schema statement of an edition
    // block. It runs inside the transaction that a BEGIN before it opened, and the server publishes the
    // edition at the COMMIT. EDITION is a plain identifier to the parser, so the prefix is matched by
    // words. Taken as a BEGIN, the statement did not reach the server, and the statements after it
    // changed the schema with no edition to keep the old names.
    internal static bool IsBeginEdition(string sql)
    {
        return StartsWithWords(sql, "begin", "edition");
    }

    private static readonly Regex EditionLifecycle = new(
        """^\s*alter\s+database\s+(?:`(?:``|[^`])+`|[^\s`;]+)\s+(?:complete|rollback|alter)\s+edition\b""",
        RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);

    // ALTER DATABASE <db> COMPLETE EDITION, ROLLBACK EDITION and ALTER EDITION … SET (DEADLINE = …). They
    // name their database, so they run as database DDL (see IsDatabaseDDL). Unlike the other database DDL,
    // each one changes which relation names a request with no edition finds.
    internal static bool IsEditionLifecycle(string sql)
    {
        return EditionLifecycle.IsMatch(sql);
    }

    // The seconds that the shell waits for a statement.
    internal const int StatementTimeoutSeconds = 60;

    // The seconds for a statement whose time grows with the size of a table.
    internal const int LongStatementTimeoutSeconds = 3600;

    // The time limit of a statement. Three kinds of statement get the long one:
    // - ALTER TABLE … USING in an edition block, which computes the new column of each stored row;
    // - COMPLETE EDITION and ROLLBACK EDITION, which return after their last step. A REST call that ends
    //   early stops the job in the middle;
    // - ANALYZE, which reads the whole table.
    // A USING that is not the clause, for example in a string, only makes the limit longer.
    internal static int TimeoutSeconds(string sql)
    {
        bool scansTable =
            StartsWithWords(sql, "analyze") ||
            IsEditionLifecycle(sql) ||
            (StartsWithWords(sql, "alter", "table") && Regex.IsMatch(sql, @"\busing\b", RegexOptions.IgnoreCase));

        return scansTable ? LongStatementTimeoutSeconds : StatementTimeoutSeconds;
    }

    internal static bool IsCommitTx(string sql)
    {
        string trimmedSql = sql.Trim();
    
        return trimmedSql.StartsWith("commit", StringComparison.InvariantCultureIgnoreCase);
    }

    internal static bool IsRollbackTx(string sql)
    {
        string trimmedSql = sql.Trim();
    
        return trimmedSql.StartsWith("rollback", StringComparison.InvariantCultureIgnoreCase);
    }

    // The first word may be followed by any whitespace, so a SELECT on its own line is a query too.
    // A statement that opens with a parenthesis is a set operation over parenthesized operands,
    // (SELECT …) UNION (SELECT …), the only statement the grammar lets start that way. A leading
    // WITH clause is skipped: WITH s AS (…) SELECT … is a query, and WITH s AS (…) UPDATE … is not.
    internal static bool IsQueryable(string sql)
    {
        string statement = SqlLeadingWith.Skip(sql);

        return statement.StartsWith('(') ||
               StartsWithWords(statement, "select") ||
               StartsWithWords(statement, "explain") ||
               StartsWithWords(statement, "analyze") ||
               StartsWithWords(statement, "show") ||
               StartsWithWords(statement, "desc") ||
               StartsWithWords(statement, "describe");
    }

    // Every INSERT, UPSERT, UPDATE and DELETE goes through a reader, so a RETURNING list can show its
    // rows. ExecuteNonQueryAsync would ask the server to drop them and keep only the count. The
    // server decides the shape of the result: a reader with columns for a RETURNING list, and a reader
    // with no columns for any other write. Thus the shell does not look for the RETURNING keyword
    // itself, and a `returning` inside a string, a comment or a backtick-quoted name cannot confuse it.
    // UPSERT INTO is an INSERT with an implied ON CONFLICT clause, and it takes the same RETURNING
    // list. A leading WITH clause is skipped, because the server runs the write after it.
    internal static bool IsReturningWrite(string sql)
    {
        string statement = SqlLeadingWith.Skip(sql);

        return StartsWithWords(statement, "insert") ||
               StartsWithWords(statement, "upsert") ||
               StartsWithWords(statement, "update") ||
               StartsWithWords(statement, "delete");
    }

    // Collapses a statement onto one line for display, clipping anything past `max` characters.
    internal static string Abbreviate(string sql, int max = 90)
    {
        string oneLine = Regex.Replace(sql.Trim(), @"\s+", " ");
    
        return oneLine.Length <= max ? oneLine : oneLine[..(max - 1)] + "…";
    }

    internal static bool HasDatabase(string connectionString)
    {
        return !string.IsNullOrWhiteSpace(GetConnValue(connectionString, "Database"));
    }

    internal static bool IsSystemLevelQuery(string sql)
    {
        string trimmedSql = sql.Trim();
    
        return trimmedSql.StartsWith("show databases", StringComparison.InvariantCultureIgnoreCase) ||
               trimmedSql.StartsWith("show orphan databases", StringComparison.InvariantCultureIgnoreCase) ||
               trimmedSql.StartsWith("show branches from ", StringComparison.InvariantCultureIgnoreCase) ||
               trimmedSql.StartsWith("show ancestors from ", StringComparison.InvariantCultureIgnoreCase) ||
               trimmedSql.StartsWith("show grants", StringComparison.InvariantCultureIgnoreCase) ||
               trimmedSql.StartsWith("show engine stats", StringComparison.InvariantCultureIgnoreCase) ||
               trimmedSql.StartsWith("show variables", StringComparison.InvariantCultureIgnoreCase) ||
               // The node's slow-query ring. Like SHOW ENGINE STATS it reports the node that answered
               // and reads from no database, so it runs on the endpoint connection. SLOW and QUERIES
               // are plain identifiers to the parser rather than keywords, so the whole three-word
               // prefix is matched by words: the single-space StartsWith spelling would miss
               // `SHOW  SLOW QUERIES` and send it down the needs-a-database path.
               StartsWithWords(trimmedSql, "show", "slow", "queries") ||
               // The node's per-statement counters. Each row names its database, but the statement reads
               // none. STATEMENT and STATS are plain identifiers to the parser.
               StartsWithWords(trimmedSql, "show", "statement", "stats") ||
               // The old names of renamed databases, which are in the registry of the server. SHOW DATABASE
               // alone describes the current database, so ALIASES decides.
               StartsWithWords(trimmedSql, "show", "database", "aliases") ||
               // SHOW TABLES FROM <db> and IN <db> name their own database. SHOW TABLES alone lists the
               // current one.
               StartsWithWords(trimmedSql, "show", "tables", "from") ||
               StartsWithWords(trimmedSql, "show", "tables", "in") ||
               // The statements and client connections this node, or every node of the cluster, serves
               // now. They read the node's own activity lists, not a database, so they run on the
               // endpoint connection. QUERIES and CONNECTIONS are plain identifiers to the parser, so
               // the prefixes are matched by words. SHOW CLUSTER SETTINGS below shares the CLUSTER word
               // but not the noun, so the three forms cannot match each other.
               StartsWithWords(trimmedSql, "show", "queries") ||
               StartsWithWords(trimmedSql, "show", "cluster", "queries") ||
               StartsWithWords(trimmedSql, "show", "connections") ||
               StartsWithWords(trimmedSql, "show", "cluster", "connections") ||
               // The open explicit transactions of this node, or of every node. They read the host's
               // transaction list, not a database, so they run on the endpoint connection, outside the
               // shell's own open transaction. TRANSACTIONS is a plain identifier to the parser.
               StartsWithWords(trimmedSql, "show", "transactions") ||
               StartsWithWords(trimmedSql, "show", "cluster", "transactions") ||
               // The cluster-wide settings overlay: like SHOW VARIABLES it is read from no database, so
               // it runs on the endpoint connection and answers in a session that never ran `use`.
               StartsWithWords(trimmedSql, "show", "cluster", "settings") ||
               // The auth catalog's account list. It reads the shared auth keyspace rather than any
               // database, so it runs on the endpoint connection, exactly as SHOW GRANTS does. USERS is
               // a plain identifier to the parser rather than a keyword, so the two-word prefix is
               // matched by words: the single-space StartsWith spelling would miss `SHOW  USERS`.
               StartsWithWords(trimmedSql, "show", "users") ||
               // The C# extension assemblies this node loaded at startup. It needs no database, so it
               // also runs in a session with no current database. With one, it reads that database too:
               // see ReadsCurrentDatabase. EXTENSIONS is a plain identifier to the parser, so the prefix
               // is matched by words.
               StartsWithWords(trimmedSql, "show", "extensions") ||
               // The Raft partitions as this node sees them. The statement reads only the node's
               // in-memory Raft state, opens no database and runs in no transaction, so it runs on the
               // endpoint connection. PARTITIONS is a plain identifier to the parser, so the prefix is
               // matched by words.
               StartsWithWords(trimmedSql, "show", "partitions") ||
               // The nodes of the cluster, from the committed Raft roster that the node holds in memory.
               // Like SHOW PARTITIONS it opens no database. MEMBERS is a plain identifier to the parser.
               StartsWithWords(trimmedSql, "show", "cluster", "members");
    }

    // A system-level query that also reads the database of the request, when the request names one.
    // SHOW EXTENSIONS lists the extensions that this node loaded, each one `available`. With a database,
    // the server marks the build that the database installed as `installed`, and adds a `missing` row
    // for each build that the database installed and this node does not load. Sent with no database,
    // each row said `available`, and a missing build never showed.
    // SHOW GRANTS FOR PUBLIC lists what every user may execute in the database of the request. Sent with
    // no database, the server refuses it. The other forms of SHOW GRANTS read no database.
    internal static bool ReadsCurrentDatabase(string sql)
    {
        return StartsWithWords(sql.Trim(), "show", "extensions") ||
               StartsWithWords(sql, "show", "grants", "for", "public") ||
               StartsWithWords(sql, "show", "grants", "for", "`public`");
    }

    // Whether a query goes on a connection with no database: a system-level query, except one that
    // reads the current database when the session has one.
    internal static bool RunsWithoutDatabase(string sql, string connectionString)
    {
        return IsSystemLevelQuery(sql) && !(ReadsCurrentDatabase(sql) && HasDatabase(connectionString));
    }

    // User and grant administration is server-level: like database DDL, these statements name their
    // target inside the SQL, touch only the shared auth catalog, and return no database descriptor —
    // so they run on a database-less connection and need no current database.
    internal static bool IsUserAdmin(string sql)
    {
        string trimmedSql = sql.Trim();
    
        return trimmedSql.StartsWith("create user ", StringComparison.InvariantCultureIgnoreCase) ||
               trimmedSql.StartsWith("alter user ", StringComparison.InvariantCultureIgnoreCase) ||
               trimmedSql.StartsWith("drop user ", StringComparison.InvariantCultureIgnoreCase) ||
               trimmedSql.StartsWith("grant ", StringComparison.InvariantCultureIgnoreCase) ||
               trimmedSql.StartsWith("revoke ", StringComparison.InvariantCultureIgnoreCase) ||
               // The two flushes act on that same server-level auth keyspace and on this node's own
               // caches. They name no database and return no descriptor, so they run on a
               // database-less connection. FLUSH and SESSIONS are plain identifiers to the parser
               // rather than keywords, so both prefixes are matched by words.
               StartsWithWords(trimmedSql, "flush", "privileges") ||
               StartsWithWords(trimmedSql, "flush", "sessions");
    }

    // GRANT and REVOKE EXECUTE ON EXTENSION, FUNCTION or PROCEDURE. They are the only grants that use the
    // current database and the open transaction: a name with no database is in the current one, and a
    // change for PUBLIC commits or rolls back with the transaction, as CREATE FUNCTION does.
    //
    // The scope decides, not the privilege: the server takes a list (EXECUTE, EXECUTE is one EXECUTE), so the
    // words up to ON are skipped. A list that the server refuses on a function is refused in the database too.
    internal static bool IsRoutineGrant(string sql)
    {
        int position = 0;

        if (NextWord(sql, ref position, out _) is not ("grant" or "revoke"))
            return false;

        // A privilege list is a few words. The bound keeps a long statement from being read to its end.
        for (int words = 0; words < 16; words++)
        {
            string? word = NextWord(sql, ref position, out _);

            if (word is null)
                return false;

            if (word == "on")
                return NextWord(sql, ref position, out bool spaced) is "extension" or "function" or "procedure" && spaced;
        }

        return false;
    }

    // The next word at or after `position`, in lower case: a run of letters, digits and underscores, after any
    // whitespace and commas. Null at any other character, at a comment or a quote too, and at the end.
    // `spaced` is true when whitespace follows the word, so the database in `ON function.*` is not a kind.
    private static string? NextWord(string sql, ref int position, out bool spaced)
    {
        spaced = false;

        while (position < sql.Length && (char.IsWhiteSpace(sql[position]) || sql[position] == ','))
            position++;

        int start = position;

        while (position < sql.Length && (char.IsLetterOrDigit(sql[position]) || sql[position] == '_'))
            position++;

        if (position == start)
            return null;

        spaced = position < sql.Length && char.IsWhiteSpace(sql[position]);
        return sql[start..position].ToLowerInvariant();
    }

    // Whether a statement goes on a connection with no database, outside the open transaction: a
    // server-level statement, except a grant on a function when the session has a database. With no
    // database, such a grant can still name its own: GRANT EXECUTE ON FUNCTION shop.f TO app.
    //
    // In an open transaction, only a cancel, a kill or a flush goes there (RunsBesideTransaction). Every
    // other server-level statement goes with the transaction, so the server sees it. The server refuses
    // the statement with CADB0538, because it commits at once and a later ROLLBACK cannot undo it. Sent
    // with no transaction, it ran, and BEGIN; DROP DATABASE x; ROLLBACK dropped x.
    internal static bool RunsOnEndpoint(string sql, string connectionString, bool inTransaction = false)
    {
        if (!IsServerLevelDDL(sql) || (IsRoutineGrant(sql) && HasDatabase(connectionString)))
            return false;

        return !inTransaction || RunsBesideTransaction(sql);
    }

    // CANCEL QUERY, KILL TRANSACTION, FLUSH PRIVILEGES and FLUSH SESSIONS. The server runs them beside an
    // open transaction: they change no data that a ROLLBACK could restore, and a user can need to cancel a
    // statement or end a transaction while a transaction is open.
    internal static bool RunsBesideTransaction(string sql)
    {
        return IsCancelQuery(sql) || IsKillTransaction(sql) ||
               StartsWithWords(sql, "flush", "privileges") || StartsWithWords(sql, "flush", "sessions");
    }

    // Everything the server dispatches before opening a database — database lifecycle DDL, user and
    // grant administration, runtime cluster settings, plus CANCEL QUERY and KILL TRANSACTION.
    internal static bool IsServerLevelDDL(string sql)
    {
        return IsDatabaseDDL(sql) || IsUserAdmin(sql) || IsClusterSettingsAdmin(sql) || IsCancelQuery(sql) ||
               IsKillTransaction(sql);
    }

    // KILL TRANSACTION '<transaction_id>' rolls back an open transaction on this node, or forwards the
    // kill to the node the id names. Like CANCEL QUERY it names no database, opens no transaction and
    // returns no rows, so it runs on a database-less connection, outside the shell's open transaction.
    // KILL is a plain identifier to the parser, so the prefix is matched by words.
    internal static bool IsKillTransaction(string sql)
    {
        return StartsWithWords(sql, "kill", "transaction");
    }

    // CANCEL QUERY '<query_id>' stops a statement on this node's running-statement list, or forwards
    // the cancel to the node the id names. It names no database, opens no transaction and returns no
    // rows, so it runs on a database-less connection, outside the shell's open transaction. CANCEL
    // and QUERY are plain identifiers to the parser, so the prefix is matched by words.
    internal static bool IsCancelQuery(string sql)
    {
        return StartsWithWords(sql, "cancel", "query");
    }

    // Runtime cluster settings are server-level for the same reasons user administration is: the key is
    // named inside the SQL, the change lands in the shared settings keyspace (replicated through the
    // settings log in cluster mode), and the statement returns no database descriptor — so it runs on a
    // database-less connection and needs no current database.
    //
    // CLUSTER and SETTING are plain identifiers to the parser rather than keywords, so the whole
    // three-word prefix is matched here instead of a single verb: SET alone is also how SET TRANSACTION
    // starts, and that one is database-scoped.
    internal static bool IsClusterSettingsAdmin(string sql)
    {
        return StartsWithWords(sql, "set", "cluster", "setting") ||
               StartsWithWords(sql, "reset", "cluster", "setting");
    }

    // True when `sql` opens with exactly these words in order, separated by any run of whitespace. The
    // prefixes it matches are three words long and typed by hand at a prompt, where the single-space
    // StartsWith spelling used for the older statements would quietly miss `SET  CLUSTER SETTING` and
    // send it down the needs-a-database path. Each word must end at a boundary, so `SET` does not match
    // the head of `SETTINGS`, and the last word may end the statement (`SHOW CLUSTER SETTINGS`) or be
    // followed by more of it (the key after `SETTING`).
    internal static bool StartsWithWords(string sql, params string[] words)
    {
        string trimmedSql = sql.TrimStart();
        int position = 0;
    
        foreach (string word in words)
        {
            if (string.Compare(trimmedSql, position, word, 0, word.Length, StringComparison.InvariantCultureIgnoreCase) != 0)
                return false;
    
            position += word.Length;
    
            if (position < trimmedSql.Length && !char.IsWhiteSpace(trimmedSql[position]) && trimmedSql[position] != ';')
                return false;
    
            while (position < trimmedSql.Length && char.IsWhiteSpace(trimmedSql[position]))
                position++;
        }
    
        return true;
    }

    // Statements the server dispatches before opening a database (StatementScope.IsDatabaseScopedMutation):
    // they name their target inside the SQL, so they must run on a database-less connection rather than
    // being rejected for having no current database. A rename has two accepted spellings —
    // RENAME DATABASE a TO b and ALTER DATABASE a RENAME TO b — and only COMMENT ON DATABASE is
    // database-scoped; COMMENT ON TABLE/COLUMN still needs a current database.
    internal static bool IsDatabaseDDL(string sql)
    {
        string trimmedSql = sql.Trim();
    
        return trimmedSql.StartsWith("create database ", StringComparison.InvariantCultureIgnoreCase) ||
               trimmedSql.StartsWith("drop database ", StringComparison.InvariantCultureIgnoreCase) ||
               trimmedSql.StartsWith("rename database ", StringComparison.InvariantCultureIgnoreCase) ||
               trimmedSql.StartsWith("alter database ", StringComparison.InvariantCultureIgnoreCase) ||
               trimmedSql.StartsWith("comment on database ", StringComparison.InvariantCultureIgnoreCase);
    }

    // Index DDL: what it changes is the set of index names on one table, not the set of relations.
    // The completion cache tells the two apart, because an index list is fetched per table and a
    // CREATE INDEX must not cost a reload of every relation name in the database.
    internal static bool ChangesIndexSet(string sql)
    {
        string trimmedSql = sql.TrimStart();

        return trimmedSql.StartsWith("create index ", StringComparison.InvariantCultureIgnoreCase) ||
               // CREATE UNIQUE INDEX is the same statement with a constraint on the key, and it is
               // spelled out because UNIQUE sits between the verb and the noun.
               trimmedSql.StartsWith("create unique index ", StringComparison.InvariantCultureIgnoreCase) ||
               // CREATE INVERTED INDEX is the CockroachDB spelling of a GIN index over a jsonb column.
               StartsWithWords(trimmedSql, "create", "inverted", "index") ||
               // DROP INDEX <index> ON <table>, DROP INDEX <table>.<index>, and both with IF EXISTS.
               // The ALTER TABLE … DROP INDEX form is covered by the ALTER TABLE prefix below.
               trimmedSql.StartsWith("drop index ", StringComparison.InvariantCultureIgnoreCase) ||
               // ALTER TABLE also adds, drops and renames keys, and a rename moves a name the
               // completion cache holds. ADD and DROP CONSTRAINT of a foreign key also create and
               // drop the constraint's own ~fk_ index on the child. The whole verb is taken rather
               // than each of its forms.
               trimmedSql.StartsWith("alter table ", StringComparison.InvariantCultureIgnoreCase);
    }

    internal static bool ChangesTableSet(string sql)
    {
        string trimmedSql = sql.TrimStart();
    
        return trimmedSql.StartsWith("create table ", StringComparison.InvariantCultureIgnoreCase) ||
               trimmedSql.StartsWith("drop table ", StringComparison.InvariantCultureIgnoreCase) ||
               IsViewDDL(trimmedSql) ||
               // A sequence shares one namespace with tables and views, and the completion cache holds
               // sequence names for the SEQUENCE position, so its DDL refreshes the cache too.
               IsSequenceDDL(trimmedSql);
    }

    // Sequence DDL. The server dispatches all of these as DDL: each one commits a replicated schema
    // change, even ALTER SEQUENCE … RENAME and COMMENT ON SEQUENCE, which only touch metadata.
    // The prefixes are matched by words, so `DROP  SEQUENCE` still matches and `CREATE SEQUENCES`
    // does not.
    internal static bool IsSequenceDDL(string sql)
    {
        return StartsWithWords(sql, "create", "sequence") ||
               StartsWithWords(sql, "drop", "sequence") ||
               StartsWithWords(sql, "alter", "sequence") ||
               StartsWithWords(sql, "comment", "on", "sequence");
    }

    // View and materialized-view DDL. CREATE OR REPLACE and ALTER … RENAME change what a name
    // resolves to, so all of these also trigger a completion-cache refresh via ChangesTableSet.
    internal static bool IsViewDDL(string sql)
    {
        string trimmedSql = sql.Trim();
    
        return trimmedSql.StartsWith("create view ", StringComparison.InvariantCultureIgnoreCase) ||
               trimmedSql.StartsWith("create or replace view ", StringComparison.InvariantCultureIgnoreCase) ||
               trimmedSql.StartsWith("create materialized view ", StringComparison.InvariantCultureIgnoreCase) ||
               trimmedSql.StartsWith("create or replace materialized view ", StringComparison.InvariantCultureIgnoreCase) ||
               trimmedSql.StartsWith("drop view ", StringComparison.InvariantCultureIgnoreCase) ||
               trimmedSql.StartsWith("drop materialized view ", StringComparison.InvariantCultureIgnoreCase) ||
               trimmedSql.StartsWith("alter view ", StringComparison.InvariantCultureIgnoreCase) ||
               trimmedSql.StartsWith("alter materialized view ", StringComparison.InvariantCultureIgnoreCase) ||
               trimmedSql.StartsWith("refresh materialized view ", StringComparison.InvariantCultureIgnoreCase);
    }

    internal static bool IsDDL(string sql)
    {
        string trimmedSql = sql.Trim();
    
        return IsServerLevelDDL(trimmedSql) ||
               IsViewDDL(trimmedSql) ||
               IsSequenceDDL(trimmedSql) ||
               trimmedSql.StartsWith("create table ", StringComparison.InvariantCultureIgnoreCase) ||
               trimmedSql.StartsWith("create index ", StringComparison.InvariantCultureIgnoreCase) ||
               // CREATE UNIQUE INDEX and CREATE INVERTED INDEX (a GIN index) are the same statement,
               // with one more word between the verb and the noun.
               StartsWithWords(trimmedSql, "create", "unique", "index") ||
               StartsWithWords(trimmedSql, "create", "inverted", "index") ||
               trimmedSql.StartsWith("drop table ", StringComparison.InvariantCultureIgnoreCase) ||
               trimmedSql.StartsWith("drop index ", StringComparison.InvariantCultureIgnoreCase) ||
               // The server dispatches TRUNCATE as DDL: it commits a replicated schema change that moves
               // the table's contents generation. One prefix covers both spellings, because the TABLE
               // keyword of TRUNCATE TABLE <table> is optional.
               trimmedSql.StartsWith("truncate ", StringComparison.InvariantCultureIgnoreCase) ||
               trimmedSql.StartsWith("alter table ", StringComparison.InvariantCultureIgnoreCase) ||
               IsBeginEdition(trimmedSql) ||
               IsTriggerDDL(trimmedSql) ||
               IsFunctionDDL(trimmedSql) ||
               IsProcedureDDL(trimmedSql);
    }

    // Inline function DDL: CREATE [OR REPLACE] FUNCTION … LANGUAGE csharp AS $$ … $$, DROP FUNCTION
    // and ALTER FUNCTION … OWNER TO. The server dispatches each one as schema DDL of the current
    // database. FUNCTION, OR REPLACE and OWNER are plain identifiers to the parser, so the prefixes
    // are matched by words.
    internal static bool IsFunctionDDL(string sql)
    {
        return StartsWithWords(sql, "create", "function") ||
               StartsWithWords(sql, "create", "or", "replace", "function") ||
               StartsWithWords(sql, "drop", "function") ||
               StartsWithWords(sql, "alter", "function");
    }

    // The function DDL that can add or remove a name, which the completion cache and the
    // highlighter hold. CREATE OR REPLACE is here, because it creates the function when the name is
    // new. ALTER FUNCTION … OWNER TO changes no name.
    internal static bool ChangesFunctionSet(string sql)
    {
        return StartsWithWords(sql, "create", "function") ||
               StartsWithWords(sql, "create", "or", "replace", "function") ||
               StartsWithWords(sql, "drop", "function");
    }

    // Inline procedure DDL: CREATE [OR REPLACE] PROCEDURE … LANGUAGE csharp AS $$ … $$, DROP PROCEDURE
    // and ALTER PROCEDURE … OWNER TO. The server dispatches each one as schema DDL of the current
    // database, as it does for a function. CALL is not here, because it is DML.
    internal static bool IsProcedureDDL(string sql)
    {
        return ChangesProcedureSet(sql) ||
               StartsWithWords(sql, "alter", "procedure");
    }

    // The procedure DDL that can add or remove a name, which the completion cache holds. ALTER
    // PROCEDURE … OWNER TO changes no name.
    internal static bool ChangesProcedureSet(string sql)
    {
        return StartsWithWords(sql, "create", "procedure") ||
               StartsWithWords(sql, "create", "or", "replace", "procedure") ||
               StartsWithWords(sql, "drop", "procedure");
    }

    // Trigger DDL, of both forms: CREATE TRIGGER … EXTERNAL NAME '<Type>' and CREATE TRIGGER …
    // LANGUAGE csharp AS $$ <body> $$. The server dispatches both as schema DDL: each one commits a
    // replicated change to the table's schema record. TRIGGER is a plain identifier to the parser, so the prefixes are
    // matched by words, and `DROP  TRIGGER` still matches. CALL is not here: it is DML, which
    // writes inside the statement's transaction and reports a row count.
    internal static bool IsTriggerDDL(string sql)
    {
        return StartsWithWords(sql, "create", "trigger") ||
               StartsWithWords(sql, "drop", "trigger");
    }

    // Appends an empty Database= key when the connection string doesn't already carry one.
    internal static string EnsureDatabase(string connectionString)
    {
        return HasKey(connectionString, "Database")
            ? connectionString
            : connectionString.TrimEnd(';') + ";Database=";
    }

    // Returns the connection string with the given transport pinned via Protocol=, replacing any
    // existing Protocol= key.
    internal static string WithProtocol(string connectionString, string protocol)
    {
        return WithKey(connectionString, "Protocol", protocol);
    }

    // Returns the connection string with key=value set, replacing any existing occurrence of the key.
    // The key is removed wherever it appears, because the driver refuses a connection string that
    // sets the same key twice rather than letting one spelling win silently.
    internal static string WithKey(string connectionString, string key, string value)
    {
        List<string> parts = [];

        foreach (Setting setting in EnumerateSettings(connectionString))
        {
            if (!string.Equals(setting.Key, key, StringComparison.OrdinalIgnoreCase))
                parts.Add(setting.Raw);
        }

        parts.Add($"{key}={FormatValue(value)}");
        return string.Join(';', parts);
    }

    // Writes a value the way the driver reads it back. A value that carries a ';', that begins or
    // ends with a space, or that starts with a quote character is wrapped in single quotes, and a
    // single quote inside it is doubled. Everything else is written bare, so the common connection
    // string keeps the shape a user recognizes.
    internal static string FormatValue(string value)
    {
        bool needsQuotes = value.Contains(';', StringComparison.Ordinal) ||
            value != value.Trim() ||
            (value.Length > 0 && (value[0] == '\'' || value[0] == '"'));

        if (!needsQuotes)
            return value;

        return string.Concat("'", value.Replace("'", "''", StringComparison.Ordinal), "'");
    }

    internal static bool HasKey(string connectionString, string key)
    {
        foreach (Setting setting in EnumerateSettings(connectionString))
        {
            if (string.Equals(setting.Key, key, StringComparison.OrdinalIgnoreCase))
                return true;
        }

        return false;
    }

    // Returns the value of a connection-string key, or null when the key is absent. The value comes
    // back unquoted, so it compares against a plain string the way the driver's own does.
    internal static string? GetConnValue(string connectionString, string key)
    {
        foreach (Setting setting in EnumerateSettings(connectionString))
        {
            if (string.Equals(setting.Key, key, StringComparison.OrdinalIgnoreCase))
                return setting.Value;
        }

        return null;
    }

    // One parsed key/value pair, together with the text it was written as. WithKey re-emits Raw for
    // every key it keeps, so a connection string the user typed is edited, never reformatted. A
    // segment that sets nothing has no Setting, so an edit drops it — which is what the driver
    // does with it in any case.
    private readonly record struct Setting(string Key, string Value, string Raw);

    // Splits a connection string exactly as CamusDB.Client 0.12 does, so the shell reads back what
    // the driver will read. A key ends at the first '=' or ';'. A value is quoted only when a single
    // or double quote is its first non-blank character; that value then runs to the matching close,
    // where a doubled quote character is one literal quote. Every other value ends at the next ';'
    // and is trimmed. A segment with no '=' sets nothing and is skipped, as the driver skips it.
    //
    // An unclosed quoted value ends at the end of the string here. The driver rejects it with a
    // message that names the problem, and that message is the one the user should see.
    private static IEnumerable<Setting> EnumerateSettings(string connectionString)
    {
        int position = 0;

        while (position < connectionString.Length)
        {
            int segmentStart = position;

            while (position < connectionString.Length && connectionString[position] != '=' && connectionString[position] != ';')
                position++;

            if (position >= connectionString.Length || connectionString[position] == ';')
            {
                position++;
                continue;
            }

            string key = connectionString[segmentStart..position].Trim();
            position++; // past the '='

            while (position < connectionString.Length && connectionString[position] is ' ' or '\t')
                position++;

            string value;

            if (position < connectionString.Length && connectionString[position] is '\'' or '"')
            {
                char quote = connectionString[position];
                position++;

                int valueStart = position;

                while (position < connectionString.Length)
                {
                    if (connectionString[position] != quote)
                    {
                        position++;
                        continue;
                    }

                    // A doubled quote is one literal quote, not the end of the value.
                    if (position + 1 < connectionString.Length && connectionString[position + 1] == quote)
                    {
                        position += 2;
                        continue;
                    }

                    break;
                }

                value = connectionString[valueStart..position]
                    .Replace(new string(quote, 2), quote.ToString(), StringComparison.Ordinal);

                if (position < connectionString.Length)
                    position++; // past the closing quote

                // Anything between the closing quote and the ';' is whitespace or a typo.
                while (position < connectionString.Length && connectionString[position] != ';')
                    position++;
            }
            else
            {
                int valueStart = position;

                while (position < connectionString.Length && connectionString[position] != ';')
                    position++;

                value = connectionString[valueStart..position].Trim();
            }

            string raw = connectionString[segmentStart..position];
            position++; // past the ';'

            if (key.Length > 0)
                yield return new Setting(key, value, raw);
        }
    }

    // Produces a connection string for the same endpoint/transport but with no database selected,
    // used to reach system-level commands. Protocol= and Endpoint= are preserved so the transport
    // and port stay consistent with the live connection.
    internal static string GetEndpointConnectionString(string connectionString)
    {
        return SwapDatabase(connectionString, "");
    }

    internal static string SwapDatabase(string connectionString, string newDatabase)
    {
        return WithKey(connectionString, "Database", newDatabase);
    }

    // True when this connection string would put credentials on the wire in cleartext: a User,
    // Password or AccessToken key is present, and an http:// Endpoint (or BackupEndpoint) names a
    // host other than this machine.
    //
    // The driver refuses that combination outright (CADB0519), so this reports the one case that
    // still reaches the wire: a connection string that waives the refusal with
    // AllowInsecureCredentials=true. The waiver is for a link that protects the traffic some other
    // way, which nothing here can verify, so the shell names what is happening and connects.
    internal static bool SendsCredentialsCleartext(string connectionString)
    {
        bool hasCredentials =
            !string.IsNullOrEmpty(GetConnValue(connectionString, "User")) ||
            !string.IsNullOrEmpty(GetConnValue(connectionString, "Password")) ||
            !string.IsNullOrEmpty(GetConnValue(connectionString, "AccessToken"));

        return hasCredentials &&
            (IsCleartextRemote(GetConnValue(connectionString, "Endpoint")) ||
             IsCleartextRemote(GetConnValue(connectionString, "BackupEndpoint")));
    }

    // True for an http:// endpoint naming a host other than this machine. The loopback default
    // that local development uses stays quiet; a LAN name, a routable IP, or a public host is
    // worth naming. Endpoint accepts a comma-separated pool, so each member stands on its own.
    private static bool IsCleartextRemote(string? endpoint)
    {
        if (string.IsNullOrWhiteSpace(endpoint) || !endpoint.StartsWith("http://", StringComparison.OrdinalIgnoreCase))
            return false;

        foreach (string candidate in endpoint.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            if (!Uri.TryCreate(candidate, UriKind.Absolute, out Uri? uri))
                continue;

            string host = uri.Host;

            bool loopback = string.Equals(host, "localhost", StringComparison.OrdinalIgnoreCase) ||
                host.EndsWith(".localhost", StringComparison.OrdinalIgnoreCase) ||
                host.StartsWith("127.", StringComparison.Ordinal) ||
                host is "::1" or "[::1]";

            if (!loopback)
                return true;
        }

        return false;
    }
}
