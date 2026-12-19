
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Client;
using Spectre.Console;
using System.Text;
using System.Text.RegularExpressions;

internal static class ErrorReporter
{
    // Reports a failed statement: the exception, the server's error code, a caret under the offending
    // token when the message carries a location, and — for the authorization codes — the action that
    // actually fixes it, since "insufficient privilege" alone doesn't say which grant is missing.
    internal static void WriteStatementError(Exception ex, string? sql)
    {
        // The shell refused the statement itself, so there is no server error code to show.
        if (ex is ReadOnlyRefusedException refused)
        {
            AnsiConsole.MarkupLine("[red]Refused by --read-only[/]: {0}", Markup.Escape(refused.Reason));
            AnsiConsole.MarkupLine("[grey58]The shell did not send the statement. To run writes, start the shell without[/] [cyan]--read-only[/][grey58].[/]");
            AnsiConsole.WriteLine();
            return;
        }

        // A shell command with a bad argument. The shell did not send anything to the server.
        if (ex is ShellUsageException usage)
        {
            AnsiConsole.MarkupLine("[red]{0}[/]", Markup.Escape(usage.Message));
            AnsiConsole.WriteLine();
            usage.WriteDetails?.Invoke();
            return;
        }

        // The user stopped the statement with ESC or Ctrl+C. That is not an error of the statement.
        if (ex is StatementCancelledException cancelled)
        {
            AnsiConsole.MarkupLine("[yellow]Cancelled[/] with [cyan]{0}[/] ({1})", Markup.Escape(cancelled.Key), cancelled.Elapsed);

            if (cancelled.AutocommitWrite)
                AnsiConsole.MarkupLine("[grey58]A write outside a transaction commits by itself. If the server finished it before the cancel arrived, the change stays.[/]");

            AnsiConsole.WriteLine();
            return;
        }

        // The shell reads the modes of BEGIN itself, so the server did not see the statement.
        if (ex is TransactionModeException mode)
        {
            AnsiConsole.MarkupLine("[red]Transaction not started[/]: {0}", Markup.Escape(mode.Message));
            AnsiConsole.WriteLine();
            return;
        }

        string errorCode = ex is CamusException ce ? ce.Code : $"0x{ex.HResult:X8}";

        AnsiConsole.MarkupLine("[red]{0}[/] ([grey]{1}[/]): {2}", Markup.Escape(ex.GetType().Name), Markup.Escape(errorCode), Markup.Escape(ex.Message));
        WriteErrorCaret(sql, ex.Message);

        switch (errorCode)
        {
            case "CADB0516":
                AnsiConsole.MarkupLine("[grey58]Not authenticated. Start the shell with[/] [cyan]-u <user>[/] [grey58](and[/] [cyan]-p[/][grey58]), or re-run it if the token was revoked.[/]");
                break;

            case "CADB0517":
                WritePrivilegeHint(ex.Message);
                break;

            case "CADB0519":
                AnsiConsole.MarkupLine("[grey58]The server requires TLS for credential-bearing requests. Use an[/] [cyan]https://[/] [grey58]endpoint.[/]");
                break;

            // The read asked for a snapshot below the revision history that the storage still keeps.
            // A retry at the same timestamp fails again, so the fix is a new transaction.
            case "CADB0847":
                AnsiConsole.MarkupLine("[grey58]The snapshot of this read is older than the history the server still keeps, for example an AS OF SYSTEM TIME older than the retention age. Start a new transaction, or read as of a newer time.[/]");
                break;

            // The node examines its backup directory at the start of each backup, restore and garbage
            // collection. The answer has no server path, so the hint names the setting.
            case "CADB070F":
                AnsiConsole.MarkupLine("[grey58]On the server, the directory of[/] [cyan]kahuna.backup_dir[/] [grey58](for a restore, also of[/] [cyan]restore_root[/][grey58]) is a symbolic link, or its group or other users can write to it. Run[/] [cyan]chmod 700[/] [grey58]on it, or set the setting to the real directory of a link. Then retry. A restart is not necessary.[/]");
                break;

            // A write, DDL or a sequence draw in a transaction that BEGIN READ ONLY opened.
            case "CADB0849":
                AnsiConsole.MarkupLine("[grey58]The transaction was read-only. To write, open the transaction with[/] [cyan]begin[/] [grey58]or[/] [cyan]begin read write[/][grey58].[/]");
                break;

            // CADB0533 is the code of each feature that the server refuses. Some of its messages are
            // about recursive CTEs, and each of those has its own fix.
            case "CADB0533":
                WriteRecursionHint(ex.Message);
                break;

            // A recursive CTE, or a function in FROM, went past a cluster setting. The message names
            // the setting and the usual fixes, so the hint gives the statement that raises it.
            case "CADB0560" or "CADB0561":
                WriteRaiseSettingHint(ex.Message);
                break;

            // The request, or the statement, names an edition that does not exist or takes no requests.
            case "CADB0853":
                WriteEditionListHint(ex.Message);
                break;

            // COMPLETE EDITION found recent use of the previous edition.
            case "CADB0859":
                WriteEditionInUseHint(ex.Message);
                break;

            // An inline function, procedure or trigger body that does not compile, or that uses a
            // refused type or member. Each finding names a line and a column of the body, not of
            // the statement.
            case "CADB0838" or "CADB0839":
                WriteBodyCarets(sql, ex.Message);
                break;
        }

        AnsiConsole.WriteLine();
    }

    // CADB0517 is the code of each refusal for a missing right, and a GRANT fixes only some of them. The
    // server names the privilege in those: "Missing Select privilege on table 'shop.orders'". Other rights
    // belong to a superuser or to the owner of an object, and there is no GRANT for them: "Only a superuser
    // or the owner may call procedure 'shop.transfer'", "Loaded extensions require a superuser". A message
    // of neither kind tells its own fix.
    private static void WritePrivilegeHint(string message)
    {
        // The SQL of an inline trigger or procedure runs with the rights of its owner, so the grant goes to the
        // owner and not to the user of the session. The server names the owner at the start of the message.
        if (OwnerRefusal.Match(message) is { Success: true } refusal)
        {
            WriteOwnerPrivilegeHint(refusal.Groups["owner"].Value, message[refusal.Length..]);
            return;
        }

        // "Missing EXECUTE privilege on function 'shop.f' for user 'app'". The user can be the owner of a view
        // or a procedure, and not the user of the session.
        if (MissingExecute.Match(message) is { Success: true } execute)
        {
            string grant = $"GRANT EXECUTE ON {execute.Groups["kind"].Value.ToUpperInvariant()} {execute.Groups["name"].Value} TO {execute.Groups["user"].Value}";
            string granter = execute.Groups["kind"].Value == "extension" ? "a superuser" : "its owner or a superuser";

            AnsiConsole.MarkupLine($"[grey58]Grant it with[/] [cyan]{Markup.Escape(grant)}[/][grey58], as {granter}.[/]");
            return;
        }

        // "The slow query log requires a superuser or the MONITOR privilege". MONITOR is valid on *.* only.
        if (message.Contains("the MONITOR privilege", StringComparison.Ordinal))
        {
            AnsiConsole.MarkupLine("[grey58]Grant it with[/] [cyan]GRANT MONITOR ON *.* TO <user>[/][grey58], as a superuser.[/]");
            return;
        }

        // The name of an object can hold any of the words below.
        message = Regex.Replace(message, "'[^']*'", "''");

        if (message.Contains("privilege", StringComparison.OrdinalIgnoreCase))
        {
            AnsiConsole.MarkupLine("[grey58]Authenticated, but missing a privilege on some table the statement touches. Grant it with[/] [cyan]GRANT … ON db.* TO <user>[/][grey58], as a superuser.[/]");
        }
        else if (message.Contains("superuser", StringComparison.OrdinalIgnoreCase))
        {
            string who = message.Contains("owner may", StringComparison.OrdinalIgnoreCase) ? "the owner or a superuser" : "a superuser";
            AnsiConsole.MarkupLine($"[grey58]A GRANT cannot give this right. Run the statement as {who}.[/]");
        }
    }

    // The rest of an owner refusal is one of the following:
    //   ", and that SQL was refused: Missing Insert privilege on table 'shop.audit_log'. Grant the missing ..."
    //   ", and that SQL was refused: Missing EXECUTE privilege on function 'shop.f' for user 'author'. Grant ..."
    //   ", who has no privilege on database 'shop_dev'. Grant the missing ..."
    // A refused SQL can read a view, and the missing privilege can then belong to the owner of the view.
    // That message names no user, so the hint names the owner of the trigger or procedure.
    private static void WriteOwnerPrivilegeHint(string owner, string rest)
    {
        if (rest.StartsWith(OwnerRefusedPrefix, StringComparison.Ordinal))
        {
            string refused = rest[OwnerRefusedPrefix.Length..];

            if (MissingExecute.Match(refused) is { Success: true } execute)
            {
                string kind = execute.Groups["kind"].Value;
                string granter = kind == "extension" ? "a superuser" : "its owner or a superuser";

                WriteOwnerGrant(owner, $"GRANT EXECUTE ON {kind.ToUpperInvariant()} {execute.Groups["name"].Value} TO {execute.Groups["user"].Value}", granter);
                return;
            }

            if (MissingTablePrivilege.Match(refused) is { Success: true } table)
            {
                WriteOwnerGrant(owner, $"GRANT {table.Groups["privilege"].Value.ToUpperInvariant()} ON {table.Groups["name"].Value} TO {owner}", "a superuser");
                return;
            }
        }
        else if (OwnerWithoutDatabase.Match(rest) is { Success: true } database)
        {
            WriteOwnerGrant(owner, $"GRANT … ON {database.Groups["name"].Value}.* TO {owner}", "a superuser");
            return;
        }

        WriteOwnerGrant(owner, $"GRANT … TO {owner}", "a superuser");
    }

    private static void WriteOwnerGrant(string owner, string grant, string granter) =>
        AnsiConsole.MarkupLine($"[grey58]The SQL runs with the rights of the owner '{Markup.Escape(owner)}', not with yours. Grant it with[/] [cyan]{Markup.Escape(grant)}[/][grey58], as {granter}.[/]");

    private const string OwnerRefusedPrefix = ", and that SQL was refused: ";

    // "Trigger 'audit' on table 'posts' runs its SQL as its owner 'author'" or "Procedure 'transfer' runs ...".
    private static readonly Regex OwnerRefusal = new(
        "^(?:Trigger '[^']+' on table '[^']+'|Procedure '[^']+') runs its SQL as its owner '(?<owner>[^']+)'", RegexOptions.CultureInvariant);

    private static readonly Regex MissingTablePrivilege = new(
        "^Missing (?<privilege>[A-Za-z]+) privilege on table '(?<name>[^']+)'", RegexOptions.CultureInvariant);

    private static readonly Regex OwnerWithoutDatabase = new(
        "^, who has no privilege on database '(?<name>[^']+)'", RegexOptions.CultureInvariant);

    private static readonly Regex MissingExecute = new(
        "^Missing EXECUTE privilege on (?<kind>extension|function|procedure) '(?<name>[^']+)' for user '(?<user>[^']+)'", RegexOptions.CultureInvariant);

    // The fixes for the CADB0533 messages about recursive CTEs. Another CADB0533 message gets no hint.
    private static void WriteRecursionHint(string message)
    {
        // A server older than recursive CTEs refuses the word RECURSIVE itself.
        if (message.Contains("WITH RECURSIVE is not supported", StringComparison.OrdinalIgnoreCase))
        {
            AnsiConsole.MarkupLine("[grey58]This server does not run recursive CTEs. Upgrade the server. When no CTE reads itself, you can also remove[/] [cyan]RECURSIVE[/][grey58].[/]");
        }
        // ORDER BY, LIMIT or OFFSET on the UNION of a recursive CTE, which PostgreSQL also refuses.
        else if (message.Contains("in a recursive query is not supported", StringComparison.OrdinalIgnoreCase))
        {
            AnsiConsole.MarkupLine("[grey58]Put the ORDER BY, LIMIT or OFFSET on the query that reads the CTE, not on the UNION in the CTE. When that query reads the CTE one time, its LIMIT also stops a recursion with no end.[/]");
        }
        else if (message.Contains("Mutual recursion", StringComparison.OrdinalIgnoreCase))
        {
            AnsiConsole.MarkupLine("[grey58]A CTE can read itself, but two CTEs cannot read each other. Write the two as one recursive CTE, with a column that tells their rows apart.[/]");
        }
    }

    // The database in "Edition 'v9' does not exist in database 'shop'; the current edition is 'v2'" and in
    // "Edition 'v1' of database 'shop' is Retired since … and takes no requests".
    private static readonly Regex EditionDatabase = new("(?:in|of) database '(?<name>[^']+)'", RegexOptions.CultureInvariant);

    // SHOW EDITIONS does not work on an edition that takes no requests, so the hint gives the name of the
    // database alone.
    private static void WriteEditionListHint(string message)
    {
        if (EditionDatabase.Match(message) is { Success: true } match)
            AnsiConsole.MarkupLine($"[grey58]To see the editions of the database, run[/] [cyan]use {Markup.Escape(match.Groups["name"].Value)}[/][grey58], then[/] [cyan]\\de[/][grey58].[/]");
    }

    // The new edition in "Move them to edition 'v2' (shop@v2), or run …".
    private static readonly Regex EditionToUse = new(@"\((?<name>[^()\s]+@\w+)\)", RegexOptions.CultureInvariant);

    // The server tells who must move to the new edition. It cannot know that the client to move is this
    // shell, whose statements count as use of the previous edition too.
    private static void WriteEditionInUseHint(string message)
    {
        if (EditionToUse.Match(message) is { Success: true } match)
            AnsiConsole.MarkupLine($"[grey58]The statements of this shell count too, also the ones that load the names for Tab. Run[/] [cyan]use {Markup.Escape(match.Groups["name"].Value)}[/][grey58], wait for the time in the message, then complete the edition again.[/]");
    }

    // The setting in the message, as in "... made more than 5000000 rows (max_table_function_rows)."
    private static readonly Regex LimitSetting = new(@"\((?<name>max_[a-z_]+)\)", RegexOptions.CultureInvariant);

    private static void WriteRaiseSettingHint(string message)
    {
        Match match = LimitSetting.Match(message);
        if (!match.Success)
            return;

        string name = Markup.Escape(match.Groups["name"].Value);
        AnsiConsole.MarkupLine($"[grey58]To raise the limit for the cluster, run[/] [cyan]SET CLUSTER SETTING {name} = <value>[/][grey58]. The next statement uses the new value, and a value of 0 turns the limit off.[/]");
    }

    // Startup connection failures are the one place where a raw stack trace helps nobody: the causes
    // are few and each has a concrete fix, so name the likely one.
    internal static void WriteConnectionError(Exception ex)
    {
        string code = ex is CamusException ce ? ce.Code : "";

        AnsiConsole.MarkupLine("[red]Connection failed[/]{0}: {1}\n",
            code.Length > 0 ? $" ([grey]{Markup.Escape(code)}[/])" : "",
            Markup.Escape(ex.Message));

        switch (code)
        {
            case "CADB0516":
                AnsiConsole.MarkupLine("[grey58]Authentication failed. Check[/] [cyan]-u[/][grey58]/[/][cyan]-p[/][grey58], or that the user exists on this server.[/]");
                break;

            case "CADB0518":
                // The server gives the time until a login can succeed, but only for a rate limit. Without it,
                // the server was busy with other logins.
                string wait = ex is CamusException { RetryAfter: { } retryAfter }
                    ? $"Wait {Math.Max(1, (int)Math.Ceiling(retryAfter.TotalSeconds))} s and retry."
                    : "Wait and retry.";
                AnsiConsole.MarkupLine($"[grey58]Too many login attempts for this account; the server rate-limits logins per minute. {wait}[/]");
                break;

            // Both ends raise this code. The driver refuses before the password leaves this process;
            // the server refuses on arrival. Each end is waived separately, so name both fixes.
            case "CADB0519":
                AnsiConsole.MarkupLine("[grey58]Credentials are refused over plaintext: the password and the bearer token would cross the network in the clear.[/]");
                AnsiConsole.MarkupLine("[grey58]Use an[/] [cyan]https://[/] [grey58]endpoint.[/]");
                AnsiConsole.MarkupLine("[grey58]When TLS terminates in front of the server, pass[/] [cyan]--allow-insecure-credentials[/] [grey58]here, and start the server with[/] [cyan]--require-tls-when-auth-enabled false[/][grey58].[/]");
                break;
        }
    }

    // Renders a Rust-compiler-style pointer under the offending line when the error
    // message carries a "(line N, col M)" location, e.g.:
    //
    //     create table x1 (id uuid primary key default(gen_uuid_v7()), name string(20) ...
    //                                                  ^
    private static void WriteErrorCaret(string? sql, string message)
    {
        if (string.IsNullOrEmpty(sql))
            return;

        Match m = Regex.Match(message, @"line\s+(\d+),\s*col\s+(\d+)", RegexOptions.IgnoreCase);
        if (!m.Success)
            return;

        if (!int.TryParse(m.Groups[1].Value, out int line) || !int.TryParse(m.Groups[2].Value, out int col))
            return;

        string[] lines = sql.Replace("\r\n", "\n").Split('\n');
        if (line < 1 || line > lines.Length)
            return;

        AnsiConsole.WriteLine();

        // Columns are 1-based.
        SqlText.Line(lines, line - 1, ("  ", null)).WriteLine();
        WriteCaretLine(lines[line - 1], col - 1, note: null);
    }

    // The most findings of one inline body that get a caret. The message names all of them.
    private const int MaxBodyCarets = 3;

    // A failed CREATE FUNCTION, CREATE PROCEDURE or CREATE TRIGGER … LANGUAGE csharp names each problem as
    // "(line,column): message", where line 1 is the text right after the opening $$. The positions are
    // moved to the statement, so the caret lands under the body text that the user typed:
    //
    //     Function 'slugify' does not compile: (2,12): CS0103: The name 'z' does not exist …
    //
    //       return z.Trim();
    //              ^ CS0103: The name 'z' does not exist in the current context
    private static void WriteBodyCarets(string? sql, string message)
    {
        if (string.IsNullOrEmpty(sql))
            return;

        Match head = Regex.Match(
            message,
            @"(?<kind>Function|Procedure|Trigger) '(?<name>[^']+)' (?:does not compile|is refused): (?<findings>\(\d+,\d+\): .*)$",
            RegexOptions.Singleline);

        if (!head.Success)
            return;

        string? statement = FindCreateStatement(sql, head.Groups["kind"].Value, head.Groups["name"].Value);

        if (statement is null || FindDollarBody(statement) is not int bodyStart)
            return;

        string[] lines = statement.Split('\n');

        // The line and the column of the first character of the body, both 0-based.
        int bodyLine = statement.AsSpan(0, bodyStart).Count('\n');
        int bodyColumn = bodyStart - (statement.LastIndexOf('\n', Math.Max(0, bodyStart - 1)) + 1);

        MatchCollection findings = Regex.Matches(
            head.Groups["findings"].Value,
            @"\((?<line>\d+),(?<col>\d+)\): (?<text>.*?)(?=; \(\d+,\d+\): |$)",
            RegexOptions.Singleline);

        int written = 0;
        int lastTarget = -1;

        foreach (Match finding in findings)
        {
            if (written == MaxBodyCarets)
                break;

            if (!int.TryParse(finding.Groups["line"].Value, out int line) || !int.TryParse(finding.Groups["col"].Value, out int col) || line < 1)
                continue;

            int target = bodyLine + line - 1;

            if (target >= lines.Length)
                continue;

            int caret = (line == 1 ? bodyColumn : 0) + col - 1;

            if (written == 0)
                AnsiConsole.WriteLine();

            // Two findings on one line share the source line, and each gets its own caret line.
            if (target != lastTarget)
                SqlText.Line(lines, target, ("  ", null)).WriteLine();

            WriteCaretLine(lines[target], caret, finding.Groups["text"].Value);
            lastTarget = target;
            written++;
        }
    }

    // The statement of `sql` that creates the function, the procedure or the trigger `name`, with its
    // line breaks as "\n". `kind` is "Function", "Procedure" or "Trigger", as the message names it. The
    // scanner splits the text the way the shell sent it. Its comments are blank, but every line keeps
    // its place, and the body is raw text.
    private static string? FindCreateStatement(string sql, string kind, string name)
    {
        string pattern = $@"^create\s+(?:or\s+replace\s+)?{kind}\s+`?(?<name>[A-Za-z_][A-Za-z0-9_]*)`?";

        foreach ((string statement, bool _) in SqlKind.EscapeStringIntoLines(sql.Replace("\r\n", "\n")))
        {
            Match match = Regex.Match(statement, pattern, RegexOptions.IgnoreCase);

            if (match.Success && string.Equals(match.Groups["name"].Value, name, StringComparison.OrdinalIgnoreCase))
                return statement;
        }

        return null;
    }

    // The offset of the first character after the opening dollar quote of a statement, or null when
    // it has none. A '$' inside a string or a quoted identifier opens no quote.
    private static int? FindDollarBody(string statement)
    {
        char inside = '\0';

        for (int i = 0; i < statement.Length; i++)
        {
            char c = statement[i];

            if (inside != '\0')
            {
                if (c == '\\' && inside != '`')
                    i++;
                else if (c == inside && i + 1 < statement.Length && statement[i + 1] == inside)
                    i++;
                else if (c == inside)
                    inside = '\0';

                continue;
            }

            if (c is '\'' or '"' or '`')
                inside = c;
            else if (c == '$' && SqlScanner.DollarQuoteAt(statement, i) is { } quote)
                return i + quote.Length;
        }

        return null;
    }

    // Writes the caret line for a source line that is already written: a caret under the 0-based column
    // `caret`, and a note after the caret.
    private static void WriteCaretLine(string source, int caret, string? note)
    {
        // Clamp into the line so a caret always renders.
        caret = Math.Clamp(caret, 0, source.Length);

        // Preserve tabs in the padding so the caret stays aligned with the source.
        StringBuilder pad = new();
        for (int i = 0; i < caret; i++)
            pad.Append(source[i] == '\t' ? '\t' : ' ');

        if (string.IsNullOrEmpty(note))
            AnsiConsole.MarkupLine("  [red]{0}^[/]", pad.ToString());
        else
            AnsiConsole.MarkupLine("  [red]{0}^[/] [grey58]{1}[/]", pad.ToString(), Markup.Escape(note));
    }
}
