/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Client;
using Spectre.Console;
using System.Diagnostics;
using System.Text.RegularExpressions;
using static BackupRows;

// The psql-style `\l [pattern]` and `\list [pattern]`: the databases that the user can see, from SHOW
// DATABASES. `\l+` adds the parent of each branch, the aliases and the comment.
//
// No statement gives these details for all the databases. SHOW DATABASE ALIASES is one statement for the
// server, and SHOW ANCESTORS and SHOW DATABASE are two more for each database. So `\l` sends one
// statement, and only `\l+` asks each database.
internal static class ListDatabasesCommand
{
    private sealed class Database(string name)
    {
        public string Name { get; } = name;

        // The database that CREATE DATABASE … BRANCH FROM named. Null for a database that is not a branch.
        public string? Parent { get; set; }

        public List<string> Aliases { get; } = [];

        public string? Description { get; set; }

        // The error of the server when it did not give the details.
        public CamusException? Refusal { get; set; }
    }

    // `endpoint` is a connection with no database, and the caller closes it. `\l+` points it at each database
    // in turn.
    internal static async Task ExecuteAsync(
        CamusConnection endpoint, bool verbose, string? pattern, bool vertical, ResultWriter results, CancellationToken token)
    {
        Stopwatch stopwatch = Stopwatch.StartNew();
        Regex? filter = pattern is null ? null : DescribeCommand.ToRegex(pattern);

        // The server gives the databases in no order.
        List<Database> databases = (await DescribeCommand.QueryAsync(endpoint, "show databases", token))
            .Select(row => DescribeCommand.Text(row, "Database") ?? "")
            .Where(name => name.Length > 0 && (filter is null || filter.IsMatch(name)))
            .OrderBy(name => name.ToLowerInvariant(), StringComparer.Ordinal)
            .Select(name => new Database(name))
            .ToList();

        if (verbose && databases.Count > 0)
        {
            await LoadAliasesAsync(endpoint, databases, token);

            foreach (Database database in databases)
                await LoadDetailsAsync(endpoint, database, token);
        }

        List<Dictionary<string, ColumnValue>> rows = ToRows(databases, verbose);

        // With --format json|yaml, no databases is an empty document.
        if (!await results.TryWriteStructured(rows))
        {
            if (rows.Count == 0)
            {
                AnsiConsole.MarkupLine(pattern is null
                    ? "Did not find any databases.\n"
                    : $"Did not find any databases named \"{Markup.Escape(pattern)}\".\n");
                return;
            }

            if (vertical)
                ResultWriter.WriteVerticalRows(rows);
            else
                WriteTable(databases, verbose);
        }

        foreach (Database database in databases)
        {
            if (database.Refusal is { } refusal)
                AnsiConsole.MarkupLine("[yellow]{0}[/]: {1}: {2}", Markup.Escape(database.Name), Markup.Escape(refusal.Code), Markup.Escape(refusal.Message));
        }

        ResultWriter.WriteRowsInSet(databases.Count, stopwatch.Elapsed);
    }

    // The old names that a rename kept. Every user can run the statement, so a refusal means that the server
    // is older than the aliases, and then no database has one.
    private static async Task LoadAliasesAsync(CamusConnection endpoint, List<Database> databases, CancellationToken token)
    {
        List<Dictionary<string, ColumnValue>> rows;

        try
        {
            rows = await DescribeCommand.QueryAsync(endpoint, "show database aliases", token);
        }
        catch (CamusException ex) when (IsRefusal(ex))
        {
            return;
        }

        foreach (Dictionary<string, ColumnValue> row in rows)
        {
            string? name = DescribeCommand.Text(row, "database");

            if (DescribeCommand.Text(row, "alias") is { Length: > 0 } alias)
                databases.Find(d => string.Equals(d.Name, name, StringComparison.OrdinalIgnoreCase))?.Aliases.Add(alias);
        }
    }

    // The parent and the comment of one database. SHOW DATABASE needs SELECT on the whole database, and a
    // grant on one table is enough to see the database in the list. So a refusal does not stop the list: the
    // database stays in it, and the error goes below the table.
    private static async Task LoadDetailsAsync(CamusConnection endpoint, Database database, CancellationToken token)
    {
        try
        {
            // The nearest ancestor has the depth 1. The server leaves out an ancestor that the user cannot
            // see, so the first row can be a grandparent.
            Dictionary<string, ColumnValue>? parent =
                (await DescribeCommand.QueryAsync(endpoint, $"show ancestors from {DescribeCommand.Quote(database.Name)}", token))
                .Find(row => DescribeCommand.Text(row, "depth") == "1");

            database.Parent = parent is null ? null : DescribeCommand.Text(parent, "database");

            endpoint.ChangeDatabase(database.Name);

            List<Dictionary<string, ColumnValue>> described = await DescribeCommand.QueryAsync(endpoint, "show database", token);
            database.Description = described.Count > 0 ? DescribeCommand.Text(described[0], "comment") : null;
        }
        catch (CamusException ex) when (IsRefusal(ex))
        {
            database.Refusal = ex;
        }
    }

    // True when a server answered with an error. A failure of the transport stops the command, because the
    // next statement fails too.
    private static bool IsRefusal(CamusException ex) => !EndpointFailover.CanTryNextEndpoint(ex);

    // The rows for --format json|yaml and for \G. The first column has the name that SHOW DATABASES gives it,
    // so `\l` gives the same document as that statement. A database with no parent or no comment has null.
    private static List<Dictionary<string, ColumnValue>> ToRows(List<Database> databases, bool verbose)
    {
        return databases.Select(database =>
        {
            Dictionary<string, ColumnValue> row = new() { ["Database"] = Text(database.Name) };

            if (verbose)
            {
                row["Parent"] = Text(database.Parent);
                row["Aliases"] = new() { Type = ColumnType.Array, ArrayElementType = ColumnType.String, ArrayValues = database.Aliases.Select(Text).ToList() };
                row["Description"] = Text(database.Description);
            }

            return row;
        }).ToList();
    }

    private static void WriteTable(List<Database> databases, bool verbose)
    {
        Table table = DescribeCommand.StartTable("List of databases");
        table.AddColumn("Name");

        if (verbose)
            table.AddColumns("Parent", "Aliases", "Description");

        foreach (Database database in databases)
        {
            string[] cells = verbose
                ? [database.Name, database.Parent ?? "", string.Join(", ", database.Aliases), database.Description ?? ""]
                : [database.Name];

            table.AddRow(cells.Select(Markup.Escape).ToArray());
        }

        AnsiConsole.Write(table);
    }
}
