/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Client;
using Spectre.Console;
using System.Diagnostics;
using System.Globalization;
using System.Text;
using System.Text.RegularExpressions;

// The kinds of object that a `\d` command lists. `\dt`, `\dv`, `\dm`, `\ds` and `\di` pick one each,
// and the letters combine the psql way: `\dtv` lists the tables and the views.
[Flags]
internal enum RelationKinds
{
    None = 0,
    Tables = 1,
    Views = 2,
    MaterializedViews = 4,
    Sequences = 8,
    Indexes = 16,

    // What a bare `\d` lists. Indexes are left out, as psql leaves them out.
    Relations = Tables | Views | MaterializedViews | Sequences,
}

// One parsed `\d` command. With no kinds and a pattern, it describes each object that the pattern
// names. In all other cases it lists the objects of the kinds, filtered by the pattern.
internal readonly record struct DescribeRequest(RelationKinds Kinds, bool Verbose, string? Pattern);

// The psql-style `\d` family. The server has no statement that does this, so the shell builds the
// answer from SHOW TABLES, SHOW VIEWS, SHOW MATERIALIZED VIEWS, SHOW SEQUENCES, SHOW COLUMNS,
// SHOW INDEXES and the SHOW CREATE statements.
internal static class DescribeCommand
{
    private enum RelationKind
    {
        Table,
        View,
        MaterializedView,
        Sequence,
    }

    // One relation of the database, with the row of the SHOW statement that listed it. The row of
    // SHOW SEQUENCES holds the settings of the sequence, and the row of SHOW MATERIALIZED VIEWS
    // holds whether the view holds data.
    private sealed record Relation(string Name, RelationKind Kind, Dictionary<string, ColumnValue> Row);

    // `KeyList` is the key part of the line, for example "year DESC, price".
    private sealed record IndexInfo(string Name, string Table, bool Unique, string KeyList, string Include, string Type, string? Comment);

    // The parts of a SHOW CREATE TABLE statement that SHOW COLUMNS and SHOW INDEXES do not give.
    private sealed class TableDefinition
    {
        public Dictionary<string, string> ColumnComments { get; } = new(StringComparer.OrdinalIgnoreCase);

        public List<(string Name, string Definition)> Checks { get; } = [];

        public List<(string Name, string Definition)> ForeignKeys { get; } = [];

        public List<(string Name, string Definition)> OtherConstraints { get; } = [];

        public string? Comment { get; set; }

        public string? Options { get; set; }
    }

    internal static async Task ExecuteAsync(CamusConnection connection, DescribeRequest request)
    {
        Stopwatch stopwatch = Stopwatch.StartNew();

        List<Relation> relations = await LoadRelationsAsync(connection);

        if (request.Kinds == RelationKinds.None && request.Pattern is not null)
            await DescribeAsync(connection, relations, request);
        else
            await ListAsync(connection, relations, request, stopwatch);
    }

    // `\df [pattern]` and `\df+ [pattern]`: the inline functions of the current database, from SHOW
    // FUNCTIONS.
    internal static Task ListFunctionsAsync(CamusConnection connection, bool verbose, string? pattern)
    {
        return ListRoutinesAsync(
            connection,
            "function",
            [
                ("Name", "name"),
                ("Arguments", "arguments"),
                ("Returns", "returns"),
                ("Null input", "null_input"),
                ("Language", "language"),
                ("Owner", "owner"),
            ],
            verbose,
            pattern);
    }

    // `\dp [pattern]` and `\dp+ [pattern]`: the procedures that CALL can run in the current database, from
    // SHOW PROCEDURES. These are the inline procedures and the procedures of the installed extensions.
    internal static Task ListProceduresAsync(CamusConnection connection, bool verbose, string? pattern)
    {
        return ListRoutinesAsync(
            connection,
            "procedure",
            [
                ("Name", "name"),
                ("Arguments", "arguments"),
                ("Form", "form"),
                (ExtensionTitle, "extension"),
                ("Owner", "owner"),
            ],
            verbose,
            pattern);
    }

    // The column that shows only when a row of the list has a value for it.
    private const string ExtensionTitle = "Extension";

    // Lists the rows of SHOW FUNCTIONS or SHOW PROCEDURES. `noun` is "function" or "procedure", and
    // `columns` holds the title and the server column of each cell. A row in the `unloading` state is the
    // code of a dropped or replaced routine that a running statement still holds, so it is a detail of the
    // node and only the verbose form shows it. The verbose form also adds the compile state on this node
    // and the CREATE statement of each inline routine.
    private static async Task ListRoutinesAsync(
        CamusConnection connection, string noun, (string Title, string Column)[] columns, bool verbose, string? pattern)
    {
        Stopwatch stopwatch = Stopwatch.StartNew();
        Regex? filter = pattern is null ? null : ToRegex(pattern);

        List<Dictionary<string, ColumnValue>> rows = [];

        foreach (Dictionary<string, ColumnValue> row in await QueryAsync(connection, $"show {noun}s"))
        {
            string name = Text(row, "name") ?? "";

            if (name.Length == 0 || (IsUnloading(row) && !verbose))
                continue;

            if (filter is null || filter.IsMatch(name))
                rows.Add(row);
        }

        if (rows.Count == 0)
        {
            if (pattern is null)
                AnsiConsole.MarkupLine("Did not find any {0}s.\n", noun);
            else
                AnsiConsole.MarkupLine("Did not find any {0}s named \"{1}\".\n", noun, Markup.Escape(pattern));

            return;
        }

        List<(string Title, string Column)> shown = columns
            .Where(c => c.Title != ExtensionTitle || rows.Any(r => !string.IsNullOrEmpty(Text(r, c.Column))))
            .ToList();

        if (verbose)
        {
            shown.Add(("Generation", "generation"));
            shown.Add(("State", "state"));
        }

        Table table = StartTable($"List of {noun}s");

        foreach ((string title, _) in shown)
            table.AddColumn(title);

        foreach (Dictionary<string, ColumnValue> row in rows)
            table.AddRow(shown.Select(c => Markup.Escape(Text(row, c.Column) ?? "")).ToArray());

        AnsiConsole.Write(table);

        if (verbose)
        {
            foreach (Dictionary<string, ColumnValue> row in rows)
            {
                // An extension holds compiled code, so its procedures have no source to show.
                if (IsUnloading(row) || string.Equals(Text(row, "form"), "extension", StringComparison.OrdinalIgnoreCase))
                    continue;

                // The name can be a keyword, such as `order`, so it goes into the statement with quotes.
                string name = Text(row, "name")!;
                List<Dictionary<string, ColumnValue>> created = await QueryAsync(connection, $"show create {noun} {Quote(name)}");
                string? statement = created.Count > 0 ? Text(created[0], $"create {noun}") : null;

                if (string.IsNullOrEmpty(statement))
                    continue;

                AnsiConsole.MarkupLine("[bold]Source of \"{0}\":[/]", Markup.Escape(name));
                WriteStatement(statement);
            }
        }

        ResultWriter.WriteRowsInSet(rows.Count, stopwatch.Elapsed);
    }

    // `\de [pattern]` and `\de+ [pattern]`: the schema editions of the current database, the newest first.
    // SHOW EDITIONS has 15 columns, which is too wide for a terminal, so the list keeps the ones that a
    // deploy needs: the state, the deadline and the number of statements that each edition got. A column for
    // a problem shows only when an edition has that problem. The verbose form adds the times, and the changes
    // of each edition whose migration is live.
    internal static async Task ListEditionsAsync(CamusConnection connection, bool verbose, string? pattern)
    {
        Stopwatch stopwatch = Stopwatch.StartNew();
        Regex? filter = pattern is null ? null : ToRegex(pattern);

        List<Dictionary<string, ColumnValue>> rows = (await QueryAsync(connection, "show editions"))
            .Where(row => filter is null || filter.IsMatch(Text(row, "name") ?? ""))
            .ToList();

        if (rows.Count == 0)
        {
            AnsiConsole.MarkupLine(pattern is null
                ? "Did not find any editions.\n"
                : $"Did not find any editions named \"{Markup.Escape(pattern)}\".\n");
            return;
        }

        List<(string Title, Func<Dictionary<string, ColumnValue>, string> Cell)> columns =
        [
            ("Name", row => Text(row, "name") ?? ""),
            ("State", row => Text(row, "state") ?? ""),
            ("Parent", row => Text(row, "parent") ?? ""),
            ("Deadline", row => ShortTime(Text(row, "deadline"))),
            ("Requests", row => Text(row, "requests") ?? ""),
            ("Unnamed requests", row => Text(row, "unnamed_requests") ?? ""),
        ];

        (string Title, Func<Dictionary<string, ColumnValue>, string> Cell)[] problems =
        [
            // The deadline passed, so the server refuses the requests of the previous edition.
            ("Previous edition closed", row => ShortTime(Text(row, "previous_refused_at"))),
            // A completion or a rollback stopped. The same statement continues it.
            ("Error", row => Text(row, "last_error") ?? ""),
            // The counts do not include the nodes that did not answer.
            ("Unanswered nodes", row => Text(row, "unanswered_nodes") is { } nodes and not "0" ? nodes : ""),
        ];

        columns.AddRange(problems.Where(problem => rows.Any(row => problem.Cell(row).Length > 0)));

        Table table = StartTable("List of editions (times in UTC)");

        foreach ((string title, _) in columns)
            table.AddColumn(title);

        foreach (Dictionary<string, ColumnValue> row in rows)
            table.AddRow(columns.Select(c => Markup.Escape(c.Cell(row))).ToArray());

        AnsiConsole.Write(table);

        if (verbose)
        {
            foreach (Dictionary<string, ColumnValue> row in rows)
            {
                string name = Text(row, "name") ?? "";

                // As lines and not as columns: three more times make the table too wide for a terminal.
                AnsiConsole.MarkupLine("[bold]Edition \"{0}\":[/]", Markup.Escape(name));
                WriteTime("State since", Text(row, "state_changed_at"));
                WriteTime("Last request", Text(row, "last_request_at"));
                WriteTime("Last unnamed request", Text(row, "last_unnamed_request_at"));

                if (Text(row, "state") is "Active" or "Completing" or "RollingBack")
                    await WriteEditionChangesAsync(connection, name);
            }
        }

        ResultWriter.WriteRowsInSet(rows.Count, stopwatch.Elapsed);
    }

    // The rows of SHOW EDITION '<name>', one line for each change.
    private static async Task WriteEditionChangesAsync(CamusConnection connection, string edition)
    {
        // The name of an edition has only letters, digits and underscores.
        List<Dictionary<string, ColumnValue>> changes = await QueryAsync(connection, $"show edition '{edition}'");

        if (changes.Count == 0)
            return;

        AnsiConsole.WriteLine("    Changes:");

        foreach (Dictionary<string, ColumnValue> change in changes)
            AnsiConsole.WriteLine("      " + EditionChange(
                Text(change, "kind") ?? "",
                Text(change, "object") ?? "",
                Text(change, "name") ?? "",
                Text(change, "previous_name"),
                Text(change, "detail")));
    }

    private static void WriteTime(string label, string? time)
    {
        if (ShortTime(time) is { Length: > 0 } shown)
            AnsiConsole.WriteLine($"    {label}: {shown}");
    }

    // One change of an edition, for example `renamed column orders.remark (was note)`. The object of a
    // column or an index is its table, and the object of a relation is the relation itself. A dropped
    // object has the same name in the two name columns, so `was` would tell nothing.
    internal static string EditionChange(string kind, string relation, string name, string? previousName, string? detail)
    {
        bool part = kind.EndsWith("_column", StringComparison.Ordinal) ||
                    kind.EndsWith("_index", StringComparison.Ordinal) ||
                    kind == "column_expression";

        string was = string.IsNullOrEmpty(previousName) || previousName == name ? "" : $" (was {previousName})";
        string about = string.IsNullOrEmpty(detail) ? "" : $": {detail}";

        return $"{kind.Replace('_', ' ')} {(part ? $"{relation}.{name}" : name)}{was}{about}";
    }

    // 2026-12-18T01:12:54.211Z as 2026-12-18 01:12:54. Empty for a null, and for the zero time that the
    // server gives for the edition `base`, which no statement created.
    internal static string ShortTime(string? time)
    {
        if (string.IsNullOrEmpty(time) || time.StartsWith("1970-01-01T00:00:00", StringComparison.Ordinal))
            return "";

        return time.Length > 19 && time[10] == 'T' ? $"{time[..10]} {time[11..19]}" : time;
    }

    private static bool IsUnloading(Dictionary<string, ColumnValue> row)
    {
        return string.Equals(Text(row, "state"), "unloading", StringComparison.OrdinalIgnoreCase);
    }

    private static async Task DescribeAsync(CamusConnection connection, List<Relation> relations, DescribeRequest request)
    {
        Regex pattern = ToRegex(request.Pattern!);

        List<Relation> matches = relations.Where(r => pattern.IsMatch(r.Name)).ToList();

        if (matches.Count == 0)
        {
            AnsiConsole.MarkupLine("[red]Did not find any relation named \"{0}\".[/]\n", Markup.Escape(request.Pattern!));
            return;
        }

        foreach (Relation relation in matches)
        {
            switch (relation.Kind)
            {
                case RelationKind.Table:
                    await DescribeTableAsync(connection, relation, request.Verbose);
                    break;

                case RelationKind.View:
                    await DescribeViewAsync(connection, relation, request.Verbose);
                    break;

                case RelationKind.MaterializedView:
                    await DescribeMaterializedViewAsync(connection, relation, request.Verbose);
                    break;

                case RelationKind.Sequence:
                    DescribeSequence(relation, request.Verbose);
                    break;
            }

            AnsiConsole.WriteLine();
        }
    }

    // `\d` with no name, and `\dt`, `\dv`, `\dm`, `\ds`, `\di` and their combinations.
    private static async Task ListAsync(CamusConnection connection, List<Relation> relations, DescribeRequest request, Stopwatch stopwatch)
    {
        RelationKinds kinds = request.Kinds == RelationKinds.None ? RelationKinds.Relations : request.Kinds;
        Regex? pattern = request.Pattern is null ? null : ToRegex(request.Pattern);

        List<(string Name, string Type, string Table)> rows = [];

        foreach (Relation relation in relations)
        {
            if (!kinds.HasFlag(ToFlag(relation.Kind)))
                continue;

            if (pattern is not null && !pattern.IsMatch(relation.Name))
                continue;

            rows.Add((relation.Name, TypeName(relation.Kind), ""));
        }

        // SHOW INDEXES answers for one relation at a time, so this costs one statement for each table
        // and each materialized view. The pattern filters the index names, as it does in psql.
        if (kinds.HasFlag(RelationKinds.Indexes))
        {
            foreach (Relation relation in relations)
            {
                if (relation.Kind is not (RelationKind.Table or RelationKind.MaterializedView))
                    continue;

                foreach (IndexInfo index in await LoadIndexesAsync(connection, relation.Name))
                {
                    if (pattern is null || pattern.IsMatch(index.Name))
                        rows.Add((index.Name, "index", index.Table));
                }
            }
        }

        if (rows.Count == 0)
        {
            string what = NounFor(kinds);

            if (request.Pattern is null)
                AnsiConsole.MarkupLine("Did not find any {0}.\n", what);
            else
                AnsiConsole.MarkupLine("Did not find any {0} named \"{1}\".\n", what, Markup.Escape(request.Pattern));

            return;
        }

        // Lowercase first, then ordinal: OrdinalIgnoreCase compares uppercase letters, and those sort
        // before '_', so `robots` came before `robot_counts`.
        rows.Sort((a, b) =>
        {
            int byName = string.CompareOrdinal(a.Name.ToLowerInvariant(), b.Name.ToLowerInvariant());
            return byName != 0 ? byName : string.CompareOrdinal(a.Table.ToLowerInvariant(), b.Table.ToLowerInvariant());
        });

        bool withTable = kinds.HasFlag(RelationKinds.Indexes);

        Table table = StartTable("List of " + NounFor(kinds));
        table.AddColumn("Name");
        table.AddColumn("Type");

        if (withTable)
            table.AddColumn("Table");

        foreach ((string name, string type, string tableName) in rows)
        {
            if (withTable)
                table.AddRow(Markup.Escape(name), type, Markup.Escape(tableName));
            else
                table.AddRow(Markup.Escape(name), type);
        }

        AnsiConsole.Write(table);
        ResultWriter.WriteRowsInSet(rows.Count, stopwatch.Elapsed);
    }

    private static async Task DescribeTableAsync(CamusConnection connection, Relation relation, bool verbose)
    {
        List<Dictionary<string, ColumnValue>> columns = await QueryAsync(connection, $"show columns from {Quote(relation.Name)}");
        List<IndexInfo> indexes = await LoadIndexesAsync(connection, relation.Name);
        TableDefinition definition = await LoadTableDefinitionAsync(connection, relation.Name);

        bool withExtra = columns.Any(c => !string.IsNullOrEmpty(Text(c, "Extra")));

        Table table = StartTable($"Table \"{relation.Name}\"");
        table.AddColumn("Column");
        table.AddColumn("Type");
        table.AddColumn("Nullable");
        table.AddColumn("Default");

        if (withExtra)
            table.AddColumn("Extra");

        if (verbose)
            table.AddColumn("Description");

        foreach (Dictionary<string, ColumnValue> column in columns)
        {
            string name = Text(column, "Field") ?? "";

            List<string> cells =
            [
                Markup.Escape(name),
                Markup.Escape(Text(column, "Type") ?? ""),
                string.Equals(Text(column, "Null"), "NO", StringComparison.OrdinalIgnoreCase) ? "not null" : "",
                Markup.Escape(ColumnDefault(column)),
            ];

            if (withExtra)
                cells.Add(Markup.Escape(Text(column, "Extra") ?? ""));

            if (verbose)
                cells.Add(Markup.Escape(definition.ColumnComments.GetValueOrDefault(name) ?? ""));

            table.AddRow(cells.ToArray());
        }

        AnsiConsole.Write(table);

        WriteIndexes(indexes);
        WriteSection("Check constraints:", definition.Checks);
        WriteSection("Foreign-key constraints:", definition.ForeignKeys);
        WriteSection("Constraints:", definition.OtherConstraints);

        List<Dictionary<string, ColumnValue>> triggers = await LoadTriggersAsync(connection, relation.Name);
        WriteSection("Triggers:", triggers.Select(t => (Text(t, "name") ?? "", TriggerSummary(t))).ToList());

        if (verbose)
        {
            WriteDetail("Description", definition.Comment);

            if (!string.IsNullOrEmpty(definition.Options))
                new SqlText(definition.Options, ("Options:", new Style(decoration: Decoration.Bold)), (" ", null)).WriteLine();

            await WriteTriggerBodiesAsync(connection, relation.Name, triggers);
        }
    }

    // The triggers of a table, in creation order, from SHOW TRIGGERS ON <table>. Empty on a server
    // that predates SHOW TRIGGERS, so the rest of the description still shows.
    private static async Task<List<Dictionary<string, ColumnValue>>> LoadTriggersAsync(CamusConnection connection, string table)
    {
        try
        {
            return await QueryAsync(connection, $"show triggers on {Quote(table)}");
        }
        catch (CamusException)
        {
            return [];
        }
    }

    // One trigger as psql writes it after its name: the timing, the events and the form. An inline
    // trigger shows its language, and a trigger of an extension shows its CLR type.
    private static string TriggerSummary(Dictionary<string, ColumnValue> trigger)
    {
        string timing = Text(trigger, "timing") ?? "";
        string events = Text(trigger, "events") ?? "";
        string form = Text(trigger, "form") ?? "";

        string what = string.Equals(form, "extension", StringComparison.OrdinalIgnoreCase)
            ? $"EXTERNAL NAME '{(Text(trigger, "type_name") ?? "").Replace("'", "''")}'"
            : $"LANGUAGE {form}";

        return $"{timing} {events} {what}";
    }

    // `\d+` writes the CREATE TRIGGER statement of each inline trigger, so its C# body shows. The
    // statement of a trigger of an extension holds no more than the summary line.
    private static async Task WriteTriggerBodiesAsync(CamusConnection connection, string table, List<Dictionary<string, ColumnValue>> triggers)
    {
        foreach (Dictionary<string, ColumnValue> trigger in triggers)
        {
            if (string.Equals(Text(trigger, "form"), "extension", StringComparison.OrdinalIgnoreCase))
                continue;

            string name = Text(trigger, "name") ?? "";

            if (name.Length == 0)
                continue;

            List<Dictionary<string, ColumnValue>> created = await QueryAsync(connection, $"show create trigger {Quote(name)} on {Quote(table)}");
            string? statement = created.Count > 0 ? Text(created[0], "create trigger") : null;

            if (string.IsNullOrEmpty(statement))
                continue;

            AnsiConsole.MarkupLine("[bold]Trigger \"{0}\" definition:[/]", Markup.Escape(name));
            WriteStatement(statement);
        }
    }

    private static async Task DescribeViewAsync(CamusConnection connection, Relation relation, bool verbose)
    {
        WriteViewColumns($"View \"{relation.Name}\"", await QueryAsync(connection, $"show columns from {Quote(relation.Name)}"));

        if (verbose)
            WriteDefinition(await LoadViewDefinitionAsync(connection, $"show create view {Quote(relation.Name)}"));
    }

    private static async Task DescribeMaterializedViewAsync(CamusConnection connection, Relation relation, bool verbose)
    {
        WriteViewColumns($"Materialized view \"{relation.Name}\"", await QueryAsync(connection, $"show columns from {Quote(relation.Name)}"));
        WriteIndexes(await LoadIndexesAsync(connection, relation.Name));

        string? populated = Text(relation.Row, "populated");

        if (populated is not null)
            WriteDetail("Populated", string.Equals(populated, "true", StringComparison.OrdinalIgnoreCase) ? "yes" : "no");

        WriteDetail("Refreshed at", Text(relation.Row, "refreshed_at"));

        if (verbose)
            WriteDefinition(await LoadViewDefinitionAsync(connection, $"show create materialized view {Quote(relation.Name)}"));
    }

    // SHOW SEQUENCES already holds every setting, so a sequence needs no more statements.
    private static void DescribeSequence(Relation relation, bool verbose)
    {
        Table table = StartTable($"Sequence \"{relation.Name}\"");

        (string Header, string Key)[] settings =
        [
            ("Start", "start_value"),
            ("Minimum", "min_value"),
            ("Maximum", "max_value"),
            ("Increment", "increment"),
            ("Cache", "cache"),
            ("Reserved up to", "reserved_upto"),
        ];

        foreach ((string header, string _) in settings)
            table.AddColumn(header);

        table.AddRow(settings.Select(s => Markup.Escape(Text(relation.Row, s.Key) ?? "")).ToArray());

        AnsiConsole.Write(table);

        WriteDetail("Owned by", Text(relation.Row, "owned_by"));

        if (verbose)
            WriteDetail("Description", Text(relation.Row, "comment"));
    }

    private static async Task<List<Relation>> LoadRelationsAsync(CamusConnection connection)
    {
        List<Relation> relations = [];

        (string Sql, RelationKind Kind)[] sources =
        [
            ("show tables", RelationKind.Table),
            ("show views", RelationKind.View),
            ("show materialized views", RelationKind.MaterializedView),
            ("show sequences", RelationKind.Sequence),
        ];

        foreach ((string sql, RelationKind kind) in sources)
        {
            // The first column of each statement holds the name, whatever the column is called.
            foreach (Dictionary<string, ColumnValue> row in await QueryAsync(connection, sql))
            {
                string? name = row.Count > 0 ? Text(row.Values.First()) : null;

                if (!string.IsNullOrEmpty(name))
                    relations.Add(new Relation(name, kind, row));
            }
        }

        return relations;
    }

    private static async Task<List<IndexInfo>> LoadIndexesAsync(CamusConnection connection, string relation)
    {
        List<IndexInfo> indexes = [];

        foreach (Dictionary<string, ColumnValue> row in await QueryAsync(connection, $"show indexes from {Quote(relation)}"))
        {
            indexes.Add(new IndexInfo(
                Name: Text(row, "Key_name") ?? "",
                Table: Text(row, "Table") ?? relation,
                Unique: Text(row, "Non_unique") == "0",
                KeyList: IndexKeyList(Text(row, "Columns"), Text(row, "Directions"), Text(row, "Key")),
                Include: Text(row, "Include") ?? "",
                Type: Text(row, "Index_type") ?? "",
                Comment: Text(row, "Comment")));
        }

        return indexes;
    }

    private static async Task<TableDefinition> LoadTableDefinitionAsync(CamusConnection connection, string table)
    {
        List<Dictionary<string, ColumnValue>> rows = await QueryAsync(connection, $"show create table {Quote(table)}");

        // The second column holds the statement: `Create Table`.
        string? ddl = rows.Count > 0 && rows[0].Count > 1 ? Text(rows[0].Values.ElementAt(1)) : null;

        return ddl is null ? new TableDefinition() : ParseTableDefinition(ddl);
    }

    // The query of a view, without the `CREATE [MATERIALIZED] VIEW <name> AS` in front of it.
    private static async Task<string?> LoadViewDefinitionAsync(CamusConnection connection, string sql)
    {
        List<Dictionary<string, ColumnValue>> rows = await QueryAsync(connection, sql);

        string? ddl = rows.Count > 0 && rows[0].Count > 1 ? Text(rows[0].Values.ElementAt(1)) : null;

        if (ddl is null)
            return null;

        Match match = Regex.Match(
            ddl,
            """^\s*CREATE\s+(?:MATERIALIZED\s+)?VIEW\s+(?:`(?:``|[^`])*`|\S+)\s+AS\s+(?<query>.*?)\s*;?\s*$""",
            RegexOptions.IgnoreCase | RegexOptions.Singleline);

        return match.Success ? match.Groups["query"].Value : ddl;
    }

    // Reads the column comments, the constraints, the table comment and the WITH options out of the
    // statement that SHOW CREATE TABLE gives, for example:
    //
    //   CREATE TABLE `robots` ( `id` OID NOT NULL COMMENT 'Key', ..., PRIMARY KEY (`id`),
    //   CONSTRAINT `robots_owner_id_fkey` FOREIGN KEY (`owner_id`) REFERENCES `owners` (`id`))
    //   COMMENT 'Robot catalog' WITH (ttl_expiration_expression = 'expires_at');
    private static TableDefinition ParseTableDefinition(string ddl)
    {
        TableDefinition definition = new();

        int open = IndexOfTopLevel(ddl, '(', 0);
        if (open < 0)
            return definition;

        int close = IndexOfTopLevel(ddl, ')', open + 1, depthStart: 1);
        if (close < 0)
            return definition;

        foreach (string item in SplitTopLevel(ddl[(open + 1)..close]))
        {
            if (item.StartsWith('`'))
            {
                string? name = ReadIdentifier(item, 0, out int end);

                if (name is not null && FindTrailingComment(item[end..]) is { } columnComment)
                    definition.ColumnComments[name] = columnComment;

                continue;
            }

            Match constraint = Regex.Match(
                item,
                """^CONSTRAINT\s+(?:`(?<name>(?:``|[^`])*)`|(?<name>\S+))\s+(?<body>.*)$""",
                RegexOptions.IgnoreCase | RegexOptions.Singleline);

            if (!constraint.Success)
                continue;

            string constraintName = constraint.Groups["name"].Value.Replace("``", "`");
            string body = UnquoteSimpleIdentifiers(constraint.Groups["body"].Value);

            if (body.StartsWith("CHECK", StringComparison.OrdinalIgnoreCase))
                definition.Checks.Add((constraintName, body));
            else if (body.StartsWith("FOREIGN", StringComparison.OrdinalIgnoreCase))
                definition.ForeignKeys.Add((constraintName, body));
            else
                definition.OtherConstraints.Add((constraintName, body));
        }

        string tail = ddl[(close + 1)..].Trim().TrimEnd(';').Trim();

        Match comment = Regex.Match(tail, """^COMMENT\s+""", RegexOptions.IgnoreCase);
        if (comment.Success && ReadStringLiteral(tail, comment.Length, out int afterComment) is { } tableComment)
        {
            definition.Comment = tableComment;
            tail = tail[afterComment..].Trim();
        }

        Match options = Regex.Match(tail, """^WITH\s*\((?<options>.*)\)$""", RegexOptions.IgnoreCase | RegexOptions.Singleline);
        if (options.Success)
            definition.Options = options.Groups["options"].Value.Trim();

        return definition;
    }

    private static void WriteViewColumns(string title, List<Dictionary<string, ColumnValue>> columns)
    {
        Table table = StartTable(title);
        table.AddColumn("Column");
        table.AddColumn("Type");

        foreach (Dictionary<string, ColumnValue> column in columns)
            table.AddRow(Markup.Escape(Text(column, "Field") ?? ""), Markup.Escape(Text(column, "Type") ?? ""));

        AnsiConsole.Write(table);
    }

    // Writes the indexes the psql way, the primary key first:
    //     "~pk" PRIMARY KEY (id)
    //     "robots_year_idx" (year DESC) INCLUDE (price)
    private static void WriteIndexes(List<IndexInfo> indexes)
    {
        if (indexes.Count == 0)
            return;

        AnsiConsole.MarkupLine("[bold]Indexes:[/]");

        foreach (IndexInfo index in indexes.OrderBy(i => i.Name == "~pk" ? 0 : 1))
        {
            StringBuilder line = new();

            if (index.Name == "~pk")
                line.Append("PRIMARY KEY ");
            else if (index.Unique)
                line.Append("UNIQUE ");

            if (index.Type.Length > 0 && !index.Type.Equals("ORDERED", StringComparison.OrdinalIgnoreCase))
                line.Append(index.Type).Append(' ');

            line.Append('(').Append(index.KeyList).Append(')');

            if (index.Include.Length > 0)
                line.Append(" INCLUDE (").Append(string.Join(", ", SplitList(index.Include))).Append(')');

            WriteNamed(index.Name, line.ToString());
        }
    }

    private static void WriteSection(string title, List<(string Name, string Definition)> items)
    {
        if (items.Count == 0)
            return;

        AnsiConsole.MarkupLine("[bold]{0}[/]", Markup.Escape(title));

        foreach ((string name, string body) in items)
            WriteNamed(name, body);
    }

    // Writes the name of an index, a constraint or a trigger, then its definition with the SQL colors.
    private static void WriteNamed(string name, string definition)
    {
        new SqlText(definition, ($"    \"{name}\" ", null)).WriteLine();
    }

    // Writes a CREATE statement with each of its lines moved to the right.
    private static void WriteStatement(string statement)
    {
        new SqlText(statement.Replace("\r\n", "\n").Replace("\n", "\n    "), ("    ", null)).WriteLine();
    }

    private static void WriteDetail(string label, string? value)
    {
        if (string.IsNullOrEmpty(value))
            return;

        AnsiConsole.MarkupLine("[bold]{0}:[/] {1}", Markup.Escape(label), Markup.Escape(value));
    }

    private static void WriteDefinition(string? query)
    {
        if (string.IsNullOrEmpty(query))
            return;

        AnsiConsole.MarkupLine("[bold]View definition:[/]");
        new SqlText(query, ("    ", null)).WriteLine();
    }

    // Writes the title on its own line, then returns the table to fill. A Spectre table title wraps
    // to the width of the table, and a narrow table would break `Materialized view "x"` in two.
    internal static Table StartTable(string title)
    {
        AnsiConsole.MarkupLine("[bold]{0}[/]", Markup.Escape(title));

        return new Table
        {
            Border = TableBorder.Square,
        };
    }

    internal static async Task<List<Dictionary<string, ColumnValue>>> QueryAsync(CamusConnection connection, string sql, CancellationToken token = default)
    {
        await using CamusCommand cmd = connection.CreateSelectCommand(sql);

        cmd.CommandTimeout = 60;

        // A describe runs outside the open transaction, so a query that did not reach a server goes to
        // the next endpoint.
        CamusDataReader reader = await EndpointFailover.RunAsync(connection, transaction: null, () => cmd.ExecuteReaderAsync(token), token);

        List<Dictionary<string, ColumnValue>> rows = [];

        while (await reader.ReadAsync())
            rows.Add(ConnectionHelper.ReadCurrentRow(reader));

        return rows;
    }

    // A default of NULL is no default at all, as psql shows it.
    private static string ColumnDefault(Dictionary<string, ColumnValue> column)
    {
        string? value = Text(column, "Default");

        return value is null || value == "NULL" ? "" : value;
    }

    internal static string? Text(Dictionary<string, ColumnValue> row, string column)
    {
        return row.TryGetValue(column, out ColumnValue value) ? Text(value) : null;
    }

    // The plain text of a cell, without the Spectre escapes that ValueFormatter adds. Null for a SQL
    // null.
    private static string? Text(ColumnValue value)
    {
        return value.Type switch
        {
            ColumnType.Id or ColumnType.String or ColumnType.Numeric or ColumnType.Jsonb => value.StrValue,
            ColumnType.Integer64 => value.LongValue.ToString(CultureInfo.InvariantCulture),
            ColumnType.Float64 or ColumnType.Float32 => value.FloatValue.ToString(CultureInfo.InvariantCulture),
            ColumnType.Bool => value.BoolValue ? "true" : "false",
            ColumnType.Date or ColumnType.DateTime => value.IsoValue,
            _ => null,
        };
    }

    // The key list of an index for `\d`, from the SHOW INDEXES row: "year DESC, price".
    //
    // `Columns` and `Directions` are two lists in the same order, so the shell joins them. An expression
    // index (server 52a00f7b) writes an expression part of `Columns` as (expr), and an expression can
    // hold commas, so `Columns` cannot be split then. For such an index the shell shows `Key`, the key
    // list as CREATE INDEX takes it. `Key` quotes each column name with backticks, so a plain index
    // keeps the join, which shows the names without quotes as before. A server older than expression
    // indexes sends no `Key`.
    internal static string IndexKeyList(string? columns, string? directions, string? key)
    {
        string[] names = SplitList(columns);
        string[] orders = SplitList(directions);

        bool hasExpression = names.Any(n => n.StartsWith('(')) || (orders.Length > 0 && orders.Length != names.Length);

        if (hasExpression && !string.IsNullOrEmpty(key))
            return key;

        StringBuilder list = new();

        for (int i = 0; i < names.Length; i++)
        {
            if (i > 0)
                list.Append(", ");

            list.Append(names[i]);

            if (i < orders.Length && orders[i].Equals("DESC", StringComparison.OrdinalIgnoreCase))
                list.Append(" DESC");
        }

        return list.ToString();
    }

    private static string[] SplitList(string? value)
    {
        return string.IsNullOrEmpty(value)
            ? []
            : value.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
    }

    internal static string Quote(string name) => "`" + name.Replace("`", "``") + "`";

    // A psql pattern: `*` is any run of characters and `?` is one character. A name in backticks or
    // double quotes is taken as it is, with no wildcards. CamusDB names are not case-sensitive, so
    // the match is not either.
    internal static Regex ToRegex(string pattern)
    {
        string trimmed = pattern.Trim();

        if (trimmed.Length >= 2 && (trimmed[0] == '`' || trimmed[0] == '"') && trimmed[^1] == trimmed[0])
        {
            string quote = trimmed[0].ToString();
            string literal = trimmed[1..^1].Replace(quote + quote, quote);
            return new Regex("^" + Regex.Escape(literal) + "$", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);
        }

        StringBuilder regex = new("^");

        foreach (char c in trimmed)
        {
            regex.Append(c switch
            {
                '*' => ".*",
                '?' => ".",
                _ => Regex.Escape(c.ToString()),
            });
        }

        regex.Append('$');

        return new Regex(regex.ToString(), RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);
    }

    private static RelationKinds ToFlag(RelationKind kind) => kind switch
    {
        RelationKind.Table => RelationKinds.Tables,
        RelationKind.View => RelationKinds.Views,
        RelationKind.MaterializedView => RelationKinds.MaterializedViews,
        _ => RelationKinds.Sequences,
    };

    private static string TypeName(RelationKind kind) => kind switch
    {
        RelationKind.Table => "table",
        RelationKind.View => "view",
        RelationKind.MaterializedView => "materialized view",
        _ => "sequence",
    };

    // The words for the list title and for the "Did not find any …" message.
    private static string NounFor(RelationKinds kinds) => kinds switch
    {
        RelationKinds.Tables => "tables",
        RelationKinds.Views => "views",
        RelationKinds.MaterializedViews => "materialized views",
        RelationKinds.Sequences => "sequences",
        RelationKinds.Indexes => "indexes",
        _ => "relations",
    };

    // The position of `target` at nesting depth 0, outside quotes, from `start`. `depthStart` is the
    // depth at `start`: 1 to find the parenthesis that closes one already open.
    private static int IndexOfTopLevel(string text, char target, int start, int depthStart = 0)
    {
        int depth = depthStart;

        for (int i = start; i < text.Length; i++)
        {
            char c = text[i];

            if (c is '\'' or '`' or '"')
            {
                i = SkipQuoted(text, i);
                continue;
            }

            if (c == '(')
            {
                if (target == '(' && depth == 0)
                    return i;

                depth++;
            }
            else if (c == ')')
            {
                depth--;

                if (target == ')' && depth == 0)
                    return i;
            }
        }

        return -1;
    }

    // Splits the body of a CREATE TABLE at the commas that are outside parentheses and quotes.
    private static List<string> SplitTopLevel(string body)
    {
        List<string> items = [];
        int depth = 0;
        int start = 0;

        for (int i = 0; i < body.Length; i++)
        {
            char c = body[i];

            if (c is '\'' or '`' or '"')
            {
                i = SkipQuoted(body, i);
                continue;
            }

            if (c == '(')
                depth++;
            else if (c == ')')
                depth--;
            else if (c == ',' && depth == 0)
            {
                items.Add(body[start..i].Trim());
                start = i + 1;
            }
        }

        items.Add(body[start..].Trim());
        items.RemoveAll(string.IsNullOrEmpty);

        return items;
    }

    // The position of the quote that closes the one at `open`. A doubled quote is a literal one, and
    // a backslash escapes the next character in a string, but not in a backtick-quoted name.
    private static int SkipQuoted(string text, int open)
    {
        char quote = text[open];

        for (int i = open + 1; i < text.Length; i++)
        {
            if (text[i] == '\\' && quote != '`')
            {
                i++;
                continue;
            }

            if (text[i] != quote)
                continue;

            if (i + 1 < text.Length && text[i + 1] == quote)
            {
                i++;
                continue;
            }

            return i;
        }

        return text.Length - 1;
    }

    private static string? ReadIdentifier(string text, int start, out int end)
    {
        end = start;

        if (start >= text.Length || text[start] != '`')
            return null;

        end = SkipQuoted(text, start) + 1;

        return text[(start + 1)..(end - 1)].Replace("``", "`");
    }

    // The comment at the end of a column definition: `... NOT NULL COMMENT 'text'`.
    private static string? FindTrailingComment(string definition)
    {
        for (int i = 0; i < definition.Length; i++)
        {
            char c = definition[i];

            if (c is '\'' or '`' or '"')
            {
                i = SkipQuoted(definition, i);
                continue;
            }

            if (i > 0 && !char.IsWhiteSpace(definition[i - 1]))
                continue;

            Match match = Regex.Match(definition[i..], """^COMMENT\s+""", RegexOptions.IgnoreCase);

            if (match.Success && ReadStringLiteral(definition, i + match.Length, out int end) is { } comment &&
                definition[end..].Trim().Length == 0)
                return comment;
        }

        return null;
    }

    // Reads the string literal at `start`: a plain 'text' with '' for a quote, or an E'text' escape
    // string, the two forms that SHOW CREATE TABLE writes. `end` is the position after it.
    private static string? ReadStringLiteral(string text, int start, out int end)
    {
        end = start;
        bool escapes = false;

        if (start < text.Length && (text[start] == 'E' || text[start] == 'e'))
        {
            escapes = true;
            start++;
        }

        if (start >= text.Length || text[start] != '\'')
            return null;

        StringBuilder value = new();

        for (int i = start + 1; i < text.Length; i++)
        {
            char c = text[i];

            if (c == '\\' && escapes && i + 1 < text.Length)
            {
                char next = text[++i];
                value.Append(next switch
                {
                    'n' => '\n',
                    't' => '\t',
                    'r' => '\r',
                    '0' => '\0',
                    _ => next,
                });
                continue;
            }

            if (c == '\'')
            {
                if (i + 1 < text.Length && text[i + 1] == '\'')
                {
                    value.Append('\'');
                    i++;
                    continue;
                }

                end = i + 1;
                return value.ToString();
            }

            value.Append(c);
        }

        return null;
    }

    // `owner_id` becomes owner_id, but a name that needs its backticks keeps them. Quoted strings are
    // left as they are.
    private static string UnquoteSimpleIdentifiers(string text)
    {
        StringBuilder result = new(text.Length);

        for (int i = 0; i < text.Length; i++)
        {
            char c = text[i];

            if (c is not ('\'' or '`' or '"'))
            {
                result.Append(c);
                continue;
            }

            int close = SkipQuoted(text, i);
            string quoted = text[i..(close + 1)];

            if (c == '`' && Regex.IsMatch(quoted, """^`[A-Za-z_][A-Za-z0-9_]*`$"""))
                result.Append(quoted, 1, quoted.Length - 2);
            else
                result.Append(quoted);

            i = close;
        }

        return result.ToString();
    }
}
