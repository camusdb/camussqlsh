
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Client;
using Spectre.Console;
using Spectre.Console.Rendering;

// Writes what a statement returns: its rows as a table, as vertical blocks for \G, as one JSON or YAML
// document for --format, or the plan of an EXPLAIN as a flow.
internal sealed class ResultWriter
{
    // Set only for --format json|yaml, which is refused outside -e and -f.
    private readonly StructuredResultWriter? structuredWriter;

    public ResultWriter(StructuredResultWriter? structuredWriter)
    {
        this.structuredWriter = structuredWriter;
    }

    // --format json|yaml asks for the rows themselves, so the flow view is only for table output.
    public bool WritesStructured => structuredWriter is not null;

    // Writes rows that the shell made itself as one document for --format json|yaml. Returns false, and writes
    // nothing, for table output: the caller then writes its own table.
    public async Task<bool> TryWriteStructured(IReadOnlyList<Dictionary<string, ColumnValue>> rows)
    {
        if (structuredWriter is null)
            return false;

        await structuredWriter.WriteAsync(rows);
        return true;
    }

    // Writes rows that the shell made itself as one vertical block for each row, for \G.
    public static void WriteVerticalRows(IReadOnlyList<Dictionary<string, ColumnValue>> rows)
    {
        for (int i = 0; i < rows.Count; i++)
            WriteVerticalRow(rows[i], i + 1);
    }

    // Writes every row of `reader` as one table, or as one vertical block per row for \G, and returns
    // the row count. Writes nothing when the reader has no rows. With --format json|yaml, the rows go to
    // stdout as one document instead, and \G has no effect.
    public async Task<int> WriteRows(CamusDataReader reader, bool vertical)
    {
        if (structuredWriter is not null)
            return await structuredWriter.WriteAsync(reader);

        int rows = 0;
        Table? table = null;

        while (await reader.ReadAsync())
        {
            Dictionary<string, ColumnValue> current = ConnectionHelper.ReadDisplayRow(reader);

            if (vertical)
            {
                WriteVerticalRow(current, rows + 1);
                rows++;
                continue;
            }

            table ??= NewResultTable(current);
            AddResultRow(table, current);
            rows++;
        }

        if (table is not null)
            AnsiConsole.Write(table);

        return rows;
    }

    // Writes the rows of an EXPLAIN as a flow from the source to the result, the way the web console's
    // Flow view draws it. Rows that do not have the EXPLAIN shape go to the plain table instead.
    public static async Task<int> WritePlan(CamusDataReader reader)
    {
        List<Dictionary<string, ColumnValue>> rows = [];

        while (await reader.ReadAsync())
            rows.Add(ConnectionHelper.ReadCurrentRow(reader));

        if (QueryPlanParser.TryParse(rows) is { } plan)
        {
            QueryPlanFlow.Write(AnsiConsole.Console, plan);
        }
        else if (rows.Count > 0)
        {
            Table table = NewResultTable(rows[0]);

            foreach (Dictionary<string, ColumnValue> row in rows)
                AddResultRow(table, row);

            AnsiConsole.Write(table);
        }

        return rows.Count;
    }

    // `warning` is the warning that the server sent with the statement, or null. See WriteWarning.
    public static void WriteAffectedRows(int affected, TimeSpan elapsed, string? warning = null)
    {
        if (affected > 0)
            AnsiConsole.MarkupLine("Query OK, [blue]{0}[/] rows affected ({1})", affected, elapsed);
        else
            AnsiConsole.MarkupLine("Query OK, [yellow]{0}[/] rows affected ({1})", affected, elapsed);

        WriteWarning(warning);
        AnsiConsole.WriteLine();
    }

    // The footer of a statement that changes no rows: DDL, BEGIN, COMMIT and ROLLBACK.
    public static void WriteQueryOk(TimeSpan elapsed)
    {
        WriteQueryOk(elapsed, detail: null);
    }

    // "Query OK", then one gray line of detail under it, such as the modes of a transaction, and the
    // warning that the server sent with the statement. Each can be null. `affected` is the rows that a
    // DDL statement wrote: the copied rows of a CREATE TABLE … AS SELECT, and 0 for other DDL.
    public static void WriteQueryOk(TimeSpan elapsed, string? detail, string? warning = null, int affected = 0)
    {
        AnsiConsole.MarkupLine("Query OK, [blue]{0}[/] rows affected ({1})", affected, elapsed);

        if (detail is not null)
            AnsiConsole.MarkupLine("[grey58]{0}[/]", Markup.Escape(detail));

        WriteWarning(warning);
        AnsiConsole.WriteLine();
    }

    // The server sends a warning with a statement that succeeded but that the user should look at
    // twice. Today that is a time-travel copy (INSERT … SELECT or CREATE TABLE … AS SELECT with AS OF
    // SYSTEM TIME) that copied no rows: the history at that snapshot can be reclaimed already. The line
    // goes under "Query OK". With --format json|yaml, the console is stderr, so the rows on stdout stay
    // one document.
    private static void WriteWarning(string? warning)
    {
        if (!string.IsNullOrEmpty(warning))
            AnsiConsole.MarkupLine("[yellow]Warning:[/] {0}", Markup.Escape(warning));
    }

    public static void WriteRowsInSet(int rows, TimeSpan elapsed)
    {
        AnsiConsole.MarkupLine("[blue]{0}[/] rows in set ({1})\n", rows, elapsed);
    }

    // The table for a result set, with one column for each column of `first`.
    private static Table NewResultTable(Dictionary<string, ColumnValue> first)
    {
        Table table = new()
        {
            Border = TableBorder.Square
        };

        // Column names come from the server, so they're data like everything else it sends:
        // escaped the same way, since a name with '[' or Spectre markup in it (possible from
        // a backtick-quoted identifier) would otherwise render as markup or throw mid-run.
        //
        // The column has no padding: BandedCell draws it, so the band of a row reaches both borders.
        foreach (KeyValuePair<string, ColumnValue> item in first)
            table.AddColumn(new TableColumn(new BandedCell(Markup.Escape(item.Key), null)).PadLeft(0).PadRight(0));

        return table;
    }

    // Every second row gets a faint background, so the eye can follow a row across a wide table.
    private static readonly Style ZebraBand = new(background: Color.Grey15);

    private static void AddResultRow(Table table, Dictionary<string, ColumnValue> current)
    {
        IRenderable[] row = new IRenderable[current.Count];

        Style? band = table.Rows.Count % 2 == 1 ? ZebraBand : default(Style?);

        int i = 0;

        foreach (KeyValuePair<string, ColumnValue> item in current)
        {
            row[i++] = SqlOf(item) is { } sql
                ? new BandedCell(new SqlText(sql), band)
                : new BandedCell(ValueFormatter.Format(item.Value), band);
        }

        table.AddRow(row);
    }

    private static void WriteVerticalRow(Dictionary<string, ColumnValue> row, int rowNumber)
    {
        AnsiConsole.MarkupLine("[grey]*************************** {0}. row ***************************[/]", rowNumber);

        int nameWidth = row.Keys.Count == 0 ? 0 : row.Keys.Max(k => k.Length);

        foreach (KeyValuePair<string, ColumnValue> item in row)
        {
            string name = item.Key.PadLeft(nameWidth);

            if (SqlOf(item) is { } sql)
                new SqlText(sql, (name, new Style(Color.Blue)), (": ", null)).WriteLine();
            else
                AnsiConsole.MarkupLine("[blue]{0}[/]: {1}", Markup.Escape(name), ValueFormatter.Format(item.Value));
        }
    }

    // The SQL text of a cell, or null when the cell holds another value.
    private static string? SqlOf(KeyValuePair<string, ColumnValue> cell)
    {
        return cell.Value.Type == ColumnType.String && !string.IsNullOrEmpty(cell.Value.StrValue) && SqlColors.IsSqlColumn(cell.Key)
            ? cell.Value.StrValue
            : null;
    }
}
