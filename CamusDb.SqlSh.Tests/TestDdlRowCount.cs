/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDb.SqlSh.Tui;
using CamusDB.Client;
using NUnit.Framework;

namespace CamusDb.SqlSh.Tests;

// A CREATE TABLE … AS SELECT reports the rows that it copied. Before, the shell printed "0 rows
// affected" for each DDL statement, because the client dropped the count of the DDL reply. A fake REST
// node sends the replies, so the tests need no CamusDB server.
public sealed class TestDdlRowCount
{
    [Test]
    public async Task TestShellPrintsCopiedRows()
    {
        await using FakeRestNode node = new(ddlBody: """{"status":"ok","rows":6}""");

        string output = await RunAsync(node, "CREATE TABLE cp AS SELECT v FROM src");

        Assert.That(FirstLine(output), Is.EqualTo("Query OK, 6 rows affected"));
    }

    // DDL that writes no rows keeps "0 rows affected". An older server sends no rows field.
    [TestCase("""{"status":"ok","rows":0}""")]
    [TestCase("""{"status":"ok"}""")]
    public async Task TestOtherDdlPrintsZero(string reply)
    {
        await using FakeRestNode node = new(ddlBody: reply);

        string output = await RunAsync(node, "CREATE TABLE t (id INT64 PRIMARY KEY)");

        Assert.That(FirstLine(output), Is.EqualTo("Query OK, 0 rows affected"));
    }

    // The TUI reads the count from the command after ExecuteDDLAsync, and puts it in the outcome of the
    // statement. DDL that writes no rows keeps "OK".
    [Test]
    public async Task TestTuiOutcome()
    {
        await using FakeRestNode node = new(ddlBody: """{"status":"ok","rows":6}""");
        string connectionString = $"Endpoint={node.Endpoint};Protocol=rest;Database=va;MaxAutoPrepare=0";
        CamusConnection connection = await ConnectionHelper.OpenAsync(connectionString);

        await using CamusCommand cmd = connection.CreateCamusCommand("CREATE TABLE cp AS SELECT v FROM src");
        Assert.That(await cmd.ExecuteDDLAsync(), Is.True);

        Assert.That(StatementRunner.DdlOutcome(cmd.LastRecordsAffected, TimeSpan.FromSeconds(1)), Is.EqualTo("OK, 6 rows affected (00:00:01)"));
        Assert.That(StatementRunner.DdlOutcome(0, TimeSpan.FromSeconds(1)), Is.EqualTo("OK (00:00:01)"));
    }

    private static async Task<string> RunAsync(FakeRestNode node, string sql)
    {
        string connectionString = $"Endpoint={node.Endpoint};Protocol=rest;Database=va;MaxAutoPrepare=0";
        CamusConnection connection = await ConnectionHelper.OpenAsync(connectionString);
        ShellSession session = new(connection, connectionString, editor: null, history: null, new ResultWriter(null));

        return await ConsoleCapture.CaptureAsync(() => session.ExecuteSql(sql));
    }

    // The first line of the output, with the elapsed time "(00:00:00.01…)" taken off.
    private static string FirstLine(string output)
    {
        string line = output.Replace("\r\n", "\n").Split('\n')[0];
        return System.Text.RegularExpressions.Regex.Replace(line, @" \(\d\d:\d\d:\d\d(\.\d+)?\)$", "");
    }
}
