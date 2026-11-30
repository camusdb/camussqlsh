/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Client;
using NUnit.Framework;

namespace CamusDb.SqlSh.Tests;

// A time-travel copy that inserts no rows succeeds, and the server sends a warning with it: the history
// at that snapshot can be reclaimed already. The shell prints the warning under the "Query OK" line.
// A fake REST node sends the replies, so the tests need no CamusDB server.
public sealed class TestReplyWarning
{
    private const string Warning = "AS OF SYSTEM TIME copy into 'dst' inserted no rows.";

    private static readonly string WarningReply = $$"""{"status":"ok","rows":0,"warning":"{{Warning}}"}""";

    [Test]
    public async Task TestShellPrintsWarningOfCopy()
    {
        await using FakeRestNode node = new(nonQueryBody: WarningReply);

        string output = await RunAsync(node, "INSERT INTO dst (id, v) SELECT id, v FROM e AS OF SYSTEM TIME '-2s'");

        Assert.That(Lines(output), Is.EqualTo(new[] { "Query OK, 0 rows affected", $"Warning: {Warning}", "" }));
    }

    [Test]
    public async Task TestShellPrintsWarningOfCreateTableAsSelect()
    {
        await using FakeRestNode node = new(ddlBody: WarningReply);

        string output = await RunAsync(node, "CREATE TABLE dst AS SELECT v FROM e AS OF SYSTEM TIME '-2s'");

        Assert.That(Lines(output), Is.EqualTo(new[] { "Query OK, 0 rows affected", $"Warning: {Warning}", "" }));
    }

    // A copy that inserts rows has no warning, and the footer is as before.
    [TestCase("INSERT INTO dst (id, v) SELECT id, v FROM e AS OF SYSTEM TIME '-1s'", "Query OK, 1 rows affected")]
    [TestCase("CREATE TABLE dst AS SELECT v FROM e AS OF SYSTEM TIME '-1s'", "Query OK, 1 rows affected")]
    public async Task TestNoWarningWhenServerSendsNone(string sql, string footer)
    {
        await using FakeRestNode node = new(nonQueryBody: """{"status":"ok","rows":1,"warning":null}""", ddlBody: """{"status":"ok","rows":1}""");

        string output = await RunAsync(node, sql);

        Assert.That(Lines(output), Is.EqualTo(new[] { footer, "" }));
    }

    // The detail of a transaction goes first, then the warning, then the blank line.
    [Test]
    public void TestFooterOrder()
    {
        string output = ConsoleCapture.Capture(() => ResultWriter.WriteQueryOk(TimeSpan.Zero, "Transaction: READ ONLY", "a warning"));

        Assert.That(Lines(output), Is.EqualTo(new[] { "Query OK, 0 rows affected", "Transaction: READ ONLY", "Warning: a warning", "" }));
    }

    // Runs `sql` the way -e runs it, against `node`, and returns what the shell wrote.
    private static async Task<string> RunAsync(FakeRestNode node, string sql)
    {
        string connectionString = $"Endpoint={node.Endpoint};Protocol=rest;Database=va;MaxAutoPrepare=0";
        CamusConnection connection = await ConnectionHelper.OpenAsync(connectionString);
        ShellSession session = new(connection, connectionString, editor: null, history: null, new ResultWriter(null));

        return await ConsoleCapture.CaptureAsync(() => session.ExecuteSql(sql));
    }

    // The lines of the output, with the elapsed time "(00:00:00.01…)" taken off the footer.
    private static string[] Lines(string output)
    {
        return output.Replace("\r\n", "\n").TrimEnd('\n').Split('\n')
            .Select(line => System.Text.RegularExpressions.Regex.Replace(line, @" \(\d\d:\d\d:\d\d(\.\d+)?\)$", ""))
            .Append("")
            .ToArray();
    }
}
