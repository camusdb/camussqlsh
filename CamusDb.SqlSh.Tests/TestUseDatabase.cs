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

// `use <database>` checks that the database exists before the switch. Before, the shell printed
// "Database changed" for a database that did not exist, and the next statement failed with CADB0010.
// A fake REST node answers SHOW DATABASE as the server does, so the tests need no CamusDB server.
public sealed class TestUseDatabase
{
    private const string DatabaseDoesNotExist = "CADB0010";

    // The server answers SHOW DATABASE on a database that does not exist with HTTP 404 and CADB0010.
    // "locked" is a database that the user cannot read, and "old" is on a server without SHOW DATABASE.
    private static (int Status, string Body)? Respond(FakeRequest request)
    {
        if (request.Path != "/execute-sql-query" || request.Sql != "SHOW DATABASE")
            return null;

        return request.Database switch
        {
            "nowhere" => (404, """{"status":"failed","code":"CADB0010","message":"Database 'nowhere' does not exist"}"""),
            "locked" => (403, """{"status":"failed","code":"CADB0517","message":"Insufficient privilege"}"""),
            "old" => (400, """{"status":"failed","code":"CADB0406","message":"Syntax error"}"""),
            _ => (200, """{"status":"ok","total":1,"columns":[{"name":"database","type":3},{"name":"comment","type":3}],"rows":[["x",""]]}"""),
        };
    }

    [Test]
    public async Task TestUseMissingDatabaseKeepsPrevious()
    {
        await using FakeRestNode node = new(respond: Respond);
        ShellSession session = await NewShellSessionAsync(node);

        CamusException? ex = Assert.ThrowsAsync<CamusException>(() => session.ExecuteStatement("use nowhere", vertical: false));

        Assert.That(ex!.Code, Is.EqualTo(DatabaseDoesNotExist));
        Assert.That(SqlKind.GetConnValue(session.ConnectionString, "Database"), Is.EqualTo("va"));

        await session.ExecuteStatement("SELECT 1 AS x", vertical: false);

        Assert.That(node.Requests("/execute-sql-query")[^1], Is.EqualTo(new FakeRequest("/execute-sql-query", "SELECT 1 AS x", "va")));
    }

    [Test]
    public async Task TestUseExistingDatabaseSwitches()
    {
        await using FakeRestNode node = new(respond: Respond);
        ShellSession session = await NewShellSessionAsync(node);

        await session.ExecuteStatement("USE shop", vertical: false);
        await session.ExecuteStatement("SELECT 1 AS x", vertical: false);

        Assert.That(SqlKind.GetConnValue(session.ConnectionString, "Database"), Is.EqualTo("shop"));
        Assert.That(node.Requests("/execute-sql-query")[^1].Database, Is.EqualTo("shop"));
    }

    // Only CADB0010 stops the switch. A user without SELECT on the database (CADB0517) can still use
    // it for the statements it may run, and a server without SHOW DATABASE switches as before.
    [TestCase("locked")]
    [TestCase("old")]
    public async Task TestUseSwitchesWhenTheCheckCannotTell(string database)
    {
        await using FakeRestNode node = new(respond: Respond);
        ShellSession session = await NewShellSessionAsync(node);

        await session.ExecuteStatement($"use {database}", vertical: false);

        Assert.That(SqlKind.GetConnValue(session.ConnectionString, "Database"), Is.EqualTo(database));
    }

    // -e: the statement after the USE does not run.
    [Test]
    public async Task TestExecuteStopsAtUse()
    {
        await using FakeRestNode node = new(respond: Respond);
        ShellSession session = await NewShellSessionAsync(node);

        CamusException? ex = Assert.ThrowsAsync<CamusException>(() => session.ExecuteSql("USE nowhere; SELECT 1 AS x"));

        Assert.That(ex!.Code, Is.EqualTo(DatabaseDoesNotExist));
        Assert.That(node.Statements("/execute-sql-query"), Is.EqualTo(new[] { "SHOW DATABASE" }));
    }

    // -f: the error names the line of the USE, the exit status is 1, and the next statement does not run.
    [Test]
    public async Task TestScriptStopsAtUseLine()
    {
        await using FakeRestNode node = new(respond: Respond);
        ShellSession session = await NewShellSessionAsync(node);

        string path = Path.Combine(Path.GetTempPath(), $"camus-cli-test-{Guid.NewGuid():N}.sql");
        await File.WriteAllTextAsync(path, "SELECT 1 AS x;\nUSE nowhere;\nINSERT INTO t (id) VALUES (1);\n");

        try
        {
            Environment.ExitCode = 0;

            string output = await ConsoleCapture.CaptureAsync(() => ScriptRunner.RunAsync(session, new Options { File = path }));

            Assert.That(Environment.ExitCode, Is.EqualTo(1));
            Assert.That(output, Does.Contain($"{path}:2"));
            Assert.That(output, Does.Contain("(CADB0010): Database 'nowhere' does not exist"));
            Assert.That(output, Does.Not.Contain("Database changed"));
            Assert.That(node.Count("/execute-sql-non-query"), Is.Zero);
        }
        finally
        {
            Environment.ExitCode = 0;
            File.Delete(path);
        }
    }

    [Test]
    public async Task TestTuiUseMissingDatabaseKeepsPrevious()
    {
        await using FakeRestNode node = new(respond: Respond);
        string connectionString = ConnectionString(node);
        TuiSession session = new(await ConnectionHelper.OpenAsync(connectionString), connectionString);

        CamusException? ex = Assert.ThrowsAsync<CamusException>(() => session.SwitchDatabaseAsync("nowhere"));

        Assert.That(ex!.Code, Is.EqualTo(DatabaseDoesNotExist));
        Assert.That(session.Database, Is.EqualTo("va"));
        Assert.That(SqlKind.GetConnValue(session.ConnectionString, "Database"), Is.EqualTo("va"));
    }

    private static string ConnectionString(FakeRestNode node) =>
        $"Endpoint={node.Endpoint};Protocol=rest;Database=va;MaxAutoPrepare=0";

    private static async Task<ShellSession> NewShellSessionAsync(FakeRestNode node)
    {
        string connectionString = ConnectionString(node);
        CamusConnection connection = await ConnectionHelper.OpenAsync(connectionString);

        return new ShellSession(connection, connectionString, editor: null, history: null, new ResultWriter(null));
    }
}
