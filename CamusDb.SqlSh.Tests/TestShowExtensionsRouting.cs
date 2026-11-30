/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Client;
using NUnit.Framework;

namespace CamusDb.SqlSh.Tests;

// SHOW EXTENSIONS goes with the current database when the session has one. The server then marks the
// build that the database installed as `installed`, and adds the `missing` builds. Before, the shell
// sent it with no database, so each row said `available` and a missing build never showed. A fake
// REST node records the database of each request, so the tests need no CamusDB server.
public sealed class TestShowExtensionsRouting
{
    [TestCase("SHOW EXTENSIONS", true)]
    [TestCase("show  extensions", true)]
    [TestCase("SHOW DATABASES", false)]
    [TestCase("SHOW VARIABLES", false)]
    [TestCase("SHOW TABLES", false)]
    public void TestReadsCurrentDatabase(string sql, bool expected)
    {
        Assert.That(SqlKind.ReadsCurrentDatabase(sql), Is.EqualTo(expected));
    }

    [TestCase("SHOW EXTENSIONS", "Endpoint=http://a;Database=shop", ExpectedResult = false)]
    [TestCase("SHOW EXTENSIONS", "Endpoint=http://a;Database=", ExpectedResult = true)]
    [TestCase("SHOW EXTENSIONS", "Endpoint=http://a", ExpectedResult = true)]
    [TestCase("SHOW DATABASES", "Endpoint=http://a;Database=shop", ExpectedResult = true)]
    [TestCase("SHOW TABLES", "Endpoint=http://a;Database=shop", ExpectedResult = false)]
    public bool TestRunsWithoutDatabase(string sql, string connectionString)
    {
        return SqlKind.RunsWithoutDatabase(sql, connectionString);
    }

    [Test]
    public async Task TestShellSendsCurrentDatabase()
    {
        await using FakeRestNode node = new();
        ShellSession session = await NewShellSessionAsync(node, "shop");

        await session.ExecuteStatement("SHOW EXTENSIONS", vertical: false);

        Assert.That(LastQuery(node), Is.EqualTo(new FakeRequest("/execute-sql-query", "SHOW EXTENSIONS", "shop")));
    }

    // With no current database, SHOW EXTENSIONS still runs, on a connection with no database.
    [Test]
    public async Task TestShellWithoutDatabase()
    {
        await using FakeRestNode node = new();
        ShellSession session = await NewShellSessionAsync(node, database: null);

        await session.ExecuteStatement("SHOW EXTENSIONS", vertical: false);

        Assert.That(LastQuery(node).Sql, Is.EqualTo("SHOW EXTENSIONS"));
        Assert.That(LastQuery(node).Database, Is.Null.Or.Empty);
    }

    // Each other system-level query still goes with no database.
    [Test]
    public async Task TestOtherSystemQueryWithoutDatabase()
    {
        await using FakeRestNode node = new();
        ShellSession session = await NewShellSessionAsync(node, "shop");

        await session.ExecuteStatement("SHOW VARIABLES", vertical: false);

        Assert.That(LastQuery(node).Database, Is.Null.Or.Empty);
    }

    // \export reads the same rows as the statement.
    [Test]
    public async Task TestExportSendsCurrentDatabase()
    {
        await using FakeRestNode node = new();
        ShellSession session = await NewShellSessionAsync(node, "shop");
        string path = Path.Combine(Path.GetTempPath(), $"camus-cli-test-{Guid.NewGuid():N}.csv");

        try
        {
            await session.ExecuteStatement($"\\export csv to {path} SHOW EXTENSIONS", vertical: false);

            Assert.That(LastQuery(node), Is.EqualTo(new FakeRequest("/execute-sql-query", "SHOW EXTENSIONS", "shop")));
            Assert.That(File.Exists(path), Is.True);
        }
        finally
        {
            File.Delete(path);
        }
    }

    private static FakeRequest LastQuery(FakeRestNode node) => node.Requests("/execute-sql-query")[^1];

    private static async Task<ShellSession> NewShellSessionAsync(FakeRestNode node, string? database)
    {
        string connectionString = $"Endpoint={node.Endpoint};Protocol=rest;MaxAutoPrepare=0;Database={database}";
        CamusConnection connection = await ConnectionHelper.OpenAsync(connectionString);

        return new ShellSession(connection, connectionString, editor: null, history: null, new ResultWriter(null));
    }
}
