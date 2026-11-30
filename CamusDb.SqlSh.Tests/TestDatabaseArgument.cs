/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Client;
using CommandLine;
using NUnit.Framework;

namespace CamusDb.SqlSh.Tests;

// `camus-cli shop -c "Endpoint=…"`: the database argument goes into a -c connection string that has no
// Database= key, or an empty one. Before, the shell used -c only and dropped the argument with no
// warning, so each statement failed with "No database selected". When the argument and -c name
// different databases, the shell stops before it connects.
public sealed class TestDatabaseArgument
{
    private const string Endpoint = "Endpoint=http://localhost:5096;Protocol=grpc";

    // The argument can come before or after -c.
    [TestCase("va", "-c", Endpoint)]
    [TestCase("-c", Endpoint, "va")]
    public void TestArgumentParsesInEitherPlace(params string[] args)
    {
        Options opts = Parse(args);

        Assert.That(opts.Database, Is.EqualTo("va"));
        Assert.That(opts.ConnectionSource, Is.EqualTo(Endpoint));
    }

    [TestCase(Endpoint, "va", ExpectedResult = "va")]
    [TestCase(Endpoint + ";Database=", "va", ExpectedResult = "va")]
    [TestCase(Endpoint + ";Database=va", "va", ExpectedResult = "va")]
    [TestCase(Endpoint + ";Database=va", "VA", ExpectedResult = "va")]
    [TestCase(Endpoint + ";Database=shop", null, ExpectedResult = "shop")]
    [TestCase(Endpoint, null, ExpectedResult = null)]
    [TestCase(Endpoint, "", ExpectedResult = null)]
    [TestCase(Endpoint + ";Database=`order details`;User=app", "x", ExpectedResult = "`order details`")]
    public string? TestDatabaseOfConnectionString(string connectionSource, string? database)
    {
        return SqlKind.GetConnValue(ConnectionSetup.WithDatabaseArgument(connectionSource, database), "Database");
    }

    [TestCase(Endpoint, "va", ExpectedResult = false)]
    [TestCase(Endpoint + ";Database=", "va", ExpectedResult = false)]
    [TestCase(Endpoint + ";Database=va", "va", ExpectedResult = false)]
    [TestCase(Endpoint + ";Database=va", "VA", ExpectedResult = false)]
    [TestCase(Endpoint + ";Database=other", null, ExpectedResult = false)]
    [TestCase(Endpoint + ";Database=other", "va", ExpectedResult = true)]
    public bool TestConflict(string connectionSource, string? database)
    {
        return ConnectionSetup.DatabaseArgumentConflict(connectionSource, database) is not null;
    }

    // The error names both databases.
    [Test]
    public void TestConflictNamesBothDatabases()
    {
        string? conflict = ConnectionSetup.DatabaseArgumentConflict(Endpoint + ";Database=other", "va");

        Assert.That(conflict, Does.Contain("'va'"));
        Assert.That(conflict, Does.Contain("Database=other"));
    }

    // The bug report's commands, against a fake REST node: the statement goes to database va.
    [TestCase(true)]
    [TestCase(false)]
    public async Task TestConnectUsesArgument(bool argumentFirst)
    {
        await using FakeRestNode node = new();
        string connectionSource = $"Endpoint={node.Endpoint};Protocol=rest;MaxAutoPrepare=0";

        Options opts = Parse(argumentFirst ? ["va", "-c", connectionSource] : ["-c", connectionSource, "va"]);

        (CamusConnection Connection, string ConnectionString)? connected = await ConnectionSetup.ConnectAsync(opts, promptForPassword: false);

        Assert.That(connected, Is.Not.Null);

        ShellSession session = new(connected!.Value.Connection, connected.Value.ConnectionString, editor: null, history: null, new ResultWriter(null));
        await session.ExecuteStatement("SELECT COUNT(*) AS n FROM src", vertical: false);

        Assert.That(node.Requests("/execute-sql-query").Single().Database, Is.EqualTo("va"));
    }

    // Different databases: the shell stops before it connects. Program.cs then exits with status 1.
    [Test]
    public async Task TestConflictStopsBeforeConnect()
    {
        await using FakeRestNode node = new();
        Options opts = Parse(["va", "-c", $"Endpoint={node.Endpoint};Protocol=rest;Database=other"]);

        TextWriter stderr = Console.Error;
        StringWriter recorder = new();
        Console.SetError(recorder);

        try
        {
            (CamusConnection Connection, string ConnectionString)? connected = await ConnectionSetup.ConnectAsync(opts, promptForPassword: false);

            Assert.That(connected, Is.Null);
        }
        finally
        {
            Console.SetError(stderr);
        }

        Assert.That(recorder.ToString(), Does.Contain("'va'").And.Contain("Database=other"));
        Assert.That(node.Count("/ping"), Is.Zero);
    }

    // As Program.cs parses the command line.
    private static Options Parse(string[] args)
    {
        return Parser.Default.ParseArguments<Options>(CommandLineArgs.NormalizeBuiltInOptions(args)).Value;
    }
}
