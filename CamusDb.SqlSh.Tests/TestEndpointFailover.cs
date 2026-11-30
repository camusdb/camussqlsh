/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Client;
using NUnit.Framework;

namespace CamusDb.SqlSh.Tests;

// An Endpoint= list with a stopped node. The shell pings the endpoints in turn until one answers, and it
// sends a statement again to the next endpoint when the statement did not reach a server.
//
// The tests need no CamusDB server. A small REST node in this process answers the requests, and a
// closed port is the stopped node.
public sealed class TestEndpointFailover
{
    // Nothing listens on port 1, so each request to it fails to connect.
    private const string StoppedNode = "http://127.0.0.1:1";

    [Test]
    public async Task TestOpenSkipsStoppedFirstNode()
    {
        await using FakeRestNode node = new();
        string connectionString = ConnectionString(StoppedNode, node.Endpoint);

        CamusConnection connection = await ConnectionHelper.OpenAsync(connectionString);
        ShellSession session = NewShellSession(connection, connectionString);

        await session.ExecuteSql("SELECT 1 AS x");

        Assert.That(node.Count("/ping"), Is.EqualTo(1));
        Assert.That(node.Statements("/execute-sql-query"), Is.EqualTo(new[] { "SELECT 1 AS x" }));
    }

    // The startup ping goes to the first node, so the first statement goes to the stopped second node.
    [Test]
    public async Task TestStatementsFailOverFromStoppedSecondNode()
    {
        await using FakeRestNode node = new();
        string connectionString = ConnectionString(node.Endpoint, StoppedNode);

        CamusConnection connection = await ConnectionHelper.OpenAsync(connectionString);
        ShellSession session = NewShellSession(connection, connectionString);

        await session.ExecuteSql("SELECT 1 AS x; SELECT 2 AS y; SELECT 3 AS z");

        Assert.That(node.Statements("/execute-sql-query"), Is.EqualTo(new[] { "SELECT 1 AS x", "SELECT 2 AS y", "SELECT 3 AS z" }));
    }

    // -f runs the statements of a file one at a time through ExecuteStatement.
    [Test]
    public async Task TestScriptFailsOverFromStoppedSecondNode()
    {
        await using FakeRestNode node = new();
        string connectionString = ConnectionString(node.Endpoint, StoppedNode);

        CamusConnection connection = await ConnectionHelper.OpenAsync(connectionString);
        ShellSession session = NewShellSession(connection, connectionString);

        await foreach (SqlStatement statement in SqlScript.ReadStatements(new StringReader("SELECT 1 AS x;\nSELECT 2 AS y;\nSELECT 3 AS z;\n")))
            await session.ExecuteStatement(statement.Sql, statement.Vertical);

        Assert.That(node.Statements("/execute-sql-query"), Is.EqualTo(new[] { "SELECT 1 AS x", "SELECT 2 AS y", "SELECT 3 AS z" }));
    }

    // A write that did not reach a server goes to the next node one time. It runs one time only.
    [Test]
    public async Task TestWriteRunsOnceAfterFailover()
    {
        await using FakeRestNode node = new();
        string connectionString = ConnectionString(node.Endpoint, StoppedNode);

        CamusConnection connection = await ConnectionHelper.OpenAsync(connectionString);
        ShellSession session = NewShellSession(connection, connectionString);

        await session.ExecuteSql("INSERT INTO t (id) VALUES (1); INSERT INTO t (id) VALUES (2)");

        Assert.That(node.Statements("/execute-sql-non-query"), Is.EqualTo(new[] { "INSERT INTO t (id) VALUES (1)", "INSERT INTO t (id) VALUES (2)" }));
    }

    [TestCase("rest")]
    [TestCase("grpc")]
    public void TestNoEndpointAnsweredNamesEachEndpoint(string protocol)
    {
        string otherStoppedNode = $"http://127.0.0.1:{FakeRestNode.ClosedPort()}";
        string connectionString = ConnectionString(StoppedNode, otherStoppedNode, protocol);

        CamusException? ex = Assert.ThrowsAsync<CamusException>(() => ConnectionHelper.OpenAsync(connectionString));

        string[] lines = ex!.Message.Split('\n');

        Assert.That(lines[0], Is.EqualTo($"None of the 2 endpoints answered ({StoppedNode}, {otherStoppedNode}):"));
        Assert.That(lines, Has.Length.EqualTo(3));
        Assert.That(lines[1], Does.Contain("127.0.0.1:1"));
        Assert.That(lines[2], Does.Contain(otherStoppedNode["http://".Length..]));

        if (protocol == "grpc")
            Assert.That(ex.Code, Is.EqualTo(CamusClientErrorCodes.EndpointUnreachable));
    }

    // With one endpoint, the error is the error of the client, as before.
    [Test]
    public void TestSingleStoppedEndpointKeepsItsError()
    {
        CamusException? ex = Assert.ThrowsAsync<CamusException>(
            () => ConnectionHelper.OpenAsync($"Endpoint={StoppedNode};Protocol=grpc;Database=va"));

        Assert.That(ex!.Code, Is.EqualTo(CamusClientErrorCodes.EndpointUnreachable));
        Assert.That(ex.Message, Does.StartWith($"Endpoint {StoppedNode} could not be reached"));
    }

    // A node that answers with a server code stops the search. The next node gives the same answer to the
    // same credentials, and each try is one more failed login on the server.
    [Test]
    public async Task TestServerCodeStopsTheSearch()
    {
        await using FakeRestNode refusing = new(pingStatus: 401, pingBody: """{"status":"error","code":"CADB0516","message":"Not authenticated"}""");
        await using FakeRestNode node = new();

        CamusException? ex = Assert.ThrowsAsync<CamusException>(
            () => ConnectionHelper.OpenAsync(ConnectionString(refusing.Endpoint, node.Endpoint)));

        Assert.That(ex!.Code, Is.EqualTo("CADB0516"));
        Assert.That(node.Count("/ping"), Is.Zero);
    }

    // The gRPC transport gives CADB0001 when it cannot connect, and the shell reads that as not sent.
    [Test]
    public void TestGrpcConnectFailureIsNeverSent()
    {
        CamusConnection connection = new(new CamusConnectionStringBuilder($"Endpoint={StoppedNode};Protocol=grpc;Database=va"));

        CamusException? ex = Assert.ThrowsAsync<CamusException>(() => connection.CreatePingCommand().ExecuteNonQueryAsync());

        Assert.That(EndpointFailover.IsNeverSent(ex!), Is.True);
    }

    [Test]
    public void TestRestConnectFailureIsNeverSent()
    {
        CamusConnection connection = new(new CamusConnectionStringBuilder($"Endpoint={StoppedNode};Protocol=rest;Database=va"));

        CamusException? ex = Assert.ThrowsAsync<CamusException>(() => connection.CreatePingCommand().ExecuteNonQueryAsync());

        Assert.That(EndpointFailover.IsNeverSent(ex!), Is.True, ex!.Message);
    }

    [TestCase("CADB0001", "Endpoint http://10.0.0.1:5096 could not be reached: Error connecting to subchannel.", true)]
    [TestCase("CADB0000", "Call failed. Connection refused (localhost:7899): POST http://localhost:7899/execute-sql-query", true)]
    [TestCase("CADB0000", "Call failed. Connection refused ([::1]:7899): POST http://[::1]:7899/execute-sql-query", true)]
    [TestCase("CADB0000", "Call failed. No connection could be made because the target machine actively refused it. (db:5095): POST http://db:5095/execute-sql-query", true)]
    [TestCase("CADB0000", "Call failed. nodename nor servname provided, or not known (db.invalid:5095): GET http://db.invalid:5095/ping", true)]
    [TestCase("CADB0000", "Call failed. No route to host (10.0.0.9:5095): POST http://10.0.0.9:5095/execute-sql-non-query", true)]
    // The request went out, and then the connection failed. The server can have run it.
    [TestCase("CADB0000", "Call failed. Unable to write data to the transport connection: No route to host.: POST http://10.0.0.9:5095/execute-sql-non-query", false)]
    [TestCase("CADB0000", "Call failed. Connection reset by peer (10.0.0.9:5095): POST http://10.0.0.9:5095/execute-sql-non-query", false)]
    [TestCase("CADB0000", "Call timed out: POST http://10.0.0.9:5095/execute-sql-non-query", false)]
    [TestCase("CADB0000", "Endpoint http://10.0.0.1:5096: Error reading next message. IOException: Connection reset by peer", false)]
    // A server code: the server answered.
    [TestCase("CADB0516", "Connection refused by the server", false)]
    public void TestIsNeverSent(string code, string message, bool neverSent)
    {
        Assert.That(EndpointFailover.IsNeverSent(new CamusException(code, message)), Is.EqualTo(neverSent));
    }

    [Test]
    public void TestCanTryNextEndpoint()
    {
        Assert.That(EndpointFailover.CanTryNextEndpoint(new CamusException("CADB0001", "could not be reached")), Is.True);
        Assert.That(EndpointFailover.CanTryNextEndpoint(new CamusException("CADB0000", "Call timed out: GET http://db:5095/ping")), Is.True);
        Assert.That(EndpointFailover.CanTryNextEndpoint(new TimeoutException()), Is.True);
        Assert.That(EndpointFailover.CanTryNextEndpoint(new CamusException("CADB0516", "Not authenticated")), Is.False);
        Assert.That(EndpointFailover.CanTryNextEndpoint(new CamusException("CADB0519", "Credentials over plaintext")), Is.False);
    }

    // One send for each endpoint at most, and then the last failure stays.
    [TestCase(1, 1)]
    [TestCase(3, 3)]
    public void TestOneSendForEachEndpoint(int endpoints, int expectedSends)
    {
        CamusConnection connection = NewConnection(endpoints);
        int sends = 0;
        int warnings = 0;

        Assert.ThrowsAsync<CamusException>(() => EndpointFailover.RunAsync(connection, transaction: null, () =>
        {
            sends++;
            throw new CamusException("CADB0001", $"Endpoint {sends} could not be reached");
        }, CancellationToken.None, _ => warnings++));

        Assert.That(sends, Is.EqualTo(expectedSends));
        Assert.That(warnings, Is.EqualTo(expectedSends - 1));
    }

    [Test]
    public async Task TestSecondSendReturnsItsResult()
    {
        CamusConnection connection = NewConnection(2);
        int sends = 0;

        int result = await EndpointFailover.RunAsync(connection, transaction: null, () =>
        {
            if (++sends == 1)
                throw new CamusException("CADB0001", "could not be reached");

            return Task.FromResult(42);
        }, CancellationToken.None, _ => { });

        Assert.That(result, Is.EqualTo(42));
        Assert.That(sends, Is.EqualTo(2));
    }

    // A failure that can come after the request went out is not sent again.
    [Test]
    public void TestUnknownOutcomeIsNotSentAgain()
    {
        CamusConnection connection = NewConnection(2);
        int sends = 0;

        Assert.ThrowsAsync<CamusException>(() => EndpointFailover.RunAsync(connection, transaction: null, () =>
        {
            sends++;
            throw new CamusException("CADB0000", "Endpoint http://a: Error reading next message");
        }, CancellationToken.None, _ => { }));

        Assert.That(sends, Is.EqualTo(1));
    }

    // The transaction stays on the node that started it, so a statement in it is not sent again.
    [Test]
    public async Task TestNoSecondSendInTransaction()
    {
        CamusConnection connection = NewConnection(2);
        connection.DefaultTransactionOptions = new CamusTransactionOptions { DeferBegin = true };

        CamusTransaction transaction = await connection.BeginTransactionAsync();
        int sends = 0;

        Assert.ThrowsAsync<CamusException>(() => EndpointFailover.RunAsync(connection, transaction, () =>
        {
            sends++;
            throw new CamusException("CADB0001", "could not be reached");
        }, CancellationToken.None, _ => { }));

        Assert.That(sends, Is.EqualTo(1));
    }

    // After ESC or Ctrl+C, the shell does not send the statement again.
    [Test]
    public void TestNoSecondSendAfterCancel()
    {
        CamusConnection connection = NewConnection(2);
        using CancellationTokenSource cancel = new();
        int sends = 0;

        Assert.ThrowsAsync<CamusException>(() => EndpointFailover.RunAsync(connection, transaction: null, () =>
        {
            sends++;
            cancel.Cancel();
            throw new CamusException("CADB0001", "could not be reached");
        }, cancel.Token, _ => { }));

        Assert.That(sends, Is.EqualTo(1));
    }

    private static string ConnectionString(string first, string second, string protocol = "rest")
    {
        // MaxAutoPrepare=0 keeps the statements off the prepare endpoint, which the fake node does not have.
        return $"Endpoint={first},{second};Protocol={protocol};Database=va;MaxAutoPrepare=0";
    }

    private static CamusConnection NewConnection(int endpoints)
    {
        string list = string.Join(",", Enumerable.Range(0, endpoints).Select(i => $"http://127.0.0.1:{FakeRestNode.ClosedPort()}"));
        return new CamusConnection(new CamusConnectionStringBuilder($"Endpoint={list};Database=va"));
    }

    private static ShellSession NewShellSession(CamusConnection connection, string connectionString) =>
        new(connection, connectionString, editor: null, history: null, new ResultWriter(null));
}
