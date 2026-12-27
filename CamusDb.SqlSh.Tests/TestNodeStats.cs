/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDb.SqlSh.Tui;
using CamusDB.Client;
using NUnit.Framework;
using System.Text;
using System.Text.Json;

namespace CamusDb.SqlSh.Tests;

// `\stats` shows the disk, the CPU and the memory of each node of the connection, from
// GET /v1/admin/stats. The server has no SQL statement for these values.
public sealed class TestNodeStats
{
    private const string StatsPath = "/v1/admin/stats";

    private const string Healthy = """
        {"status":"ok",
        "node":{"nodeId":"1","endpoint":"db1:7070","version":"0.21.0","clusterMode":true,"uptimeSeconds":93784,"sampledAtUnixMs":1797444787250},
        "disks":[{"role":"data","path":"/data","mountPoint":"/","totalBytes":10737418240,"freeBytes":6442450944,"availableBytes":5368709120,
        "usedBytes":4294967296,"minFreeDiskBytes":67108864,"belowWatermark":false,"engineBytes":2048},
        {"role":"wal","path":"/wal","mountPoint":"/wal","totalBytes":1073741824,"freeBytes":536870912,"availableBytes":536870912,
        "usedBytes":536870912,"minFreeDiskBytes":0,"belowWatermark":false,"engineBytes":1024}],
        "cpu":{"processCpuPercent":2.527,"processCpuWindowMs":60000,"processorCount":8,"loadAverage1m":3.178,"loadAverage5m":3,"loadAverage15m":2.5},
        "memory":{"processWorkingSetBytes":104857600,"gcHeapBytes":10485760,"gcCommittedBytes":20971520,"gcMemoryLimitBytes":0,
        "hostTotalBytes":8589934592,"hostAvailableBytes":2147483648},
        "errors":[]}
        """;

    // A node that just started on a system with no load average, with a full disk.
    private const string Degraded = """
        {"status":"ok",
        "node":{"nodeId":"","endpoint":"","version":"0.21.0","clusterMode":false,"uptimeSeconds":2,"sampledAtUnixMs":1797444787250},
        "disks":[{"role":"data","path":"/data[1]","mountPoint":"","totalBytes":10737418240,"freeBytes":1048576,"availableBytes":1048576,
        "usedBytes":10736369664,"minFreeDiskBytes":67108864,"belowWatermark":true,"engineBytes":-1}],
        "cpu":{"processCpuPercent":0,"processCpuWindowMs":2000,"processorCount":8,"loadAverage1m":-1,"loadAverage5m":-1,"loadAverage15m":-1},
        "memory":{"processWorkingSetBytes":104857600,"gcHeapBytes":10485760,"gcCommittedBytes":-1,"gcMemoryLimitBytes":1073741824,
        "hostTotalBytes":8589934592,"hostAvailableBytes":2147483648},
        "errors":[{"field":"memory.gc_committed_bytes","message":"no garbage collection has completed yet"}]}
        """;

    private const string Denied = """{"status":"failed","code":"CADB0517","message":"Reading node stats requires the MONITOR privilege"}""";

    [TestCase("\\stats")]
    [TestCase("/stats;")]
    [TestCase("\\STATS\\G")]
    public async Task TestFields(string command)
    {
        await using FakeRestNode node = NewNode(Healthy);

        (string output, string console) = await RunAsync(command, node.Endpoint);

        Assert.That(output, Is.Empty);
        Assert.That(console, Does.StartWith(string.Join(Environment.NewLine,
            $"       Address: {node.Endpoint}",
            "          Node: 1 (cluster, Raft endpoint db1:7070)",
            "       Version: 0.21.0",
            "        Uptime: 1.02:03:04",
            "           CPU: 2.53% of 8 processors, average of 60 s",
            "  Load Average: 3.18, 3.00, 2.50 (1, 5, 15 min)",
            "Process Memory: 100 MB",
            "       GC Heap: 10 MB (20 MB committed, no limit)",
            "   Host Memory: 2 GB available of 8 GB",
            "     Data Disk: 5 GB available of 10 GB",
            "     Data Path: /data (mount point /)",
            "    Data Files: 2 KB",
            "  Minimum Free: 64 MB (writes stop below this)",
            "      WAL Disk: 512 MB available of 1 GB",
            "      WAL Path: /wal (mount point /wal)",
            "     WAL Files: 1 KB",
            "")));
        Assert.That(console, Does.Contain("1 nodes in set").And.Not.Contain("blocked"));

        // The call is not a SQL statement, and the session has no current database.
        Assert.That(node.Count(StatsPath), Is.EqualTo(1));
        Assert.That(node.Count("/execute-sql-query"), Is.Zero);
    }

    [Test]
    public async Task TestUnknownValuesAndFullDisk()
    {
        await using FakeRestNode node = NewNode(Degraded);

        (_, string console) = await RunAsync("\\stats", node.Endpoint);

        Assert.That(console, Does.Contain("Node: unknown (standalone)"));
        Assert.That(console, Does.Contain("CPU: 0% of 8 processors, average of 2 s"));
        Assert.That(console, Does.Contain("Load Average: unknown"));
        Assert.That(console, Does.Contain("GC Heap: 10 MB (unknown committed, limit 1 GB)"));
        Assert.That(console, Does.Contain("Data Files: unknown"));
        Assert.That(console, Does.Contain("Writes are blocked: /data[1] has less than 64 MB available (min_free_disk_bytes)."));
        Assert.That(console, Does.Contain("memory.gc_committed_bytes: no garbage collection has completed yet"));
    }

    [Test]
    public async Task TestJson()
    {
        await using FakeRestNode first = NewNode(Healthy);
        await using FakeRestNode second = NewNode(Degraded);

        (string output, string console) = await RunAsync("\\stats", $"{first.Endpoint},{second.Endpoint}", OutputFormat.Json);

        JsonElement rows = JsonDocument.Parse(output).RootElement;

        Assert.That(rows.GetArrayLength(), Is.EqualTo(2));
        Assert.That(rows[0].GetProperty("address").GetString(), Is.EqualTo(first.Endpoint));
        Assert.That(rows[1].GetProperty("address").GetString(), Is.EqualTo(second.Endpoint));

        Assert.That(rows[0].GetProperty("sampled_at").GetString(), Is.EqualTo("2026-12-16T18:13:07.25Z"));
        Assert.That(rows[0].GetProperty("process_cpu_percent").GetDouble(), Is.EqualTo(2.527));
        Assert.That(rows[0].GetProperty("gc_memory_limit_bytes").GetInt64(), Is.Zero);
        Assert.That(rows[0].GetProperty("disks")[0].GetRawText(), Is.EqualTo(
            """{"role":"data","path":"/data","mount_point":"/","total_bytes":10737418240,"free_bytes":6442450944,"available_bytes":5368709120,"used_bytes":4294967296,"min_free_disk_bytes":67108864,"below_watermark":false,"engine_bytes":2048}"""));
        Assert.That(rows[0].GetProperty("disks")[1].GetProperty("role").GetString(), Is.EqualTo("wal"));
        Assert.That(rows[0].GetProperty("errors").GetArrayLength(), Is.Zero);

        // A value that the node cannot read is null, and not -1.
        Assert.That(rows[1].GetProperty("load_average_1m").ValueKind, Is.EqualTo(JsonValueKind.Null));
        Assert.That(rows[1].GetProperty("gc_committed_bytes").ValueKind, Is.EqualTo(JsonValueKind.Null));
        Assert.That(rows[1].GetProperty("disks")[0].GetProperty("engine_bytes").ValueKind, Is.EqualTo(JsonValueKind.Null));
        Assert.That(rows[1].GetProperty("errors")[0].GetProperty("field").GetString(), Is.EqualTo("memory.gc_committed_bytes"));

        // Each row has the same columns.
        Assert.That(Names(rows[1]), Is.EqualTo(Names(rows[0])));
        Assert.That(console, Does.Contain("2 nodes in set").And.Not.Contain("Address"));
    }

    // The nodes that answered show, and then the error names the other one. So a script fails.
    [Test]
    public async Task TestStoppedNodeOfList()
    {
        await using FakeRestNode node = NewNode(Healthy);
        string stopped = $"http://127.0.0.1:{FakeRestNode.ClosedPort()}";
        CamusException? failure = null;

        string console = await ConsoleCapture.CaptureAsync(async () =>
        {
            failure = Assert.ThrowsAsync<CamusException>(() => NewSession($"{stopped},{node.Endpoint}").ExecuteSql("\\stats"));
            await Task.CompletedTask;
        });

        Assert.That(console, Does.Contain($"Address: {node.Endpoint}").And.Contain("1 nodes in set"));
        Assert.That(failure!.Message, Does.StartWith($"1 of the 2 endpoints gave no stats:\n  {stopped}: "));
    }

    // The message of the server does not name the node, so the shell adds the endpoint. The code stays.
    [Test]
    public async Task TestNoPrivilegeOnEachNode()
    {
        await using FakeRestNode first = NewNode(Denied, 403);
        await using FakeRestNode second = NewNode(Denied, 403);

        CamusException? failure = Assert.ThrowsAsync<CamusException>(() => NewSession($"{first.Endpoint},{second.Endpoint}").ExecuteSql("\\stats"));

        Assert.That(failure!.Code, Is.EqualTo("CADB0517"));
        Assert.That(failure.Message, Does.StartWith("2 of the 2 endpoints gave no stats:"));
        Assert.That(failure.Message, Does.Contain($"{first.Endpoint}: CADB0517: ").And.Contain($"{second.Endpoint}: CADB0517: "));
    }

    [Test]
    public async Task TestErrorOfOneNodeStaysAsItIs()
    {
        await using FakeRestNode node = NewNode(Denied, 403);

        CamusException? failure = Assert.ThrowsAsync<CamusException>(() => NewSession(node.Endpoint).ExecuteSql("\\stats"));

        Assert.That(failure!.Code, Is.EqualTo("CADB0517"));
        Assert.That(failure.Message, Does.StartWith("Reading node stats requires the MONITOR privilege"));
    }

    [Test]
    public async Task TestArgumentIsUsageError()
    {
        await using FakeRestNode node = NewNode(Healthy);

        ShellUsageException? failure = Assert.ThrowsAsync<ShellUsageException>(() => NewSession(node.Endpoint).ExecuteSql("\\stats all"));

        Assert.That(failure!.Message, Is.EqualTo("Usage: \\stats"));
        Assert.That(node.Count(StatsPath), Is.Zero);
    }

    // The command only reads, so --read-only takes it.
    [Test]
    public async Task TestReadOnly()
    {
        await using FakeRestNode node = NewNode(Healthy);

        await ConsoleCapture.CaptureAsync(() => NewSession(node.Endpoint, readOnly: true).ExecuteSql("\\stats"));

        Assert.That(node.Count(StatsPath), Is.EqualTo(1));
    }

    [Test]
    public async Task TestTuiSendsUserToPrompt()
    {
        await using FakeRestNode node = NewNode(Healthy);
        string connectionString = $"Endpoint={node.Endpoint};Protocol=rest;MaxAutoPrepare=0";

        TuiSession session = new(new CamusConnection(new CamusConnectionStringBuilder(connectionString)), connectionString);
        TuiContext context = new(_ => "");
        StatementRunner runner = new(session, context, new CatalogPane(session, context, completion: null), completion: null);
        RunLog log = new();

        await runner.RunStatementAsync(new ResultView(context), "\\stats", log, CancellationToken.None);

        Assert.That(log.Entries.Single().Text, Is.EqualTo("\\stats is only available at the prompt, not in --tui"));
        Assert.That(node.Count(StatsPath), Is.Zero);
    }

    [TestCase("\\stats", ExpectedResult = true)]
    [TestCase(" /stats ;", ExpectedResult = true)]
    [TestCase("\\statsx", ExpectedResult = false)]
    [TestCase("stats", ExpectedResult = false)]
    [TestCase("SHOW ENGINE STATS", ExpectedResult = false)]
    public bool TestIsNodeStatsCommand(string sql) => SqlKind.IsNodeStatsCommand(sql, out _);

    private static string[] Names(JsonElement row) => row.EnumerateObject().Select(p => p.Name).ToArray();

    private static FakeRestNode NewNode(string stats, int status = 200) =>
        new(respond: r => r.Path == StatsPath ? (status, stats) : null);

    // A session with no current database, as -e has it. `endpoints` is the Endpoint= list.
    private static ShellSession NewSession(string endpoints, ResultWriter? writer = null, bool readOnly = false)
    {
        string connectionString = $"Endpoint={endpoints};Protocol=rest;MaxAutoPrepare=0";

        return new ShellSession(
            new CamusConnection(new CamusConnectionStringBuilder(connectionString)),
            connectionString, editor: null, history: null, writer ?? new ResultWriter(null), readOnly);
    }

    // Output is what goes to stdout with --format, and Console is the rest.
    private static async Task<(string Output, string Console)> RunAsync(string command, string endpoints, OutputFormat format = OutputFormat.Table)
    {
        using MemoryStream stdout = new();
        ResultWriter writer = new(format == OutputFormat.Table ? null : new StructuredResultWriter(format, stdout));

        string console = await ConsoleCapture.CaptureAsync(() => NewSession(endpoints, writer).ExecuteSql(command));

        return (Encoding.UTF8.GetString(stdout.ToArray()), console);
    }
}
