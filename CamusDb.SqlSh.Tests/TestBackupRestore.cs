/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Client;
using NUnit.Framework;
using System.Text.Json;

namespace CamusDb.SqlSh.Tests;

// `backup restore <leaf-backup-id> to '<folder>' [at '<time>']` sends POST /v1/restore. Before, the user had
// to send that request by hand.
public sealed class TestBackupRestore
{
    private const string Id = "072fbb2d-cfdc-4713-8941-701ea54c4c6c";
    private const string ChainPath = $"/v1/backups/{Id}/chain";
    private const string RestorePath = "/v1/restore";

    private const string ChainReply = $$"""
        {"status":"ok","backups":[{"backupId":"{{Id}}","type":"Full","createdAtUtc":"2026-12-16T18:13:07Z","partitionCount":4,
        "minRecoverablePhysicalMs":1797444787250,"maxRecoverablePhysicalMs":1797444799999}]}
        """;

    private const string RestoreReply = """
        {"status":"ok","dataRoot":"/data/restored","partitionsRestored":4,"entriesApplied":12,"lastAppliedPhysicalMs":1797444799999,
        "minRecoverablePhysicalMs":1797444787250,"maxRecoverablePhysicalMs":1797444799999,"chain":[]}
        """;

    // 2026-12-16 18:13:07.250 UTC is 1797444787250.
    [TestCase($"restore {Id} to '/data/restored'", "/data/restored", 0)]
    [TestCase($"RESTORE {Id} TO /data/restored", "/data/restored", 0)]
    [TestCase($"restore '{Id}' to \"/data/my backup\"", "/data/my backup", 0)]
    [TestCase($"restore {Id}  to  `/data/a to b at c`", "/data/a to b at c", 0)]
    [TestCase($"restore {Id} to 'C:\\data\\restored'", "C:\\data\\restored", 0)]
    [TestCase($"restore {Id} to '/data/r' at '2026-12-16 18:13:07'", "/data/r", 1797444787000)]
    [TestCase($"restore {Id} to '/data/r' at '2026-12-16 18:13:07.250'", "/data/r", 1797444787250)]
    [TestCase($"restore {Id} to /data/r at 2026-12-16 18:13:07.250", "/data/r", 1797444787250)]
    [TestCase($"restore {Id} to '/data/r' AT '2026-12-16T18:13:07.250Z'", "/data/r", 1797444787250)]
    [TestCase($"restore {Id} to '/data/r' at '2026-12-16 13:13:07.250-05:00'", "/data/r", 1797444787250)]
    [TestCase($"restore {Id} to '/data/r' at '2026-12-16 18:13'", "/data/r", 1797444780000)]
    [TestCase($"restore {Id} to '/data/r' at 1797444787250", "/data/r", 1797444787250)]
    public void TestParse(string arguments, string folder, long targetTimeMs)
    {
        Assert.That(RestoreCommand.Parse(arguments), Is.EqualTo(new RestoreBody(Id, folder, targetTimeMs)));
    }

    [TestCase("restore")]
    [TestCase($"restore {Id}")]
    [TestCase($"restore {Id} /data/r")]
    [TestCase($"restore {Id} to")]
    [TestCase($"restore {Id} to ''")]
    [TestCase($"restore {Id} to '/data/r")]
    [TestCase($"restore {Id} to /data/my backup")]
    [TestCase($"restore {Id} to '/data/r' at")]
    [TestCase($"restore to '/data/r'")]
    public void TestBadArgumentsShowUsage(string arguments)
    {
        ShellUsageException? ex = Assert.Throws<ShellUsageException>(() => RestoreCommand.Parse(arguments));

        Assert.That(ex!.Message, Is.EqualTo("Usage: backup restore <leaf-backup-id> to '<folder>' [at '<time>']"));
    }

    // The order of the day and the month is not clear in 12/11/2026, and a time with no date is a guess.
    [TestCase("12/11/2026 18:13:07")]
    [TestCase("18:13:07")]
    [TestCase("2026-12-16")]
    [TestCase("yesterday")]
    [TestCase("0")]
    [TestCase("-5")]
    public void TestBadTime(string time)
    {
        ShellUsageException? ex = Assert.Throws<ShellUsageException>(() => RestoreCommand.Parse($"restore {Id} to '/data/r' at '{time}'"));

        Assert.That(ex!.Message, Does.StartWith($"Not a time: '{time}'."));
    }

    [Test]
    public async Task TestRequestAndReport()
    {
        await using FakeRestNode node = Node();

        string output = await RunAsync(node, $"backup restore {Id} to '/data/restored' at '2026-12-16 18:13:07.250';");

        (string body, string? authorization) = node.RawRequests(RestorePath).Single();
        JsonElement json = JsonDocument.Parse(body).RootElement;

        Assert.That(json.GetProperty("leafBackupId").GetString(), Is.EqualTo(Id));
        Assert.That(json.GetProperty("targetDir").GetString(), Is.EqualTo("/data/restored"));
        Assert.That(json.GetProperty("targetTimeMs").GetInt64(), Is.EqualTo(1797444787250));
        Assert.That(authorization, Is.Null);

        Assert.That(output, Does.Contain("Folder: /data/restored"));
        Assert.That(output, Does.Contain("Last Entry (UTC): 2026-12-16 18:13:19.999"));
        Assert.That(output, Does.Contain("Restore OK"));
        Assert.That(output, Does.Contain("start it with --data-dir '/data/restored'"));
    }

    // The restore endpoint needs a superuser. The connection logs in at its first request, and the restore
    // must send the same token.
    [Test]
    public async Task TestSendsTokenOfConnection()
    {
        await using FakeRestNode node = Node();

        await RunAsync(node, $"backup restore {Id} to '/data/restored'", "User=root;Password=secret");

        Assert.That(node.Count("/login"), Is.EqualTo(1));
        Assert.That(node.RawRequests(RestorePath).Single().Authorization, Is.EqualTo("Bearer token-1"));
    }

    // A chain that cannot restore stops the command before the server writes a file.
    [Test]
    public async Task TestBadChainStopsRestore()
    {
        await using FakeRestNode node = Node(chain: (422, """{"status":"failed","code":"CADB0704","message":"The chain has no full backup"}"""));

        CamusException? ex = Assert.ThrowsAsync<CamusException>(() => RunAsync(node, $"backup restore {Id} to '/data/restored'"));

        Assert.That(ex!.Code, Is.EqualTo("CADB0704"));
        Assert.That(node.Count(RestorePath), Is.Zero);
    }

    [Test]
    public async Task TestServerErrorKeepsItsCode()
    {
        await using FakeRestNode node = Node(restore: (403, """{"status":"failed","code":"CADB070C","message":"Restore is disabled on this node"}"""));

        CamusException? ex = Assert.ThrowsAsync<CamusException>(() => RunAsync(node, $"backup restore {Id} to '/data/restored'"));

        Assert.That((ex!.Code, ex.Message), Is.EqualTo(("CADB070C", "Restore is disabled on this node")));
    }

    // The server's answer for an unsafe backup directory has no path, so the hint names the setting and the fix.
    [Test]
    public void TestUnsafeBackupDirectoryHint()
    {
        const string message = "The configured backup or restore directory is unsafe (a symlink, or group/world-writable). Restrict it to the server's user and retry. (operation 27856b1f79e8)";

        string output = ConsoleCapture.Capture(() => ErrorReporter.WriteStatementError(new CamusException("CADB070F", message), "backup full"));
        string text = string.Join(' ', output.Replace("\r\n", "\n").Split('\n').Select(line => line.Trim()));

        Assert.That(text, Does.Contain($"CamusException (CADB070F): {message}"));
        Assert.That(text, Does.Contain("kahuna.backup_dir"));
        Assert.That(text, Does.Contain("Run chmod 700 on it"));
    }

    [Test]
    public async Task TestReplyOfProxy()
    {
        await using FakeRestNode node = Node(restore: (502, "<html>Bad Gateway</html>"));

        CamusException? ex = Assert.ThrowsAsync<CamusException>(() => RunAsync(node, $"backup restore {Id} to '/data/restored'"));

        Assert.That(ex!.Message, Does.Contain("HTTP 502"));
    }

    // The server does not stop a restore when the client goes away, so the message must say so.
    [Test]
    public async Task TestTimeout()
    {
        await using FakeRestNode node = Node(delay: TimeSpan.FromSeconds(2));

        CamusException? ex = Assert.ThrowsAsync<CamusException>(() => RunAsync(node, $"backup restore {Id} to '/data/restored'", "BackupTimeout=1"));

        Assert.That(ex!.Message, Does.Contain("did not answer in 1 seconds").And.Contain("/data/restored"));
    }

    [Test]
    public void TestReadOnlyRefusesRestore()
    {
        Assert.That(ReadOnlyGuard.BackupRefusal($"restore {Id} to '/data/r'"), Is.EqualTo("backup restore writes a folder on the server."));
    }

    // The limits of the window are correct times for `at`, so they need their milliseconds.
    [Test]
    public async Task TestWindowOfChainHasMilliseconds()
    {
        await using FakeRestNode node = Node();

        string output = await RunAsync(node, $"backup chain {Id}");

        Assert.That(output, Does.Contain("2026-12-16 18:13:07.250 .. 2026-12-16 18:13:19.999"));
    }

    private static FakeRestNode Node((int, string)? chain = null, (int, string)? restore = null, TimeSpan delay = default)
    {
        return new FakeRestNode(respond: request =>
        {
            switch (request.Path)
            {
                case "/login":
                    return (200, """{"status":"ok","token":"token-1","expiresInSeconds":900}""");

                case ChainPath:
                    return chain ?? (200, ChainReply);

                case RestorePath:
                    Thread.Sleep(delay);
                    return restore ?? (200, RestoreReply);

                default:
                    return null;
            }
        });
    }

    private static async Task<string> RunAsync(FakeRestNode node, string command, string settings = "")
    {
        string connectionString = $"Endpoint={node.Endpoint};Protocol=rest;Database=va;MaxAutoPrepare=0;{settings}";
        ShellSession session = new(
            new CamusConnection(new CamusConnectionStringBuilder(connectionString)),
            connectionString, editor: null, history: null, new ResultWriter(null));

        return await ConsoleCapture.CaptureAsync(() => session.ExecuteSql(command));
    }
}
