/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Client;
using NUnit.Framework;
using System.Text;
using System.Text.Json;

namespace CamusDb.SqlSh.Tests;

// `--format json|yaml` with a `backup` command writes the rows to stdout. Before, the shell ignored the
// format: the table went to stderr, and stdout got nothing.
public sealed class TestBackupFormat
{
    private const string Full = "072fbb2d-cfdc-4713-8941-701ea54c4c6c";
    private const string Incremental = "a8f84658-1f1a-46de-b47e-41f8b3d47cec";

    private const string FullJson = $$"""
        {"backupId":"{{Full}}","type":"Full","actualKind":"Full","createdAtUtc":"2026-12-16T18:13:07.25Z","partitionCount":4,
        "coordinatorNode":"node-1","minRecoverablePhysicalMs":1797444787250,"maxRecoverablePhysicalMs":1797444799999}
        """;

    private const string IncrementalJson = $$"""
        {"backupId":"{{Incremental}}","type":"Incremental","createdAtUtc":"2026-12-16T18:13:20Z","parentBackupId":"{{Full}}","partitionCount":4}
        """;

    private const string SubstitutedJson = $$"""
        {"backupId":"{{Incremental}}","type":"Full","createdAtUtc":"2026-12-16T18:13:20Z","partitionCount":4,
        "requestedKind":"Incremental","actualKind":"Full","substitutionReason":"The parent is too old"}
        """;

    private const string InvalidJson = """{"backupId":"broken","isInvalid":true,"invalidReason":"No manifest"}""";

    [Test]
    public async Task TestList()
    {
        (JsonElement rows, string console) = await RunJsonAsync("backup list", $$"""{"status":"ok","backups":[{{FullJson}},{{IncrementalJson}},{{InvalidJson}}]}""");

        Assert.That(rows.GetArrayLength(), Is.EqualTo(3));
        Assert.That(rows[0].GetRawText(), Is.EqualTo(Indent($$"""
            {"backup_id":"{{Full}}","type":"Full","created_at":"2026-12-16T18:13:07.25Z","parent_backup_id":null,"partitions":4,
            "status":"ok","status_reason":null,"cluster_id":null,"coordinator_node":"node-1"}
            """)));
        Assert.That(rows[1].GetProperty("parent_backup_id").GetString(), Is.EqualTo(Full));

        Assert.That(rows[2].GetProperty("status").GetString(), Is.EqualTo("invalid"));
        Assert.That(rows[2].GetProperty("status_reason").GetString(), Is.EqualTo("No manifest"));
        Assert.That(rows[2].GetProperty("created_at").ValueKind, Is.EqualTo(JsonValueKind.Null));

        // The footer stays on the console, which is stderr with --format. The table does not.
        Assert.That(console, Does.Contain("3 backups in set"));
        Assert.That(console, Does.Not.Contain(Full));
    }

    [Test]
    public async Task TestEmptyListIsDocument()
    {
        (JsonElement rows, _) = await RunJsonAsync("backup list", """{"status":"ok","backups":[]}""");

        Assert.That(rows.GetArrayLength(), Is.Zero);
    }

    [Test]
    public async Task TestListAsYaml()
    {
        (string output, _) = await RunAsync(OutputFormat.Yaml, "backup list", $$"""{"status":"ok","backups":[{{IncrementalJson}}]}""");

        Assert.That(output, Is.EqualTo(
            $"- backup_id: \"{Incremental}\"\n" +
            "  type: \"Incremental\"\n" +
            "  created_at: \"2026-12-16T18:13:20Z\"\n" +
            $"  parent_backup_id: \"{Full}\"\n" +
            "  partitions: 4\n" +
            "  status: \"ok\"\n" +
            "  status_reason: null\n" +
            "  cluster_id: null\n" +
            "  coordinator_node: null\n"));
    }

    // A script can give a limit of the window to `backup restore … at`.
    [Test]
    public async Task TestChainHasWindowThatRestoreTakes()
    {
        (JsonElement rows, _) = await RunJsonAsync($"backup chain {Incremental}", $$"""{"status":"ok","backups":[{{FullJson}},{{IncrementalJson}}]}""");

        string from = rows[0].GetProperty("min_recoverable_at").GetString()!;
        string to = rows[0].GetProperty("max_recoverable_at").GetString()!;

        Assert.That((from, to), Is.EqualTo(("2026-12-16T18:13:07.25Z", "2026-12-16T18:13:19.999Z")));
        Assert.That(RestoreCommand.Parse($"restore {Incremental} to '/data/r' at '{from}'").TargetTimeMs, Is.EqualTo(1797444787250));
        Assert.That(RestoreCommand.Parse($"restore {Incremental} to '/data/r' at '{to}'").TargetTimeMs, Is.EqualTo(1797444799999));
        Assert.That(rows[1].GetProperty("min_recoverable_at").ValueKind, Is.EqualTo(JsonValueKind.Null));
    }

    [TestCase("backup full")]
    [TestCase("backup coordinated")]
    [TestCase($"backup incremental {Full}")]
    public async Task TestTakenBackupIsOneRow(string command)
    {
        (JsonElement rows, string console) = await RunJsonAsync(command, $$"""{"status":"ok","backup":{{SubstitutedJson}}}""");

        Assert.That(rows.GetArrayLength(), Is.EqualTo(1));
        Assert.That(rows[0].GetProperty("backup_id").GetString(), Is.EqualTo(Incremental));
        Assert.That(rows[0].GetProperty("status").GetString(), Is.EqualTo("substituted"));
        Assert.That(rows[0].GetProperty("status_reason").GetString(), Is.EqualTo("The parent is too old"));
        Assert.That(console, Does.Contain("Backup OK"));
    }

    [Test]
    public async Task TestRestore()
    {
        (JsonElement rows, string console) = await RunJsonAsync($"backup restore {Full} to '/data/r'", path => path == "/v1/restore"
            ? """{"status":"ok","dataRoot":"/data/r","entriesApplied":0,"lastAppliedPhysicalMs":0}"""
            : $$"""{"status":"ok","backups":[{{FullJson}}]}""");

        Assert.That(rows[0].GetRawText(), Is.EqualTo(Indent($$"""{"folder":"/data/r","backup_id":"{{Full}}","entries_applied":0,"last_entry_at":null}""")));
        Assert.That(console, Does.Contain("Restore OK"));
    }

    [TestCase("backup gc", "Retention applied")]
    [TestCase("backup gc preview", "Retention preview")]
    public async Task TestGc(string command, string summary)
    {
        (JsonElement rows, string console) = await RunJsonAsync(command, $$"""
            {"status":"ok","applied":{{(command == "backup gc" ? "true" : "false")}},"bytesReclaimed":2048,
            "retentionDeletions":[{"backupId":"{{Full}}","type":"Full","createdAtUtc":"2026-12-16T18:13:07Z","bytes":2048,"reason":"age"}],
            "orphanReclamations":[{"name":"tmp-1","isDirectory":true,"reason":"no manifest"}]}
            """);

        Assert.That(rows[0].GetRawText(), Is.EqualTo(Indent(
            $$"""{"kind":"backup","name":"{{Full}}","type":"Full","created_at":"2026-12-16T18:13:07Z","bytes":2048,"reason":"age"}""")));
        Assert.That(rows[1].GetRawText(), Is.EqualTo(Indent(
            """{"kind":"directory","name":"tmp-1","type":null,"created_at":null,"bytes":null,"reason":"no manifest"}""")));
        Assert.That(console, Does.Contain(summary));
        Assert.That(console, Does.Not.Contain("tmp-1"));
    }

    // Two commands in one -e give two documents, as two queries do.
    [Test]
    public async Task TestTwoCommandsGiveTwoDocuments()
    {
        (string output, _) = await RunAsync(OutputFormat.Yaml, "backup list; backup list", """{"status":"ok","backups":[]}""");

        Assert.That(output, Is.EqualTo("[]\n---\n[]\n"));
    }

    [Test]
    public async Task TestTableStaysWithoutFormat()
    {
        (string output, string console) = await RunAsync(OutputFormat.Table, "backup list", $$"""{"status":"ok","backups":[{{FullJson}}]}""");

        Assert.That(output, Is.Empty);
        Assert.That(console, Does.Contain(Full).And.Contain("1 backups in set"));
    }

    private static Task<(JsonElement Rows, string Console)> RunJsonAsync(string command, string reply) => RunJsonAsync(command, _ => reply);

    private static async Task<(JsonElement Rows, string Console)> RunJsonAsync(string command, Func<string, string> reply)
    {
        (string output, string console) = await RunAsync(OutputFormat.Json, command, reply);

        return (JsonDocument.Parse(output).RootElement, console);
    }

    private static Task<(string Output, string Console)> RunAsync(OutputFormat format, string command, string reply) =>
        RunAsync(format, command, _ => reply);

    // Runs `command` as -e does. Output is what goes to stdout, and Console is the rest.
    private static async Task<(string Output, string Console)> RunAsync(OutputFormat format, string command, Func<string, string> reply)
    {
        await using FakeRestNode node = new(respond: r => r.Path.StartsWith("/v1/") ? (200, reply(r.Path)) : null);

        using MemoryStream stdout = new();
        ResultWriter writer = new(format == OutputFormat.Table ? null : new StructuredResultWriter(format, stdout));
        string connectionString = $"Endpoint={node.Endpoint};Protocol=rest;Database=va;MaxAutoPrepare=0";
        ShellSession session = new(
            new CamusConnection(new CamusConnectionStringBuilder(connectionString)),
            connectionString, editor: null, history: null, writer);

        string console = await ConsoleCapture.CaptureAsync(() => session.ExecuteSql(command));

        return (Encoding.UTF8.GetString(stdout.ToArray()), console);
    }

    // `json` as the writer indents an element of the array.
    private static string Indent(string json)
    {
        using MemoryStream buffer = new();

        using (Utf8JsonWriter writer = new(buffer, new JsonWriterOptions { Indented = true }))
        {
            writer.WriteStartArray();
            JsonDocument.Parse(json).RootElement.WriteTo(writer);
            writer.WriteEndArray();
        }

        return JsonDocument.Parse(buffer.ToArray()).RootElement[0].GetRawText();
    }
}
