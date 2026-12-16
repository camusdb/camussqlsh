/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Client;
using System.Diagnostics;
using System.Globalization;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.RegularExpressions;

// `backup restore <leaf-backup-id> to '<folder>' [at '<time>']`: the server writes the data of a backup chain
// to a new folder on its own disk. The running server does not change.
//
// CamusDB.Client leaves the restore out on purpose: an application cannot complete one, because a person must
// then start a server on the new folder. This shell is for that person, so it sends the request itself.
internal static partial class RestoreCommand
{
    internal const string Usage = "Usage: backup restore <leaf-backup-id> to '<folder>' [at '<time>']";

    private static readonly string[] TimeFormats =
    [
        "yyyy-MM-dd HH:mm:ss.FFFFFFFK",
        "yyyy-MM-ddTHH:mm:ss.FFFFFFFK",
        "yyyy-MM-dd HH:mmK",
        "yyyy-MM-ddTHH:mmK",
    ];

    // The time limit of each request comes from BackupTimeout=.
    private static readonly Lazy<HttpClient> Http = new(() => new HttpClient { Timeout = Timeout.InfiniteTimeSpan });

    // `arguments` is the text after `backup`, with the word `restore`.
    internal static async Task ExecuteAsync(CamusConnection connection, string arguments, ResultWriter results)
    {
        RestoreBody body = Parse(arguments);
        Stopwatch stopwatch = Stopwatch.StartNew();

        // A chain that cannot restore stops here, before the server writes a file. This call also logs in
        // when the connection has a user, so AccessToken below is a current token.
        await connection.Backups.GetChainAsync(body.LeafBackupId);

        RestoreReply reply = await SendAsync(connection, body);

        await BackupReport.WriteRestore(results, body.LeafBackupId, reply, stopwatch.Elapsed);
    }

    // Reads the backup id, the folder and the time. The folder is a path on the server, so the server
    // checks it. A time that is 0 is the latest point of the chain.
    internal static RestoreBody Parse(string arguments)
    {
        Match match = ArgumentsPattern().Match(arguments);

        if (!match.Success)
            throw new ShellUsageException(Usage);

        long targetTimeMs = 0;

        if (match.Groups["time"].Success && !TryParseTime(Unquote(match.Groups["time"].Value), out targetTimeMs))
        {
            throw new ShellUsageException(
                $"Not a time: {match.Groups["time"].Value}. Use UTC, as in 2026-12-16 18:13:07.250, or Unix milliseconds.");
        }

        return new RestoreBody(Unquote(match.Groups["id"].Value), Unquote(match.Groups["dir"].Value), targetTimeMs);
    }

    private static async Task<RestoreReply> SendAsync(CamusConnection connection, RestoreBody body)
    {
        CamusConnectionStringBuilder builder = new(connection.ConnectionString);

        using HttpRequestMessage request = new(HttpMethod.Post, builder.GetBackupEndpoint().TrimEnd('/') + "/v1/restore");
        request.Content = new StringContent(JsonSerializer.Serialize(body, RestoreJson.Default.RestoreBody), Encoding.UTF8, "application/json");

        if (connection.AccessToken is { Length: > 0 } token)
            request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);

        using CancellationTokenSource timeout = new(TimeSpan.FromSeconds(builder.BackupTimeout));

        int status;
        string text;

        try
        {
            using HttpResponseMessage response = await Http.Value.SendAsync(request, timeout.Token);

            status = (int)response.StatusCode;
            text = await response.Content.ReadAsStringAsync(timeout.Token);
        }
        catch (OperationCanceledException ex)
        {
            // The server does not stop a restore when the client goes away.
            throw new CamusException("CADB0000",
                $"The server did not answer in {builder.BackupTimeout} seconds. It can still be writing to {body.TargetDir}. " +
                "BackupTimeout= in the connection string sets this limit", ex);
        }
        catch (HttpRequestException ex)
        {
            throw new CamusException("CADB0000", ex.Message, ex);
        }

        RestoreReply? reply = null;

        try
        {
            reply = JsonSerializer.Deserialize(text, RestoreJson.Default.RestoreReply);
        }
        catch (JsonException)
        {
            // Not a reply of CamusDB, for example the error page of a proxy. The HTTP status says more.
        }

        if (status != 200 || reply?.Status != "ok")
            throw new CamusException(reply?.Code ?? "CADB0000", reply?.Message ?? $"The server answered the restore with HTTP {status}");

        return reply;
    }

    // A time with no offset is UTC, as in the output of `backup chain`.
    private static bool TryParseTime(string text, out long epochMs)
    {
        if (long.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out epochMs))
            return epochMs > 0;

        if (!DateTimeOffset.TryParseExact(text, TimeFormats, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out DateTimeOffset time))
            return false;

        epochMs = time.ToUnixTimeMilliseconds();
        return epochMs > 0;
    }

    private static string Unquote(string text)
    {
        return text.Length >= 2 && text[0] is '\'' or '"' or '`' && text[^1] == text[0] ? text[1..^1] : text;
    }

    // The quotes are optional, but a folder with a space in its name needs them. The time is the last
    // argument, so it can have a space without them.
    [GeneratedRegex("""^restore\s+(?<id>\S+)\s+to\s+(?<dir>'[^']+'|"[^"]+"|`[^`]+`|[^\s'"`]\S*)(?:\s+at\s+(?<time>\S.*))?$""",
        RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex ArgumentsPattern();

    [JsonSourceGenerationOptions(JsonSerializerDefaults.Web)]
    [JsonSerializable(typeof(RestoreBody))]
    [JsonSerializable(typeof(RestoreReply))]
    private partial class RestoreJson : JsonSerializerContext
    {
    }
}

// The body of POST /v1/restore.
internal sealed record RestoreBody(string LeafBackupId, string TargetDir, long TargetTimeMs);

// The reply of POST /v1/restore. DataRoot is the folder to start a server on. EntriesApplied counts the log
// entries that the server applied on top of the full backup, so it can be 0. The reply also has
// partitionsRestored, but that counts only the partitions with such entries, so the shell does not show it.
internal sealed record RestoreReply(
    string? Status,
    string? Code,
    string? Message,
    string? DataRoot,
    long EntriesApplied,
    long LastAppliedPhysicalMs);
