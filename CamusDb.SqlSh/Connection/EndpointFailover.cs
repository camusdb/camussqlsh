/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Text;
using System.Text.RegularExpressions;
using CamusDB.Client;

// Failover over the nodes of an Endpoint= list.
//
// The client sends each request to the next endpoint of the list. When it cannot connect to an
// endpoint, it sets that endpoint aside for 30 s, and the next requests go to the other endpoints. But
// the client does not send the failed request again: that request fails. The shell sends it again
// here. It does that only for a request that did not reach a server, so a statement cannot run twice.
internal static partial class EndpointFailover
{
    // The client's code for a request that did not reach a server. The gRPC transport gives it when it
    // cannot connect to the endpoint.
    private const string EndpointUnreachable = CamusClientErrorCodes.EndpointUnreachable;

    // The client's code for a transport failure that has no server code. It also covers a request that
    // went out and then lost its connection, so the code alone does not tell whether the server ran it.
    private const string TransportFailure = "CADB0000";

    // Over REST, the client gives a failed connect as CADB0000, with the text of the HTTP client:
    //
    //   Call failed. Connection refused (localhost:7899): POST http://localhost:7899/execute-sql-query
    //
    // The "(host:port)" right after the reason is in the text of a failed connect only. A request that
    // went out and then failed reads "Call failed. Unable to write data to the transport connection: …"
    // or "Call timed out", and does not match.
    [GeneratedRegex(@"^Call failed\. (?<reason>[^():]+) \([^()\s]+\): [A-Z]+ ", RegexOptions.CultureInvariant)]
    private static partial Regex RestConnectFailure();

    // The reasons of a failed connect, as the operating system gives them.
    private static readonly string[] ConnectFailureReasons =
    [
        "Connection refused",                       // Linux and macOS
        "actively refused",                         // Windows
        "No route to host",
        "Network is unreachable",
        "Host is unreachable",
        "nodename nor servname provided",           // macOS, unknown host
        "Name or service not known",                // Linux, unknown host
        "No such host is known",                    // Windows, unknown host
        "Temporary failure in name resolution",
    ];

    // True when `ex` tells that the request did not reach a server. Then the shell can send it again.
    internal static bool IsNeverSent(Exception ex)
    {
        if (ex is not CamusException camus)
            return false;

        if (camus.Code == EndpointUnreachable)
            return true;

        if (camus.Code != TransportFailure)
            return false;

        Match match = RestConnectFailure().Match(camus.Message);
        if (!match.Success)
            return false;

        string reason = match.Groups["reason"].Value;
        return ConnectFailureReasons.Any(r => reason.Contains(r, StringComparison.OrdinalIgnoreCase));
    }

    // True when a ping can go to the next endpoint after `ex`. A ping changes nothing, so each failure of
    // the transport counts, also a time-out. A server code stops the search: a node answered, and the
    // next node gives the same answer to the same credentials.
    internal static bool CanTryNextEndpoint(Exception ex)
    {
        return ex is not CamusException camus || camus.Code is EndpointUnreachable or TransportFailure;
    }

    // Runs `send`. When it fails before it reached a server, runs it again. The client set the failed
    // endpoint aside, so the next send goes to another endpoint of the list. There is one send for each
    // endpoint at most.
    //
    // In a transaction there is no second send. The transaction stays on the node that started it, so
    // a second send goes to the same node.
    //
    // `onRetry` gets the failure before each new send. Without it, the shell writes a warning to stderr.
    internal static async Task<T> RunAsync<T>(
        CamusConnection connection,
        CamusTransaction? transaction,
        Func<Task<T>> send,
        CancellationToken token,
        Action<Exception>? onRetry = null)
    {
        for (int sent = 1; ; sent++)
        {
            try
            {
                return await send();
            }
            catch (Exception ex) when (transaction is null
                                       && !token.IsCancellationRequested
                                       && IsNeverSent(ex)
                                       && sent < connection.Endpoints.Count)
            {
                (onRetry ?? WriteRetryWarning)(ex);
            }
        }
    }

    internal static Task RunAsync(
        CamusConnection connection,
        CamusTransaction? transaction,
        Func<Task> send,
        CancellationToken token,
        Action<Exception>? onRetry = null)
    {
        return RunAsync(connection, transaction, async () =>
        {
            await send();
            return true;
        }, token, onRetry);
    }

    // The error when no endpoint of the list answered the ping. It names each endpoint, and gives each
    // failure on its own line. Each failure names its endpoint too.
    internal static CamusException NoEndpointAnswered(IReadOnlyList<string> endpoints, IReadOnlyList<Exception> failures)
    {
        StringBuilder message = new($"None of the {endpoints.Count} endpoints answered ({string.Join(", ", endpoints)}):");

        foreach (Exception failure in failures)
            message.Append($"\n  {CodeOf(failure)}: {failure.Message}");

        return new CamusException(CommonCode(failures), message.ToString());
    }

    // One code for all the failures stays. Different codes become the code of a transport failure.
    internal static string CommonCode(IEnumerable<Exception> failures)
    {
        List<string?> codes = failures.Select(f => (f as CamusException)?.Code).Distinct().ToList();

        return codes is [{ } only] ? only : TransportFailure;
    }

    internal static string CodeOf(Exception ex)
    {
        return ex is CamusException camus ? camus.Code : ex.GetType().Name;
    }

    // To stderr, as the other warnings of the shell, so the output of a script stays the same.
    private static void WriteRetryWarning(Exception ex)
    {
        Console.Error.WriteLine(
            $"Warning: {ex.Message.TrimEnd('.')}. The statement did not reach a server, so the shell sends it to the next endpoint.");
    }
}
