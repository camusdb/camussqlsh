/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Client;
using System.Diagnostics;
using System.Runtime.ExceptionServices;
using System.Text;

// `\stats` shows the disk, the CPU and the memory of the server. The server has no SQL statement for
// these values: it gives them through GET /v1/admin/stats, and through GetNodeStats over gRPC. The
// client picks the one that the connection uses.
//
// A node answers for itself only. So the shell asks each endpoint of the Endpoint= list, and not only
// the next one, as it does for a statement.
internal static class NodeStatsCommand
{
    private readonly record struct Answer(string Endpoint, CamusNodeStats? Stats, Exception? Failure);

    internal static async Task ExecuteAsync(CamusConnection connection, string arguments, ResultWriter results, CancellationToken token)
    {
        if (arguments.Length > 0)
            throw new ShellUsageException("Usage: \\stats");

        Stopwatch stopwatch = Stopwatch.StartNew();

        // At the same time, so a node that does not answer does not delay the others.
        Answer[] answers = await Task.WhenAll(connection.Endpoints.Select(endpoint => AskAsync(connection, endpoint, token)));

        List<CamusNodeStats> nodes = answers.Where(a => a.Stats is not null).Select(a => a.Stats!).ToList();
        List<Answer> failures = answers.Where(a => a.Failure is not null).ToList();

        // With one endpoint, its error stays as it is.
        if (answers.Length == 1 && failures.Count == 1)
            ExceptionDispatchInfo.Throw(failures[0].Failure!);

        if (nodes.Count > 0)
            await NodeStatsReport.Write(results, nodes, stopwatch.Elapsed);

        // The nodes that answered are on the screen already. The error comes after them, so a script
        // that watches a cluster does not end with status 0 when a node is down.
        if (failures.Count > 0)
            throw NoStats(answers.Length, failures);
    }

    private static async Task<Answer> AskAsync(CamusConnection connection, string endpoint, CancellationToken token)
    {
        try
        {
            return new Answer(endpoint, await connection.GetNodeStatsAsync(endpoint, token), Failure: null);
        }
        catch (Exception ex) when (!token.IsCancellationRequested)
        {
            return new Answer(endpoint, Stats: null, ex);
        }
    }

    // The error when a part of the list, or all of it, gave no stats. The message of a server error, such
    // as a missing privilege, does not name the node, so each line starts with the endpoint.
    private static CamusException NoStats(int endpoints, List<Answer> failures)
    {
        StringBuilder message = new($"{failures.Count} of the {endpoints} endpoints gave no stats:");

        foreach (Answer failure in failures)
            message.Append($"\n  {failure.Endpoint}: {EndpointFailover.CodeOf(failure.Failure!)}: {failure.Failure!.Message}");

        return new CamusException(EndpointFailover.CommonCode(failures.Select(f => f.Failure!)), message.ToString());
    }
}
