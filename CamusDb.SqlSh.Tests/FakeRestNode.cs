/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;

namespace CamusDb.SqlSh.Tests;

// A CamusDB node that answers the REST requests of the shell with fixed replies, and keeps each request
// it gets. A test that uses it needs no CamusDB server. Add MaxAutoPrepare=0 to the connection string:
// the node has no prepare endpoint.
internal sealed class FakeRestNode : IAsyncDisposable
{
    private readonly HttpListener listener = new();

    private readonly Task serving;

    private readonly int pingStatus;

    private readonly string pingBody;

    private readonly string nonQueryBody;

    private readonly string ddlBody;

    private readonly Func<FakeRequest, (int Status, string Body)?>? respond;

    private readonly ConcurrentQueue<FakeRequest> requests = new();

    private readonly ConcurrentQueue<(string Path, string Body, string? Authorization)> rawRequests = new();

    // `nonQueryBody` and `ddlBody` replace the replies of /execute-sql-non-query and /execute-sql-ddl,
    // for example to add a warning. `respond` comes first: it gives the reply to a request, or null
    // for the fixed reply. The node serves one request at a time.
    public FakeRestNode(
        int pingStatus = 200,
        string pingBody = """{"status":"ok"}""",
        string nonQueryBody = """{"status":"ok","rows":1}""",
        string ddlBody = """{"status":"ok","rows":0}""",
        Func<FakeRequest, (int Status, string Body)?>? respond = null)
    {
        this.pingStatus = pingStatus;
        this.pingBody = pingBody;
        this.nonQueryBody = nonQueryBody;
        this.ddlBody = ddlBody;
        this.respond = respond;

        Endpoint = $"http://127.0.0.1:{ClosedPort()}";
        listener.Prefixes.Add(Endpoint + "/");
        listener.Start();

        serving = Task.Run(ServeAsync);
    }

    public string Endpoint { get; }

    public int Count(string path) => requests.Count(r => r.Path == path);

    // The SQL of each request to `path`, in the order the node got them.
    public string?[] Statements(string path) => requests.Where(r => r.Path == path).Select(r => r.Sql).ToArray();

    // Each request to `path`, in the order the node got them.
    public FakeRequest[] Requests(string path) => requests.Where(r => r.Path == path).ToArray();

    // The JSON body and the Authorization header of each request to `path`, for the requests that are not SQL.
    public (string Body, string? Authorization)[] RawRequests(string path) =>
        rawRequests.Where(r => r.Path == path).Select(r => (r.Body, r.Authorization)).ToArray();

    // A port that was free a moment ago. Nothing listens on it now.
    public static int ClosedPort()
    {
        TcpListener listener = new(IPAddress.Loopback, 0);
        listener.Start();
        int port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    private async Task ServeAsync()
    {
        while (listener.IsListening)
        {
            HttpListenerContext context;

            try
            {
                context = await listener.GetContextAsync();
            }
            catch (Exception)
            {
                return;
            }

            string path = context.Request.Url!.AbsolutePath;
            string body = await new StreamReader(context.Request.InputStream).ReadToEndAsync();

            FakeRequest request = new(path, ReadField(body, "sql"), ReadField(body, "databaseName"));
            requests.Enqueue(request);
            rawRequests.Enqueue((path, body, context.Request.Headers["Authorization"]));

            (int status, string reply) = respond?.Invoke(request) ?? path switch
            {
                "/ping" => (pingStatus, pingBody),
                "/execute-sql-query" => (200, """{"status":"ok","total":1,"columns":[{"name":"x","type":2}],"rows":[[1]]}"""),
                "/execute-sql-non-query" => (200, nonQueryBody),
                "/execute-sql-ddl" => (200, ddlBody),
                _ => (404, """{"status":"error","code":"CADB0000","message":"Not found"}"""),
            };

            byte[] bytes = Encoding.UTF8.GetBytes(reply);

            try
            {
                context.Response.StatusCode = status;
                context.Response.ContentType = "application/json";
                context.Response.ContentLength64 = bytes.Length;
                await context.Response.OutputStream.WriteAsync(bytes);
                context.Response.Close();
            }
            catch (Exception)
            {
                // The client went away before the reply, for example after a cancel. The node serves
                // the next request.
                context.Response.Abort();
            }
        }
    }

    private static string? ReadField(string body, string name)
    {
        if (string.IsNullOrEmpty(body))
            return null;

        using JsonDocument document = JsonDocument.Parse(body);
        return document.RootElement.TryGetProperty(name, out JsonElement value) ? value.GetString() : null;
    }

    public async ValueTask DisposeAsync()
    {
        listener.Stop();
        listener.Close();
        await serving;
    }
}

// One request that a FakeRestNode got: its path, and the SQL and the database of its JSON body.
internal sealed record FakeRequest(string Path, string? Sql, string? Database);
