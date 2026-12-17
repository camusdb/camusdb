/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.IO;
using System.Net;
using System.Text;
using System.Threading.Tasks;

using NUnit.Framework;
using Microsoft.AspNetCore.Http;

using CamusDB.Core;
using CamusDB.App.Middleware;
using CamusDB.App.Services;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// The requests a page on another site can make a browser send to this node, outside the dashboard.
///
/// <para>With authentication off, every data and DDL route is open to any client that reaches the
/// port. A browser on the operator's machine reaches it too, on behalf of whatever page it shows. A form
/// with <c>enctype="text/plain"</c> sends a body that is valid JSON with no CORS preflight, so before
/// <see cref="ForgedRequestGuard"/> any web page could run SQL on such a node, and a DNS-rebinding page
/// could also read the answers and the node's admin routes.</para>
///
/// <para>Every case runs through the real <see cref="AuthenticationMiddleware"/>, with a null executor:
/// a refused request ends before any credential is read, and an allowed one with authentication off
/// passes straight through.</para>
/// </summary>
[TestFixture]
public class TestForgedRequestGuard
{
    private static readonly CamusDBOptions Off = CamusDBOptions.Default with { AuthenticationEnabled = false, DashboardEnabled = true };

    private static readonly CamusDBOptions On = CamusDBOptions.Default with { AuthenticationEnabled = true, DashboardEnabled = true };

    private const string Sql = "{\"databaseName\":\"appdb\",\"sql\":\"DROP DATABASE appdb\"}";

    /// <summary>A POST as a client that is not a browser sends it: JSON, no origin headers.</summary>
    private static DefaultHttpContext Post(
        string path,
        string? body = Sql,
        string? contentType = "application/json",
        string host = "localhost:5095",
        IPAddress? remote = null)
    {
        DefaultHttpContext http = new();
        http.Connection.RemoteIpAddress = remote ?? IPAddress.Loopback;
        http.Request.Method = "POST";
        http.Request.Path = path;
        http.Request.Host = new HostString(host);
        http.Request.IsHttps = true;

        if (contentType is not null)
            http.Request.ContentType = contentType;

        byte[] bytes = Encoding.UTF8.GetBytes(body ?? "");
        http.Request.Body = new MemoryStream(bytes);
        http.Request.ContentLength = bytes.Length;

        http.Response.Body = new MemoryStream();
        return http;
    }

    private static DefaultHttpContext Get(string path, string host, IPAddress? remote = null)
    {
        DefaultHttpContext http = new();
        http.Connection.RemoteIpAddress = remote ?? IPAddress.Loopback;
        http.Request.Method = "GET";
        http.Request.Path = path;
        http.Request.Host = new HostString(host);
        http.Response.Body = new MemoryStream();
        return http;
    }

    private static DefaultHttpContext FromSite(DefaultHttpContext http, string origin, string? secFetchSite)
    {
        http.Request.Headers.Origin = origin;
        if (secFetchSite is not null)
            http.Request.Headers["Sec-Fetch-Site"] = secFetchSite;
        return http;
    }

    private static async Task<(bool Reached, int Status)> ThroughMiddlewareAsync(HttpContext http, CamusDBOptions options)
    {
        bool reached = false;
        AuthenticationMiddleware middleware = new(_ =>
        {
            reached = true;
            return Task.CompletedTask;
        });

        await middleware.Invoke(http, null!, options);
        return (reached, http.Response.StatusCode);
    }

    private static string BodyOf(HttpContext http)
    {
        http.Response.Body.Position = 0;
        return new StreamReader(http.Response.Body).ReadToEnd();
    }

    // ─── A request body must be JSON ──────────────────────────────────────────

    /// <summary>
    /// The three shapes a page on another site can send without a preflight, each with a body that
    /// parses as JSON. All are refused before the route reads the body, whatever the origin headers say.
    /// </summary>
    [TestCase("text/plain")]
    [TestCase("text/plain; charset=utf-8")]
    [TestCase("application/x-www-form-urlencoded")]
    [TestCase("multipart/form-data; boundary=x")]
    [TestCase(null)]
    public async Task ABodyThatIsNotDeclaredJson_IsRefused(string? contentType)
    {
        foreach (CamusDBOptions options in new[] { Off, On })
        {
            foreach (string path in new[] { "/execute-sql-non-query", "/create-db", "/login" })
            {
                DefaultHttpContext http = Post(path, contentType: contentType);
                Assert.AreEqual((false, 415), await ThroughMiddlewareAsync(http, options), $"{path} {contentType} auth={options.AuthenticationEnabled}");
                StringAssert.Contains(ForgedRequestGuard.JsonOnlyMessage, BodyOf(http));
            }
        }
    }

    [Test]
    public async Task AJsonBodyOrNoBody_Passes()
    {
        Assert.IsTrue((await ThroughMiddlewareAsync(Post("/execute-sql-non-query"), Off)).Reached);
        Assert.IsTrue((await ThroughMiddlewareAsync(Post("/execute-sql-non-query", contentType: "application/json; charset=utf-8"), Off)).Reached);

        // A POST with no body may carry any type, or none: /v1/backups/full takes no body.
        Assert.IsTrue((await ThroughMiddlewareAsync(Post("/v1/backups/full", body: null, contentType: null), Off)).Reached);
        Assert.IsTrue((await ThroughMiddlewareAsync(Post("/v1/backups/full", body: null, contentType: "text/plain"), Off)).Reached);

        // A gRPC call keeps its own type.
        Assert.IsTrue((await ThroughMiddlewareAsync(Post("/CamusSql/ExecuteNonQuery", body: "\0\0\0\0\0", contentType: "application/grpc"), Off)).Reached);

        // With authentication on, an exempt route still passes once its body is JSON.
        Assert.IsTrue((await ThroughMiddlewareAsync(Post("/login", body: "{\"user\":\"u\",\"password\":\"p\"}"), On)).Reached);
    }

    // ─── With authentication off, a write from another site is refused ────────

    [TestCase("https://evil.example", "cross-site")]
    [TestCase("https://evil.example", null)]
    [TestCase("null", "cross-site")]
    [TestCase("http://localhost:5095", "cross-site")]
    [TestCase("http://localhost:5095", "same-site")]
    [TestCase("http://localhost:5095", "SAME-ORIGIN")]
    [TestCase("http://evil.example@localhost:5095", "same-origin")]
    [TestCase("http://localhost:5096", null)]
    public async Task WithAuthenticationOff_AWriteFromAnotherSite_IsRefused(string origin, string? secFetchSite)
    {
        foreach (string path in new[] { "/execute-sql-non-query", "/v1/backups/gc", "/drop-db", "/internal/schema-ddl/drop-table" })
        {
            DefaultHttpContext http = FromSite(Post(path), origin, secFetchSite);
            Assert.AreEqual((false, 403), await ThroughMiddlewareAsync(http, Off), $"{path} {origin} {secFetchSite}");
            StringAssert.Contains(CamusDBErrorCodes.InsufficientPrivilege, BodyOf(http));
        }

        // A form needs no body to reach a route that takes none.
        DefaultHttpContext bodiless = FromSite(Post("/v1/backups/full", body: null, contentType: null), origin, secFetchSite);
        Assert.AreEqual((false, 403), await ThroughMiddlewareAsync(bodiless, Off));
    }

    [Test]
    public async Task WithAuthenticationOff_ASameOriginWriteOrAClientWithoutOriginHeaders_Passes()
    {
        DefaultHttpContext sameOrigin = FromSite(Post("/execute-sql-non-query"), "http://localhost:5095", "same-origin");
        Assert.IsTrue((await ThroughMiddlewareAsync(sameOrigin, Off)).Reached);

        // An API client off loopback: the shape of every driver and of the cluster peers.
        DefaultHttpContext client = Post("/execute-sql-non-query", host: "db1.internal:5095", remote: IPAddress.Parse("10.0.0.9"));
        Assert.IsTrue((await ThroughMiddlewareAsync(client, Off)).Reached);
    }

    /// <summary>With authentication on, a write needs a bearer header, which another site's page cannot add.</summary>
    [Test]
    public async Task WithAuthenticationOn_TheOriginIsLeftToTheBearerCheck()
    {
        DefaultHttpContext login = FromSite(Post("/login", body: "{\"user\":\"u\",\"password\":\"p\"}"), "https://app.example", "cross-site");
        Assert.IsTrue((await ThroughMiddlewareAsync(login, On)).Reached);
    }

    // ─── With authentication off, a DNS-rebinding page is refused ─────────────

    /// <summary>
    /// A page on evil.example whose name now resolves to 127.0.0.1 sends same-origin requests from
    /// loopback. Its writes carry an <c>Origin</c> that matches its own host name; its reads over plain
    /// HTTP carry no origin header at all. Only the host name tells it apart.
    /// </summary>
    [Test]
    public async Task WithAuthenticationOff_ARebindingPage_IsRefused()
    {
        DefaultHttpContext write = FromSite(Post("/execute-sql-query", host: "evil.example:5095"), "http://evil.example:5095", null);
        Assert.AreEqual((false, 403), await ThroughMiddlewareAsync(write, Off));
        StringAssert.Contains(ForgedRequestGuard.LoopbackHostMessage, BodyOf(write));

        foreach (string path in new[]
        {
            "/v1/admin/stats", "/v1/engine-settings", "/v1/version", "/v1/cluster/health", "/v1/cluster/membership",
            "/v1/cluster/placement", "/v1/cluster/backfill-status", "/v1/backups", "/metrics",
        })
        {
            DefaultHttpContext read = Get(path, "evil.example:5095");
            Assert.AreEqual((false, 403), await ThroughMiddlewareAsync(read, Off), path);
        }
    }

    /// <summary>
    /// The rebinding name can point at the node's private address instead. The request then comes from
    /// the network, also when the browser runs on the node's own machine. Its <c>Origin</c> matches its
    /// <c>Host</c>, and only the DNS name in both tells it apart. Every SQL route is a POST, which a
    /// browser always sends with <c>Origin</c>.
    /// </summary>
    [TestCase("attacker.example:5095", "http://attacker.example:5095", null)]
    [TestCase("attacker.example", "http://attacker.example", null)]
    [TestCase("attacker.example:5095", "https://attacker.example:5095", "same-origin")]
    [TestCase("attacker.example:5095", null, "same-origin")]
    [TestCase("192.168.1.20.attacker.example:5095", "http://192.168.1.20.attacker.example:5095", null)]
    [TestCase("localhost.attacker.example:5095", "http://localhost.attacker.example:5095", null)]
    public async Task WithAuthenticationOff_ARebindingPageAtAPrivateAddress_IsRefused(string host, string? origin, string? secFetchSite)
    {
        foreach (string remote in new[] { "192.168.1.20", "::ffff:192.168.1.20", "fd00::9" })
        {
            foreach (string path in new[]
            {
                "/execute-sql-query", "/execute-sql-query-stream", "/execute-sql-non-query", "/execute-sql-ddl",
                "/create-db", "/query", "/v1/restore", "/internal/schema-ddl/drop-table",
            })
            {
                DefaultHttpContext http = Post(path, host: host, remote: IPAddress.Parse(remote));
                if (origin is not null)
                    http.Request.Headers.Origin = origin;
                if (secFetchSite is not null)
                    http.Request.Headers["Sec-Fetch-Site"] = secFetchSite;

                Assert.AreEqual((false, 403), await ThroughMiddlewareAsync(http, Off), $"{path} from {remote}");
                StringAssert.Contains(ForgedRequestGuard.NetworkHostMessage, BodyOf(http));
            }
        }
    }

    /// <summary>
    /// A browser that addressed the node by an address passes: a rebinding page needs a DNS name. So does
    /// one that used <c>localhost</c> and arrives off loopback, as through a published container port.
    /// </summary>
    [TestCase("192.168.1.20:5095")]
    [TestCase("[fd00::20]:5095")]
    [TestCase("localhost:5095")]
    [TestCase("127.0.0.1:5095")]
    public async Task WithAuthenticationOff_ABrowserThatAddressedTheNodeByAddress_Passes(string host)
    {
        DefaultHttpContext http = FromSite(
            Post("/execute-sql-query", host: host, remote: IPAddress.Parse("192.168.1.9")), $"http://{host}", "same-origin");
        Assert.IsTrue((await ThroughMiddlewareAsync(http, Off)).Reached);
    }

    /// <summary>
    /// A client that is not a browser reaches the node by any name: drivers by a service name, and peers
    /// by the names the cluster is configured with.
    /// </summary>
    [Test]
    public async Task WithAuthenticationOff_AClientThatIsNotABrowser_MayUseADnsName()
    {
        foreach (string path in new[] { "/execute-sql-query", "/execute-sql-ddl", "/internal/query-fragment", "/internal/schema-ddl/schema-ack" })
        {
            DefaultHttpContext http = Post(path, host: "camus1:5095", remote: IPAddress.Parse("10.0.0.9"));
            Assert.IsTrue((await ThroughMiddlewareAsync(http, Off)).Reached, path);
        }

        DefaultHttpContext probe = Get("/v1/cluster/membership", "camus1:5095", IPAddress.Parse("10.0.0.9"));
        Assert.IsTrue((await ThroughMiddlewareAsync(probe, Off)).Reached);
    }

    [Test]
    public async Task WithAuthenticationOff_AReadAddressedToLoopbackOrFromTheNetwork_Passes()
    {
        foreach (string host in new[] { "localhost:5095", "127.0.0.1:5095", "[::1]:5095", "LOCALHOST" })
            Assert.IsTrue((await ThroughMiddlewareAsync(Get("/v1/admin/stats", host), Off)).Reached, host);

        // An orchestrator reaches the node by its address. It is off loopback, so its host name is its own.
        DefaultHttpContext orchestrator = Get("/v1/cluster/membership", "10.0.0.4:5095", IPAddress.Parse("10.0.0.9"));
        Assert.IsTrue((await ThroughMiddlewareAsync(orchestrator, Off)).Reached);

        // The liveness routes and the error page carry no data.
        foreach (string path in new[] { "/ping", "/health", "/Error" })
            Assert.IsTrue((await ThroughMiddlewareAsync(Get(path, "evil.example:5095"), Off)).Reached, path);

        // A proxy on this machine that forwards an API client with the public host name: a write with no
        // origin headers.
        DefaultHttpContext proxied = Post("/execute-sql-non-query", host: "db.example.test");
        Assert.IsTrue((await ThroughMiddlewareAsync(proxied, Off)).Reached);
    }

    [Test]
    public async Task WithAuthenticationOn_TheHostIsNotChecked()
    {
        Assert.IsTrue((await ThroughMiddlewareAsync(Get("/ping", "evil.example:5095"), On)).Reached);
        Assert.IsTrue((await ThroughMiddlewareAsync(Get("/v1/cluster/health", "evil.example:5095"), On)).Reached);

        DefaultHttpContext named = FromSite(
            Post("/login", body: "{\"user\":\"u\",\"password\":\"p\"}", host: "db.example.test", remote: IPAddress.Parse("10.0.0.9")),
            "https://db.example.test", "same-origin");
        Assert.IsTrue((await ThroughMiddlewareAsync(named, On)).Reached);
    }

    // ─── The dashboard's sign-in route ────────────────────────────────────────

    /// <summary>
    /// The sign-in route sets the session cookie. A form on another site that signs the operator's
    /// browser in to an account that site controls is refused, as the action routes refuse a forged
    /// cancel or kill. The dashboard's own page sends JSON from its own origin.
    /// </summary>
    [Test]
    public async Task TheDashboardSignIn_RefusesAFormOrAForeignOrigin()
    {
        const string credentials = "{\"user\":\"victim\",\"password\":\"pw\",\"x\":\"=\"}";

        DefaultHttpContext form = FromSite(Post(DashboardSession.SignInRoute, credentials, "text/plain"), "https://evil.example", "cross-site");
        Assert.AreEqual((false, 415), await ThroughMiddlewareAsync(form, On));

        DefaultHttpContext foreign = FromSite(Post(DashboardSession.SignInRoute, credentials), "https://evil.example", "cross-site");
        Assert.AreEqual((false, 403), await ThroughMiddlewareAsync(foreign, On));

        DefaultHttpContext noOrigin = Post(DashboardSession.SignInRoute, credentials);
        Assert.AreEqual((false, 403), await ThroughMiddlewareAsync(noOrigin, On), "a sign-in names its origin");

        DefaultHttpContext trailingSlash = FromSite(Post(DashboardSession.SignInRoute + "/", credentials), "https://evil.example", null);
        Assert.AreEqual((false, 403), await ThroughMiddlewareAsync(trailingSlash, On));

        DefaultHttpContext own = FromSite(Post(DashboardSession.SignInRoute, credentials), "https://localhost:5095", "same-origin");
        Assert.IsTrue((await ThroughMiddlewareAsync(own, On)).Reached);
    }
}
