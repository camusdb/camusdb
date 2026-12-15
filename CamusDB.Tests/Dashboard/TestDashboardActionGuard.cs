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

namespace CamusDB.Tests.Dashboard;

/// <summary>
/// The request-forgery rules of the dashboard's action routes, which cancel a query and kill a
/// transaction.
///
/// <para>These are the first routes that accept the session cookie and change state. A browser
/// attaches the cookie by itself, so every shape of request another site's page can send must be
/// refused: a form post, a <c>text/plain</c> fetch, a fetch from a foreign origin, a request that names
/// no origin, and, with authentication off, a DNS-rebinding page whose origin matches its own host
/// name.</para>
///
/// <para>The rule set is tested as a function, and then through the real
/// <see cref="AuthenticationMiddleware"/>, to show that a refused request never reaches the next
/// component and that the check runs before any credential is read.</para>
/// </summary>
[TestFixture]
public class TestDashboardActionGuard
{
    private const string Kill = "/v1/dashboard/transactions/kill";

    /// <summary>A request as the dashboard's own page sends it from https://db.example.test.</summary>
    private static DefaultHttpContext SameOrigin(string host = "db.example.test", string origin = "https://db.example.test")
    {
        DefaultHttpContext http = new();
        http.Connection.RemoteIpAddress = IPAddress.Loopback;
        http.Request.Method = "POST";
        http.Request.Path = Kill;
        http.Request.Scheme = "https";
        http.Request.Host = new HostString(host);
        http.Request.ContentType = "application/json";
        http.Request.Headers.Origin = origin;
        http.Request.Headers["Sec-Fetch-Site"] = "same-origin";
        http.Request.Body = new MemoryStream(Encoding.UTF8.GetBytes("{\"transactionId\":\"0123456789-t1.2\"}"));
        http.Response.Body = new MemoryStream();
        return http;
    }

    private static int? Refused(HttpContext http, bool authenticationEnabled = true) =>
        DashboardSession.RefuseForgedAction(http.Request, authenticationEnabled)?.StatusCode;

    // ─── The rules ────────────────────────────────────────────────────────────

    [Test]
    public void SameOriginJson_IsAllowed()
    {
        Assert.IsNull(Refused(SameOrigin()));

        // Without Origin, Sec-Fetch-Site alone vouches for the request.
        DefaultHttpContext noOrigin = SameOrigin();
        noOrigin.Request.Headers.Remove("Origin");
        Assert.IsNull(Refused(noOrigin));

        // With Origin, a browser too old to send Sec-Fetch-Site is still served.
        DefaultHttpContext noFetchMetadata = SameOrigin();
        noFetchMetadata.Request.Headers.Remove("Sec-Fetch-Site");
        Assert.IsNull(Refused(noFetchMetadata));

        // A charset parameter is part of an ordinary JSON type.
        DefaultHttpContext charset = SameOrigin();
        charset.Request.ContentType = "application/json; charset=utf-8";
        Assert.IsNull(Refused(charset));
    }

    /// <summary>
    /// Behind a proxy that ends TLS the request arrives as plain HTTP while the page's origin is
    /// https. The origin is compared by host and port, so that deployment works.
    /// </summary>
    [Test]
    public void OriginIsComparedByHostAndPort_NotByTheSchemeOfTheLastHop()
    {
        DefaultHttpContext proxied = SameOrigin();
        proxied.Request.Scheme = "http";
        Assert.IsNull(Refused(proxied));

        Assert.IsNull(Refused(SameOrigin(host: "db.example.test:8443", origin: "https://db.example.test:8443")));
        Assert.IsNull(Refused(SameOrigin(host: "DB.Example.Test", origin: "https://db.example.test")));

        Assert.AreEqual(403, Refused(SameOrigin(host: "db.example.test:8443", origin: "https://db.example.test")));
        Assert.AreEqual(403, Refused(SameOrigin(host: "db.example.test", origin: "https://db.example.test:8443")));
    }

    [Test]
    public void AnythingButPost_IsRefused()
    {
        foreach (string method in new[] { "GET", "PUT", "DELETE", "PATCH" })
        {
            DefaultHttpContext http = SameOrigin();
            http.Request.Method = method;
            Assert.AreEqual(405, Refused(http), method);
        }
    }

    /// <summary>
    /// An HTML form can send only these types, and a cross-site <c>fetch</c> can send them without a
    /// preflight. Refusing every type but JSON closes both.
    /// </summary>
    [TestCase("application/x-www-form-urlencoded")]
    [TestCase("multipart/form-data; boundary=x")]
    [TestCase("text/plain")]
    [TestCase("text/plain; charset=utf-8")]
    [TestCase("application/json-seq")]
    [TestCase("")]
    public void AFormOrSimpleRequestBody_IsRefused(string contentType)
    {
        DefaultHttpContext http = SameOrigin();
        http.Request.ContentType = contentType;
        Assert.AreEqual(415, Refused(http));
    }

    [TestCase("https://attacker.example")]
    [TestCase("https://db.example.test.attacker.example")]
    [TestCase("null")]
    [TestCase("file://")]
    [TestCase("https://db.example.test/path")]
    [TestCase("https://attacker.example@db.example.test")]
    public void AForeignOrOpaqueOrigin_IsRefused(string origin)
    {
        Assert.AreEqual(403, Refused(SameOrigin(origin: origin)));
    }

    [Test]
    public void NoOriginAndNoFetchMetadata_IsRefused()
    {
        DefaultHttpContext http = SameOrigin();
        http.Request.Headers.Remove("Origin");
        http.Request.Headers.Remove("Sec-Fetch-Site");
        Assert.AreEqual(403, Refused(http));
    }

    [TestCase("cross-site")]
    [TestCase("same-site")]
    [TestCase("none")]
    [TestCase("SAME-ORIGIN")]
    public void FetchMetadataOtherThanSameOrigin_IsRefused(string site)
    {
        DefaultHttpContext withOrigin = SameOrigin();
        withOrigin.Request.Headers["Sec-Fetch-Site"] = site;
        Assert.AreEqual(403, Refused(withOrigin), "even with a matching Origin");

        DefaultHttpContext withoutOrigin = SameOrigin();
        withoutOrigin.Request.Headers.Remove("Origin");
        withoutOrigin.Request.Headers["Sec-Fetch-Site"] = site;
        Assert.AreEqual(403, Refused(withoutOrigin));
    }

    /// <summary>
    /// With authentication off the dashboard is served to loopback with no credential. A rebinding
    /// page reaches loopback with an origin that matches its own host name, so the only thing that
    /// tells it apart is that host name.
    /// </summary>
    [Test]
    public void WithAuthenticationOff_OnlyALoopbackHostNameIsServed()
    {
        Assert.AreEqual(403, Refused(SameOrigin(host: "attacker.example", origin: "http://attacker.example"), authenticationEnabled: false));
        Assert.AreEqual(403, Refused(SameOrigin(host: "10.0.0.4:8081", origin: "http://10.0.0.4:8081"), authenticationEnabled: false));

        Assert.IsNull(Refused(SameOrigin(host: "localhost:8081", origin: "http://localhost:8081"), authenticationEnabled: false));
        Assert.IsNull(Refused(SameOrigin(host: "127.0.0.1:8081", origin: "http://127.0.0.1:8081"), authenticationEnabled: false));
        Assert.IsNull(Refused(SameOrigin(host: "[::1]:8081", origin: "http://[::1]:8081"), authenticationEnabled: false));

        // With authentication on, a rebinding page has no cookie for this host, so the name is not checked.
        Assert.IsNull(Refused(SameOrigin(host: "attacker.example", origin: "http://attacker.example"), authenticationEnabled: true));
    }

    // ─── Route classification ─────────────────────────────────────────────────

    [Test]
    public void ActionRoutesAreDashboardRoutes_AndMatchAsTheRouterDoes()
    {
        foreach (string route in DashboardSession.ActionRoutes)
        {
            Assert.IsTrue(DashboardSession.IsDashboardRoute(route), route);
            Assert.IsTrue(DashboardSession.IsDashboardActionRoute(route), route);
            Assert.IsTrue(DashboardSession.IsDashboardActionRoute(route + "/"), route + "/");
            Assert.IsTrue(DashboardSession.IsDashboardActionRoute(route.ToUpperInvariant()), route.ToUpperInvariant());
        }

        foreach (string read in new[] { "/v1/dashboard/activity", "/v1/dashboard/summary", "/v1/dashboard/transactions", "/v1/dashboard/transactions/killer" })
            Assert.IsFalse(DashboardSession.IsDashboardActionRoute(read), read);
    }

    // ─── Through the middleware ───────────────────────────────────────────────

    private static async Task<(bool Reached, int Status)> ThroughMiddlewareAsync(HttpContext http, CamusDBOptions options)
    {
        bool reached = false;
        AuthenticationMiddleware middleware = new(_ =>
        {
            reached = true;
            return Task.CompletedTask;
        });

        // The executor is never touched on these paths: a refused request ends before any credential is
        // read, and an allowed one with authentication off passes straight through. A null here turns
        // any accidental credential lookup into a failure.
        await middleware.Invoke(http, null!, options);
        return (reached, http.Response.StatusCode);
    }

    [Test]
    public async Task Middleware_RefusesAForgedKillBeforeReadingAnyCredential()
    {
        CamusDBOptions on = CamusDBOptions.Default with { AuthenticationEnabled = true, DashboardEnabled = true };

        DefaultHttpContext form = SameOrigin();
        form.Request.ContentType = "application/x-www-form-urlencoded";
        form.Request.Headers.Cookie = DashboardSession.CookieName + "=stolen";
        Assert.AreEqual((false, 415), await ThroughMiddlewareAsync(form, on));

        DefaultHttpContext foreign = SameOrigin(origin: "https://attacker.example");
        foreign.Request.Headers.Cookie = DashboardSession.CookieName + "=stolen";
        Assert.AreEqual((false, 403), await ThroughMiddlewareAsync(foreign, on));

        DefaultHttpContext trailingSlash = SameOrigin(origin: "https://attacker.example");
        trailingSlash.Request.Path = Kill + "/";
        Assert.AreEqual((false, 403), await ThroughMiddlewareAsync(trailingSlash, on));
    }

    [Test]
    public async Task Middleware_WithAuthenticationOff_RefusesARebindingHostAndServesLocalhost()
    {
        CamusDBOptions off = CamusDBOptions.Default with { AuthenticationEnabled = false, DashboardEnabled = true };

        Assert.AreEqual((false, 403), await ThroughMiddlewareAsync(SameOrigin(host: "attacker.example", origin: "http://attacker.example"), off));

        DefaultHttpContext textPlain = SameOrigin(host: "localhost:8081", origin: "http://localhost:8081");
        textPlain.Request.ContentType = "text/plain";
        Assert.AreEqual((false, 415), await ThroughMiddlewareAsync(textPlain, off));

        (bool reached, _) = await ThroughMiddlewareAsync(SameOrigin(host: "localhost:8081", origin: "http://localhost:8081"), off);
        Assert.IsTrue(reached, "the dashboard's own request reaches the action");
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

    private static string BodyOf(HttpContext http)
    {
        http.Response.Body.Position = 0;
        return new StreamReader(http.Response.Body).ReadToEnd();
    }

    /// <summary>The read routes need no origin header: a GET from the dashboard's own page reaches them.</summary>
    [Test]
    public async Task Middleware_LeavesTheDashboardsOwnReadsAlone()
    {
        CamusDBOptions off = CamusDBOptions.Default with { AuthenticationEnabled = false, DashboardEnabled = true };

        foreach (string path in new[] { "/", "/Index", "/v1/dashboard/activity", "/v1/dashboard/config" })
        {
            (bool reached, _) = await ThroughMiddlewareAsync(Get(path, "localhost:8081"), off);
            Assert.IsTrue(reached, path);
        }
    }

    /// <summary>
    /// With authentication off, a DNS-rebinding page in a browser on this machine reaches the node
    /// from loopback under its own host name, and the browser lets it read what the node answers.
    /// Every dashboard route refuses it: the pages, the read endpoints and the actions.
    /// </summary>
    [Test]
    public async Task Middleware_WithAuthenticationOff_RefusesARebindingHostOnEveryDashboardRoute()
    {
        CamusDBOptions off = CamusDBOptions.Default with { AuthenticationEnabled = false, DashboardEnabled = true };

        foreach (string path in new[] { "/v1/dashboard/config", "/v1/dashboard/slow-queries", "/v1/dashboard/activity", "/v1/dashboard/summary" })
        {
            DefaultHttpContext rebound = Get(path, "attacker.example:8081");
            Assert.AreEqual((false, 403), await ThroughMiddlewareAsync(rebound, off), path);
            StringAssert.Contains(CamusDBErrorCodes.InsufficientPrivilege, BodyOf(rebound), path);
        }

        DefaultHttpContext page = Get("/", "attacker.example:8081");
        Assert.AreEqual((false, 403), await ThroughMiddlewareAsync(page, off));
        Assert.AreEqual(DashboardSession.HostRefusalMessage, BodyOf(page));

        // A caller off loopback is refused here too, with the message that names the setting.
        DefaultHttpContext remote = Get("/v1/dashboard/summary", "10.0.0.4:8081", IPAddress.Parse("10.0.0.9"));
        Assert.AreEqual((false, 403), await ThroughMiddlewareAsync(remote, off));
        StringAssert.Contains("authentication_enabled", BodyOf(remote));
    }

    /// <summary>
    /// Outside the dashboard, <see cref="ForgedRequestGuard"/> holds a rebinding host name to its own
    /// rule, which leaves the liveness routes open. With the dashboard off, its routes do not exist: a
    /// request addressed to localhost passes on and the page or endpoint answers 404, as it always has.
    /// </summary>
    [Test]
    public async Task Middleware_LivenessStaysOpen_AndADisabledDashboardPassesOn()
    {
        CamusDBOptions off = CamusDBOptions.Default with { AuthenticationEnabled = false, DashboardEnabled = true };
        (bool reached, _) = await ThroughMiddlewareAsync(Get("/ping", "attacker.example:8081"), off);
        Assert.IsTrue(reached);

        CamusDBOptions dashboardOff = off with { DashboardEnabled = false };
        (reached, _) = await ThroughMiddlewareAsync(Get("/v1/dashboard/config", "localhost:8081"), dashboardOff);
        Assert.IsTrue(reached);

        DefaultHttpContext rebound = Get("/v1/dashboard/config", "attacker.example:8081");
        Assert.AreEqual((false, 403), await ThroughMiddlewareAsync(rebound, dashboardOff));
        StringAssert.Contains(ForgedRequestGuard.LoopbackHostMessage, BodyOf(rebound));
    }
}
