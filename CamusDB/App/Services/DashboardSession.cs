/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Net;
using CamusDB.Core;

namespace CamusDB.App.Services;

/// <summary>
/// The one definition of what a dashboard route is and where the browser's session token lives.
///
/// <para>It exists as a shared type because two components must agree on it exactly: the controller
/// that issues the cookie, and the authentication middleware that accepts it. If those two lists
/// ever drifted apart the failure would be silent and serious — a path the middleware treats as a
/// dashboard route but the controller does not (or the reverse) either locks an operator out of a
/// working page, or extends cookie authentication somewhere it was never meant to reach.</para>
///
/// <para><b>Why the cookie is scoped at all.</b> Every other authenticated route accepts a bearer
/// token in the <c>Authorization</c> header and nothing else. A browser never attaches that header
/// on its own, so a cross-site form post cannot reach <c>/execute-sql-non-query</c>, <c>/insert</c>
/// or <c>/start-transaction</c> however it is crafted. A cookie is different: the browser attaches
/// it automatically. So the cookie is accepted on dashboard routes only, and those come in two
/// kinds.</para>
///
/// <para><b>Read routes</b> read and never write. A forged request to one changes nothing, and the
/// browser does not let the forging page read the answer.</para>
///
/// <para><b>Action routes</b> (<see cref="ActionRoutes"/>) cancel a query or kill a transaction.
/// They change state, so every request to them must pass <see cref="RefuseForgedAction"/>: a JSON
/// <c>POST</c> from this node's own origin, and, with authentication off, addressed to a loopback
/// host name. <c>SameSite=Strict</c> narrows the exposure further, but it is a second line, not the
/// boundary.</para>
/// </summary>
public static class DashboardSession
{
    /// <summary>The cancel route. It runs <c>CANCEL QUERY</c>.</summary>
    public const string CancelQueryRoute = "/v1/dashboard/queries/cancel";

    /// <summary>The kill route. It runs <c>KILL TRANSACTION</c>.</summary>
    public const string KillTransactionRoute = "/v1/dashboard/transactions/kill";

    /// <summary>
    /// The dashboard routes that change state. Each is guarded by <see cref="RefuseForgedAction"/>.
    /// A new route that changes state must be added here, or the cookie authenticates it with no
    /// guard at all.
    /// </summary>
    public static readonly IReadOnlyList<string> ActionRoutes = [CancelQueryRoute, KillTransactionRoute];

    /// <summary>
    /// Whether <paramref name="path"/> is one of <see cref="ActionRoutes"/>. It matches as the
    /// router does: case-insensitive, with or without one trailing slash. A narrower match would let
    /// <c>/v1/dashboard/transactions/kill/</c> reach the action without the guard.
    /// </summary>
    public static bool IsDashboardActionRoute(string path)
    {
        ReadOnlySpan<char> trimmed = path.AsSpan();
        if (trimmed.Length > 1 && trimmed[^1] == '/')
            trimmed = trimmed[..^1];

        foreach (string route in ActionRoutes)
        {
            if (trimmed.Equals(route, StringComparison.OrdinalIgnoreCase))
                return true;
        }

        return false;
    }

    /// <summary>Why <see cref="RefuseForgedAction"/> refused a request: the status and a short message.</summary>
    public readonly record struct ActionRefusal(int StatusCode, string Message);

    /// <summary>
    /// Refuses a request to an action route that another site's page could have sent. Returns null
    /// when the request may proceed.
    ///
    /// <para>The rules, in order:</para>
    /// <list type="number">
    /// <item><c>POST</c> only (405).</item>
    /// <item><c>Content-Type: application/json</c> only (415). An HTML form cannot send that type,
    /// and a cross-site <c>fetch</c> that sends it needs a CORS preflight, which this host never
    /// answers.</item>
    /// <item>Same origin (403). The <c>Origin</c> header must name this host and port. With no
    /// <c>Origin</c>, <c>Sec-Fetch-Site</c> must be <c>same-origin</c>; with neither, the request is
    /// refused. A <c>Sec-Fetch-Site</c> other than <c>same-origin</c> is refused in every case.</item>
    /// <item>With authentication off, the <c>Host</c> header must be <c>localhost</c> or a loopback
    /// address (403). The dashboard is then served to loopback with no credential, and a
    /// DNS-rebinding page has an origin that matches its own host name, so only the host name tells
    /// it apart. <see cref="RefusalFor(CamusDBOptions, IPAddress?, HostString)"/> applies the same
    /// rule to every dashboard route; it is repeated here so this check stands on its own.</item>
    /// </list>
    ///
    /// <para>The origin is compared by host and port, not by scheme. Behind a proxy that ends TLS the
    /// request arrives over plain HTTP while the browser's origin is <c>https://</c>; the host and
    /// port still match when the proxy passes the <c>Host</c> header through. A page that shares this
    /// host and port is served by this node.</para>
    ///
    /// <para>It applies with or without a cookie or a bearer token. A script that ends a transaction
    /// runs <c>KILL TRANSACTION</c> over the SQL endpoints.</para>
    /// </summary>
    public static ActionRefusal? RefuseForgedAction(HttpRequest request, bool authenticationEnabled)
    {
        if (!HttpMethods.IsPost(request.Method))
            return new ActionRefusal(StatusCodes.Status405MethodNotAllowed, "This route accepts POST only");

        if (!IsJsonContentType(request.ContentType))
            return new ActionRefusal(StatusCodes.Status415UnsupportedMediaType, "This route accepts application/json only");

        string secFetchSite = request.Headers["Sec-Fetch-Site"].ToString();
        if (secFetchSite.Length > 0 && !string.Equals(secFetchSite, "same-origin", StringComparison.OrdinalIgnoreCase))
            return new ActionRefusal(StatusCodes.Status403Forbidden, ForeignOriginMessage);

        string origin = request.Headers.Origin.ToString();
        if (origin.Length > 0)
        {
            if (!OriginMatchesHost(origin, request.Host))
                return new ActionRefusal(StatusCodes.Status403Forbidden, ForeignOriginMessage);
        }
        else if (secFetchSite.Length == 0)
        {
            return new ActionRefusal(StatusCodes.Status403Forbidden, ForeignOriginMessage);
        }

        if (!authenticationEnabled && !IsLoopbackHost(request.Host))
            return new ActionRefusal(StatusCodes.Status403Forbidden, HostRefusalMessage);

        return null;
    }

    /// <summary>The message of a same-origin refusal. It names no configuration value.</summary>
    private const string ForeignOriginMessage = "This route accepts requests from the dashboard's own page only";

    private static bool IsJsonContentType(string? contentType)
    {
        if (string.IsNullOrEmpty(contentType) ||
            !Microsoft.Net.Http.Headers.MediaTypeHeaderValue.TryParse(contentType, out Microsoft.Net.Http.Headers.MediaTypeHeaderValue? parsed))
            return false;

        return parsed.MediaType.Equals("application/json", StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>
    /// True when <paramref name="origin"/> names the host and port of <paramref name="host"/>. A
    /// <c>Host</c> header with no port carries the default port of the scheme the browser used, which
    /// is the origin's scheme. <c>Origin: null</c>, sent by a sandboxed frame or a local file, never
    /// matches.
    /// </summary>
    private static bool OriginMatchesHost(string origin, HostString host)
    {
        if (!host.HasValue ||
            !Uri.TryCreate(origin, UriKind.Absolute, out Uri? parsed) ||
            (parsed.Scheme != Uri.UriSchemeHttp && parsed.Scheme != Uri.UriSchemeHttps) ||
            parsed.AbsolutePath != "/" || parsed.Query.Length > 0)
            return false;

        if (!string.Equals(parsed.Host, host.Host, StringComparison.OrdinalIgnoreCase))
            return false;

        int requestPort = host.Port ?? (parsed.Scheme == Uri.UriSchemeHttps ? 443 : 80);
        return parsed.Port == requestPort;
    }

    /// <summary>True when the <c>Host</c> header names <c>localhost</c> or a loopback address, on any port.</summary>
    private static bool IsLoopbackHost(HostString host)
    {
        if (!host.HasValue)
            return false;

        string name = host.Host;
        if (string.Equals(name, "localhost", StringComparison.OrdinalIgnoreCase))
            return true;

        if (name.Length > 2 && name[0] == '[' && name[^1] == ']')
            name = name[1..^1];

        return IPAddress.TryParse(name, out IPAddress? address) && IPAddress.IsLoopback(address);
    }

    /// <summary>
    /// Name of the browser session cookie. It carries the same opaque token <c>/login</c> issues.
    ///
    /// <para>The <c>__Host-</c> prefix is not decoration: a browser refuses to store a cookie under it
    /// unless the cookie is <c>Secure</c>, has <c>Path=/</c>, and names no <c>Domain</c>. That makes the
    /// three properties this cookie depends on enforced by the browser rather than only asserted by the
    /// server, and it stops a sibling host on the same registrable domain from writing a cookie this
    /// host would then read.</para>
    ///
    /// <para>The consequence is worth stating: the dashboard must be reached over HTTPS, or over
    /// loopback, which browsers treat as a secure context. A plaintext connection to a remote address
    /// cannot hold this cookie, so sign-in there does not work — which is the intended outcome for a
    /// page that exchanges a password.</para>
    ///
    /// <para>Renaming it invalidates sessions in flight at upgrade. A signed-in operator signs in
    /// again, once.</para>
    /// </summary>
    public const string CookieName = "__Host-camus_session";

    /// <summary>Prefix of the dashboard's JSON endpoints.</summary>
    public const string ApiPrefix = "/v1/dashboard/";

    /// <summary>
    /// The dashboard page. Razor Pages serves the index at both <c>/</c> and <c>/Index</c>, so both
    /// are recognized — matching only the first would let <c>/Index</c> slip past the cookie rule.
    /// </summary>
    public const string DashboardPage = "/";
    public const string DashboardPageAlias = "/Index";

    /// <summary>
    /// The sign-in page. It is deliberately <b>not</b> <c>/login</c>: that path is already the JSON
    /// credential-exchange endpoint on <c>AuthController</c>, and a Razor page sharing it would make
    /// the route ambiguous and the exemption list wrong for one of the two.
    /// </summary>
    public const string SignInPage = "/SignIn";

    /// <summary>
    /// Whether <paramref name="path"/> is a dashboard route, and therefore may authenticate by
    /// cookie. Both the pages and the JSON endpoints qualify; nothing else does.
    /// </summary>
    public static bool IsDashboardRoute(string path) =>
        IsDashboardPage(path) || path.StartsWith(ApiPrefix, StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// Whether <paramref name="path"/> is a dashboard <b>page</b> rather than one of its endpoints.
    /// The two need different failure answers: a browser asking for a page must be redirected to
    /// sign in, while the page's own polling script needs a JSON status it can branch on.
    /// </summary>
    public static bool IsDashboardPage(string path) =>
        string.Equals(path, DashboardPage, StringComparison.Ordinal)
        || string.Equals(path, DashboardPageAlias, StringComparison.OrdinalIgnoreCase)
        || string.Equals(path, SignInPage, StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// Why the dashboard may not be served to this request, or null when it may.
    ///
    /// <para>With authentication enabled the answer is always null, and each view is gated by the
    /// statement behind it. With authentication <b>disabled</b> there is no principal to gate on at
    /// all, and the dashboard would otherwise hand this node's configuration, metrics, database list
    /// and other users' SQL text to anyone who can reach the port. So it is served only when both of
    /// these hold:</para>
    /// <list type="bullet">
    /// <item>The caller's address is loopback, the same rule the backup admin surface applies for
    /// the same reason.</item>
    /// <item>The <c>Host</c> header names <c>localhost</c> or a loopback address. A page on another
    /// site, open in a browser on this machine, can point its own host name at 127.0.0.1 (DNS
    /// rebinding). Its requests then come from loopback, and the browser treats this node's answers
    /// as that page's own, so the page could read them. Only the host name it sent tells the request
    /// apart. A request with no <c>Host</c> header is refused.</item>
    /// </list>
    ///
    /// <para>It lives here, beside the route list, because every caller must agree on it: the
    /// authentication middleware for every dashboard route, the JSON endpoints, and the Razor pages.
    /// Gating only the endpoints would still serve the page to the network, where it would render a
    /// shell of views that all answer 403, which looks like a broken dashboard rather than a closed
    /// one.</para>
    /// </summary>
    public static string? RefusalFor(CamusDBOptions options, IPAddress? remote, HostString host)
    {
        if (options.AuthenticationEnabled)
            return null;

        if (remote is null || !IPAddress.IsLoopback(remote))
            return NetworkRefusalMessage;

        return IsLoopbackHost(host) ? null : HostRefusalMessage;
    }

    /// <summary><see cref="RefusalFor(CamusDBOptions, IPAddress?, HostString)"/> for the request in <paramref name="context"/>.</summary>
    public static string? RefusalFor(CamusDBOptions options, HttpContext context) =>
        RefusalFor(options, context.Connection.RemoteIpAddress, context.Request.Host);

    /// <summary>Whether the dashboard may be served to this request; see <see cref="RefusalFor(CamusDBOptions, IPAddress?, HostString)"/>.</summary>
    public static bool IsServedTo(CamusDBOptions options, IPAddress? remote, HostString host) =>
        RefusalFor(options, remote, host) is null;

    /// <summary>The refusal of a caller that is not on loopback. It names the setting and nothing else.</summary>
    public const string NetworkRefusalMessage =
        "The dashboard over the network requires authentication_enabled to be turned on";

    /// <summary>The refusal of a loopback request addressed to another host name.</summary>
    public const string HostRefusalMessage =
        "Without authentication, the dashboard answers only a request addressed to localhost or a loopback address";

    /// <summary>
    /// Whether the sign-in page may be served without a credential. It always may — that is the page
    /// whose job is to obtain one — so this exists to name the exemption rather than bury it in a
    /// path comparison at the call site.
    /// </summary>
    public static bool IsAnonymousDashboardRoute(string path) =>
        string.Equals(path, SignInPage, StringComparison.OrdinalIgnoreCase)
        || string.Equals(path, "/v1/dashboard/login", StringComparison.OrdinalIgnoreCase)
        || string.Equals(path, "/v1/dashboard/logout", StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// The page the exception handler re-executes when a request fails
    /// (<c>app.UseExceptionHandler</c>). It renders a request id and nothing else.
    /// </summary>
    public const string ErrorPage = "/Error";

    /// <summary>
    /// Whether <paramref name="path"/> may be served with no credential at all, independently of the
    /// dashboard's cookie rule.
    ///
    /// <para>Only the error page qualifies. It needs its own answer because neither of the other two
    /// is right for it. Left in the public-user bucket, the exception handler's re-execution is itself
    /// refused, so a browser that hits a server fault receives a 401 JSON body instead of the page —
    /// and the access log records an authentication failure in place of the original 500, which points
    /// incident response at the wrong thing. Classified as a dashboard page instead, the failure answer
    /// becomes a redirect to sign-in, which hides a server fault behind a login prompt.</para>
    ///
    /// <para>Serving it anonymously is safe because the page carries no data: its whole content is the
    /// request id its own model reads from the trace identifier.</para>
    /// </summary>
    public static bool IsUnauthenticatedPage(string path) =>
        string.Equals(path, ErrorPage, StringComparison.OrdinalIgnoreCase);
}
