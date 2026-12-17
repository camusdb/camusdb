/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using CamusDB.Core;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.App.Services;

namespace CamusDB.App.Middleware;

/// <summary>
/// Transport-wide authentication and coarse authorization for every HTTP route, so authentication is a
/// single boundary rather than a per-controller opt-in. When <see cref="CamusDBOptions.AuthenticationEnabled"/>
/// is off it applies only the request-forgery rules described below and the dashboard's loopback rule.
///
/// <para>When on, it rejects any request to a data / DDL / transaction route that lacks a valid bearer
/// token (401), closing the legacy-JSON-API bypass where <c>/query</c>, <c>/insert</c>,
/// <c>/create-db</c>, <c>/start-transaction</c>, etc. reached <c>CommandExecutor</c> unauthenticated.
/// It then publishes the resolved <see cref="Principal"/> to the ambient
/// <see cref="AuthorizationContext"/> together with the route's required privilege, so the per-table
/// check in <c>TableOpener.Open</c> enforces authorization on the legacy data routes too — the
/// <see cref="AsyncLocal{T}"/> value flows down through the endpoint into the executor. The SQL routes
/// (<c>/execute-sql-*</c>) additionally run their own statement-level gate, which overwrites the ambient
/// with the exact per-statement privilege.</para>
///
/// <para>Before the authentication switch, every route except the node-to-node gRPC services passes
/// <see cref="ForgedRequestGuard"/>: a request body must be JSON, and with authentication off a request
/// another site's page sent through a browser is refused. Without it, a form on any web page could run
/// SQL on a node that has authentication off.</para>
///
/// <para>Node-to-node cluster forwarding (<c>/internal/*</c>) is authenticated by a shared
/// <see cref="CamusDBOptions.NodeSecret"/> header, not a public user token; with auth on and no node
/// secret configured those routes are refused (fail-closed).</para>
///
/// <para>The node-to-node gRPC services that Kommander and Kahuna map (<see cref="NodeServicePrefixes"/>)
/// never accept a user token. With <c>raft_mutual_tls_enabled</c> on, they admit a caller only when
/// <see cref="RaftPeerTrust"/> confirms a verified peer certificate, whether authentication is on or off.
/// With it off, they are open while authentication is off, as before, and refused while it is on. A user
/// token must not open them: Kahuna's key/value and lock services read and write raw rows below the SQL
/// layer, so any signed-in user could skip every table privilege, and most of their methods do not
/// check the caller themselves.</para>
/// </summary>
public sealed class AuthenticationMiddleware
{
    private readonly RequestDelegate next;

    // Open to everyone: liveness and the credential-exchange endpoints (which validate their own input).
    // The gRPC entries are the CamusAuth service's method paths — this middleware sits in front of the
    // gRPC endpoints too, so without them a client could never obtain the token those endpoints demand.
    // The proto declares no package, so a method path is "/{service}/{method}".
    //
    // The cluster readiness probe is here because an orchestrator probe carries no credential. The
    // controller withholds its topology fields from any caller who is not a superuser.
    private static readonly HashSet<string> Exempt = new(StringComparer.OrdinalIgnoreCase)
    {
        "/ping", "/health", "/login", "/logout",
        "/CamusAuth/Login", "/CamusAuth/Logout",
        "/v1/cluster/health",
    };

    // The gRPC services mapped by MapGrpcRaftRoutes (Kommander) and MapGrpcKahunaRoutes (Kahuna), for
    // node-to-node traffic. Their protos declare no package either, so each method path starts with
    // "/{service}/". Endpoint routing matches paths without regard to case, so the prefixes do too. A
    // service either library adds later must be listed here, or it falls through to the user-token path
    // below; TestRaftPeerAuthentication fails until it is.
    internal static readonly string[] NodeServicePrefixes =
    [
        "/Rafter/", "/Locker/", "/KeyValuer/", "/Sequencer/", "/Cluster/", "/Backups/",
    ];

    // Database lifecycle requires the superuser attribute. Closing belongs here with create and drop: a
    // close tears down the node's descriptor and rolls back every transaction still active in that
    // database, so any caller who could close one could abort every other user's work in it at will.
    private static readonly HashSet<string> SuperuserRoutes = new(StringComparer.OrdinalIgnoreCase)
    {
        "/create-db", "/drop-db", "/close-db",
    };

    // Legacy data routes → the privilege the per-table check must require (enforced at TableOpener).
    private static readonly Dictionary<string, Privilege> DataRoutes = new(StringComparer.OrdinalIgnoreCase)
    {
        ["/query"] = Privilege.Select,
        ["/query-by-id"] = Privilege.Select,
        ["/insert"] = Privilege.Insert,
        ["/update"] = Privilege.Update,
        ["/delete"] = Privilege.Delete,
        ["/create-table"] = Privilege.CreateTable,
    };

    public AuthenticationMiddleware(RequestDelegate next) => this.next = next;

    public async Task Invoke(HttpContext context, CommandExecutor executor, CamusDBOptions options)
    {
        string path = context.Request.Path.Value ?? "";

        // Before the authentication switch: when mutual TLS is on, a peer certificate is required on
        // these services even while user authentication is off.
        if (IsNodeServicePath(path))
        {
            RaftPeerTrust? peerTrust = context.RequestServices?.GetService<RaftPeerTrust>();

            bool admitted = peerTrust is not null
                ? peerTrust.IsTrustedPeer(context)
                : !options.AuthenticationEnabled;

            if (!admitted)
            {
                await WriteErrorAsync(context, CamusDBErrorCodes.AuthenticationFailed, "Node authentication required").ConfigureAwait(false);
                return;
            }

            await next(context).ConfigureAwait(false);
            return;
        }

        // Before the authentication switch and before any credential is read: the dashboard's action
        // routes accept the session cookie, which a browser sends by itself, and the sign-in route sets
        // it, so a request another site's page could have sent is refused here whether or not
        // authentication is on. With the dashboard off the routes do not exist, and the controller
        // answers 404.
        if (options.DashboardEnabled && (DashboardSession.IsDashboardActionRoute(path) || DashboardSession.IsDashboardSignInRoute(path)))
        {
            DashboardSession.ActionRefusal? refusal = DashboardSession.RefuseForgedAction(context.Request, options.AuthenticationEnabled);
            if (refusal is { } refused)
            {
                await WriteRefusalAsync(context, refused).ConfigureAwait(false);
                return;
            }
        }

        // With authentication off, every dashboard route, pages included, answers only a loopback
        // caller that addressed it as localhost. The endpoints and pages check the same rule again;
        // checking it here as well covers a dashboard route added later that forgets to.
        if (options.DashboardEnabled && DashboardSession.IsDashboardRoute(path))
        {
            string? notServed = DashboardSession.RefusalFor(options, context);
            if (notServed is not null)
            {
                if (DashboardSession.IsDashboardPage(path))
                {
                    context.Response.StatusCode = StatusCodes.Status403Forbidden;
                    context.Response.ContentType = "text/plain; charset=utf-8";
                    await context.Response.WriteAsync(notServed).ConfigureAwait(false);
                    return;
                }

                await WriteErrorAsync(context, CamusDBErrorCodes.InsufficientPrivilege, notServed).ConfigureAwait(false);
                return;
            }
        }

        // Every other route: a body must be JSON, and with authentication off a request from another
        // site's page or from a DNS-rebinding page is refused. The dashboard's routes passed stricter
        // rules above. See ForgedRequestGuard, which also names the reads it cannot refuse.
        DashboardSession.ActionRefusal? forged = ForgedRequestGuard.Refuse(context, options.AuthenticationEnabled);
        if (forged is { } refusedRequest)
        {
            await WriteRefusalAsync(context, refusedRequest).ConfigureAwait(false);
            return;
        }

        if (!options.AuthenticationEnabled)
        {
            await next(context).ConfigureAwait(false);
            return;
        }

        if (Exempt.Contains(path))
        {
            await next(context).ConfigureAwait(false);
            return;
        }

        // The dashboard's sign-in page and its credential-exchange endpoints must be reachable
        // without a credential, for the same reason /login is: they are how a browser obtains one.
        if (DashboardSession.IsAnonymousDashboardRoute(path))
        {
            await next(context).ConfigureAwait(false);
            return;
        }

        // The error page renders a request id and nothing else, and refusing it would answer a server
        // fault with an authentication failure. DashboardSession.IsUnauthenticatedPage holds the rest.
        if (DashboardSession.IsUnauthenticatedPage(path))
        {
            await next(context).ConfigureAwait(false);
            return;
        }

        // Node-to-node forwarding: authenticate the peer by shared secret, not a user token.
        if (path.StartsWith("/internal/", StringComparison.OrdinalIgnoreCase))
        {
            if (!NodeSecretMatches(context, options.NodeSecret))
            {
                await WriteErrorAsync(context, CamusDBErrorCodes.AuthenticationFailed, "Node authentication required").ConfigureAwait(false);
                return;
            }
            await next(context).ConfigureAwait(false);
            return;
        }

        // Every other route is a public user route: require a valid bearer token over a secure transport.
        bool dashboardRoute = DashboardSession.IsDashboardRoute(path);

        Principal principal;
        try
        {
            EnsureSecureTransport(context, options);
            string? bearer = ExtractBearer(context) ?? (dashboardRoute ? ExtractSessionCookie(context) : null);
            principal = await executor.ResolvePrincipalAsync(bearer).ConfigureAwait(false);
        }
        catch (CamusDBException e)
        {
            // A browser asking for a page cannot act on a JSON error body — send it to sign in
            // instead. The page's polling endpoints keep the JSON answer their script branches on.
            if (DashboardSession.IsDashboardPage(path))
            {
                context.Response.Redirect(DashboardSession.SignInPage);
                return;
            }

            await WriteErrorAsync(context, e.Code, e.Message).ConfigureAwait(false);
            return;
        }

        // Coarse authorization for the non-SQL routes.
        if (SuperuserRoutes.Contains(path) && !principal.IsSuperuser)
        {
            await WriteErrorAsync(context, CamusDBErrorCodes.InsufficientPrivilege, "Database administration requires a superuser").ConfigureAwait(false);
            return;
        }

        // Publish the principal + the route's privilege so TableOpener enforces per table. Every other
        // route publishes no privilege: the SQL entry points and the gRPC rows service set their own
        // precise one, and a route that opens a table without doing so is refused by the fail-closed
        // per-table check rather than let through.
        Privilege? routePrivilege = DataRoutes.TryGetValue(path, out Privilege p) ? p : null;
        AuthorizationContext.Current = new AuthorizationScope(principal, routePrivilege);
        context.Items["camus.principal"] = principal;

        await next(context).ConfigureAwait(false);
    }

    /// <summary>
    /// Reads the browser session token from the dashboard cookie.
    ///
    /// <para><b>Only ever call this for a dashboard route.</b> Every other route authenticates by
    /// the <c>Authorization</c> header alone, and that is what makes cross-site request forgery
    /// impossible against them: a browser attaches a cookie by itself, but never a header. Accepting
    /// this cookie on a write route would give that protection away. The dashboard's own action routes
    /// accept it only behind <see cref="DashboardSession.RefuseForgedAction"/>, which runs above.
    /// <see cref="DashboardSession"/> holds the route lists and the full reasoning.</para>
    /// </summary>
    private static string? ExtractSessionCookie(HttpContext context)
    {
        string? token = context.Request.Cookies[DashboardSession.CookieName];
        return string.IsNullOrWhiteSpace(token) ? null : token;
    }

    /// <summary>True when <paramref name="path"/> is a method of a node-to-node gRPC service.</summary>
    internal static bool IsNodeServicePath(string path)
    {
        foreach (string prefix in NodeServicePrefixes)
        {
            if (path.StartsWith(prefix, StringComparison.OrdinalIgnoreCase))
                return true;
        }

        return false;
    }

    private static string? ExtractBearer(HttpContext context)
    {
        string authorization = context.Request.Headers.Authorization.ToString();
        return authorization.StartsWith("Bearer ", StringComparison.OrdinalIgnoreCase)
            ? authorization["Bearer ".Length..].Trim()
            : null;
    }

    /// <summary>
    /// Compares the presented <c>X-Camus-Node-Secret</c> header with the configured node secret in
    /// constant time. An unconfigured secret is refused outright — the peer routes fail closed rather
    /// than accepting an empty header.
    ///
    /// <para>The comparison is constant-time for the same reason
    /// <see cref="Core.Auth.TokenCodec.MacEquals"/> and <c>PasswordHasher.Verify</c> are: this value
    /// authenticates a peer in place of a user credential, and an early-exit comparison over it is the
    /// one place in the authentication path that leaks a per-byte timing signal. Exploiting that over a
    /// network is impractical, but the codebase holds itself to a single rule here and this was the
    /// exception.</para>
    ///
    /// <para>Lengths are compared first and returned on separately, so the fixed-time comparison never
    /// runs over mismatched buffers — <see cref="CryptographicOperations.FixedTimeEquals"/> returns
    /// immediately in that case, which is itself an observable difference.</para>
    /// </summary>
    private static bool NodeSecretMatches(HttpContext context, string configuredSecret)
    {
        if (string.IsNullOrEmpty(configuredSecret))
            return false;

        string presented = context.Request.Headers["X-Camus-Node-Secret"].ToString();
        if (presented.Length == 0)
            return false;

        byte[] presentedBytes = Encoding.UTF8.GetBytes(presented);
        byte[] configuredBytes = Encoding.UTF8.GetBytes(configuredSecret);

        if (presentedBytes.Length != configuredBytes.Length)
            return false;

        return CryptographicOperations.FixedTimeEquals(presentedBytes, configuredBytes);
    }

    private static void EnsureSecureTransport(HttpContext context, CamusDBOptions options)
    {
        if (!options.RequireTlsWhenAuthEnabled || context.Request.IsHttps)
            return;

        System.Net.IPAddress? remote = context.Connection.RemoteIpAddress;
        if (remote is not null && System.Net.IPAddress.IsLoopback(remote))
            return;

        throw new CamusDBException(CamusDBErrorCodes.InsecureTransport, "Authentication is enabled and requires a TLS (HTTPS) connection");
    }

    /// <summary>
    /// Answers a request refused by <see cref="DashboardSession.RefuseForgedAction"/> or
    /// <see cref="ForgedRequestGuard"/>. The status is the guard's (405, 415 or 403); the code is the
    /// house code of a refused privilege for 403 and of invalid input otherwise, so a client reads it
    /// like any other failure.
    /// </summary>
    private static async Task WriteRefusalAsync(HttpContext context, DashboardSession.ActionRefusal refusal)
    {
        string code = refusal.StatusCode == StatusCodes.Status403Forbidden
            ? CamusDBErrorCodes.InsufficientPrivilege
            : CamusDBErrorCodes.InvalidInput;

        context.Response.StatusCode = refusal.StatusCode;
        context.Response.ContentType = "application/json";
        await context.Response.WriteAsync(JsonSerializer.Serialize(new { status = "failed", code, message = refusal.Message })).ConfigureAwait(false);
    }

    private static async Task WriteErrorAsync(HttpContext context, string code, string message)
    {
        context.Response.StatusCode = CamusDBErrorCodes.GetHttpStatus(code);
        context.Response.ContentType = "application/json";
        await context.Response.WriteAsync(JsonSerializer.Serialize(new { status = "failed", code, message })).ConfigureAwait(false);
    }
}
