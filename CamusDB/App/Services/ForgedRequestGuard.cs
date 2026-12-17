/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Diagnostics.CodeAnalysis;
using System.Net;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.Net.Http.Headers;

namespace CamusDB.App.Services;

/// <summary>
/// Refuses the requests that a page on another site can make a browser send to this node. The
/// authentication middleware applies it to every HTTP route except the node-to-node gRPC services.
/// The dashboard's routes also pass the stricter rules of <see cref="DashboardSession"/>.
///
/// <para>A browser sends some cross-site requests without a CORS preflight: a form post, and a
/// <c>fetch</c> whose body is <c>text/plain</c> or has no type. With authentication on, every route
/// that acts on data needs an <c>Authorization</c> header, and such a request cannot carry one. With
/// authentication off, nothing else stops it: a <c>text/plain</c> form whose body is valid JSON runs any
/// SQL on <c>/execute-sql-non-query</c>. The rules, in order:</para>
/// <list type="number">
/// <item>A request with a body must declare <c>application/json</c> (415), in every configuration. A
/// form cannot send that type, and a cross-site <c>fetch</c> that sends it needs a preflight, which this
/// host never answers. A gRPC request keeps its own type.</item>
/// <item>With authentication off, a request that can change state (any method but GET, HEAD, OPTIONS
/// and TRACE) is refused when the browser names another origin (403): an <c>Origin</c> that is not this
/// host and port, or a <c>Sec-Fetch-Site</c> other than <c>same-origin</c>. A client that is not a
/// browser sends neither header and is not affected.</item>
/// <item>With authentication off, a loopback caller that addressed this node by a host name other than
/// <c>localhost</c> or a loopback address is refused (403) when the request comes from a browser or is
/// a read (GET or HEAD). That caller is a DNS-rebinding page: its own name resolves to 127.0.0.1, so its
/// requests come from loopback, match its own origin, and the browser lets it read the answers. Only
/// the host name tells it apart. A same-origin GET over plain HTTP carries no <c>Origin</c> and no
/// <c>Sec-Fetch-Site</c>, so every read is held to the rule. The liveness routes and the error page
/// carry no data and are exempt.</item>
/// <item>With authentication off, a caller off loopback that addressed this node by a DNS name is
/// refused (403) when the request comes from a browser. A rebinding page can also point its name at the
/// node's private address. It needs a DNS name to do so, so an IP address or <c>localhost</c> passes.
/// A browser sends <c>Origin</c> with every POST, so this covers every SQL route.</item>
/// </list>
///
/// <para>A rebinding page can still read the GET routes at a private address, such as
/// <c>/v1/admin/stats</c>. Over plain HTTP that read carries no browser header, so it looks the same as
/// one from an orchestrator or a peer that uses a DNS name, and those must pass.</para>
///
/// <para>A proxy on the same machine that forwards with the public host name can still forward writes
/// from a client that is not a browser. Its reads, and any request from a browser, are refused while
/// authentication is off. A proxy on another machine can forward everything except a browser's
/// requests.</para>
/// </summary>
public static class ForgedRequestGuard
{
    /// <summary>The message of rule 1. It names the type to send.</summary>
    public const string JsonOnlyMessage = "A request body must be sent as application/json";

    /// <summary>The message of rule 2.</summary>
    public const string ForeignOriginMessage =
        "Without authentication, this node refuses a request sent by another site's page";

    /// <summary>The message of rule 3.</summary>
    public const string LoopbackHostMessage =
        "Without authentication, a request from this machine must address the node as localhost or a loopback address";

    /// <summary>The message of rule 4.</summary>
    public const string NetworkHostMessage =
        "Without authentication, a request from a browser must address the node by its IP address or as localhost";

    /// <summary>
    /// Routes rule 3 leaves open to any read: the liveness probes and the error page. None of them
    /// names a path, a setting, a peer or a row.
    /// </summary>
    private static readonly HashSet<string> DataFreeRoutes = new(StringComparer.OrdinalIgnoreCase)
    {
        "/ping", "/health", DashboardSession.ErrorPage,
    };

    /// <summary>
    /// Why the request must be refused, or null when it may proceed. See the class summary for the
    /// four rules.
    /// </summary>
    public static DashboardSession.ActionRefusal? Refuse(HttpContext context, bool authenticationEnabled)
    {
        HttpRequest request = context.Request;

        if (HasBody(context) && !IsGrpcContentType(request.ContentType) && !IsJsonContentType(request.ContentType))
            return new DashboardSession.ActionRefusal(StatusCodes.Status415UnsupportedMediaType, JsonOnlyMessage);

        if (authenticationEnabled)
            return null;

        string origin = request.Headers.Origin.ToString();
        string secFetchSite = request.Headers["Sec-Fetch-Site"].ToString();

        if (!IsSafeMethod(request.Method))
        {
            if (secFetchSite.Length > 0 && !string.Equals(secFetchSite, "same-origin", StringComparison.Ordinal))
                return new DashboardSession.ActionRefusal(StatusCodes.Status403Forbidden, ForeignOriginMessage);

            if (origin.Length > 0 && !OriginMatchesHost(origin, request.Host))
                return new DashboardSession.ActionRefusal(StatusCodes.Status403Forbidden, ForeignOriginMessage);
        }

        if (IsLoopbackHost(request.Host))
            return null;

        bool fromBrowser = origin.Length > 0 || secFetchSite.Length > 0;

        IPAddress? remote = context.Connection.RemoteIpAddress;
        if (remote is not null && IPAddress.IsLoopback(remote))
        {
            bool read = HttpMethods.IsGet(request.Method) || HttpMethods.IsHead(request.Method);

            if (fromBrowser || (read && !DataFreeRoutes.Contains(request.Path.Value ?? "")))
                return new DashboardSession.ActionRefusal(StatusCodes.Status403Forbidden, LoopbackHostMessage);
        }
        else if (fromBrowser && !TryParseAddress(request.Host, out _))
        {
            return new DashboardSession.ActionRefusal(StatusCodes.Status403Forbidden, NetworkHostMessage);
        }

        return null;
    }

    /// <summary>True for the methods that change no state on this node: GET, HEAD, OPTIONS and TRACE.</summary>
    private static bool IsSafeMethod(string method) =>
        HttpMethods.IsGet(method) || HttpMethods.IsHead(method) || HttpMethods.IsOptions(method) || HttpMethods.IsTrace(method);

    /// <summary>
    /// Whether the request carries a body. A declared length decides it. Without one, the server's
    /// own detection does: a chunked HTTP/1.1 request or an HTTP/2 request with data frames has a body,
    /// and a plain GET has none.
    /// </summary>
    private static bool HasBody(HttpContext context)
    {
        long? length = context.Request.ContentLength;
        if (length is not null)
            return length.Value > 0;

        return context.Features.Get<IHttpRequestBodyDetectionFeature>()?.CanHaveBody == true;
    }

    private static bool IsGrpcContentType(string? contentType) =>
        contentType is not null && contentType.StartsWith("application/grpc", StringComparison.OrdinalIgnoreCase);

    /// <summary>True when <paramref name="contentType"/> is <c>application/json</c>, with or without parameters.</summary>
    public static bool IsJsonContentType(string? contentType)
    {
        if (string.IsNullOrEmpty(contentType) ||
            !MediaTypeHeaderValue.TryParse(contentType, out MediaTypeHeaderValue? parsed))
            return false;

        return parsed.MediaType.Equals("application/json", StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>
    /// True when <paramref name="origin"/> names the host and port of <paramref name="host"/>. A
    /// <c>Host</c> header with no port carries the default port of the scheme the browser used, which
    /// is the origin's scheme. <c>Origin: null</c>, sent by a sandboxed frame or a local file, never
    /// matches. An origin is a scheme, a host and a port only, so one that carries a user name, a path or
    /// a query never matches: <c>http://evil.example@localhost</c> names the host <c>localhost</c>, and a
    /// browser never sends it.
    ///
    /// <para>The scheme is not compared. Behind a proxy that ends TLS the request arrives over plain HTTP
    /// while the browser's origin is <c>https://</c>; the host and port still match when the proxy passes
    /// the <c>Host</c> header through. A page that shares this host and port is served by this node.</para>
    /// </summary>
    public static bool OriginMatchesHost(string origin, HostString host)
    {
        if (!host.HasValue ||
            !Uri.TryCreate(origin, UriKind.Absolute, out Uri? parsed) ||
            (parsed.Scheme != Uri.UriSchemeHttp && parsed.Scheme != Uri.UriSchemeHttps) ||
            parsed.UserInfo.Length > 0 ||
            parsed.AbsolutePath != "/" || parsed.Query.Length > 0 || parsed.Fragment.Length > 0)
            return false;

        if (!string.Equals(parsed.Host, host.Host, StringComparison.OrdinalIgnoreCase))
            return false;

        int requestPort = host.Port ?? (parsed.Scheme == Uri.UriSchemeHttps ? 443 : 80);
        return parsed.Port == requestPort;
    }

    /// <summary>True when the <c>Host</c> header names <c>localhost</c> or a loopback address, on any port.</summary>
    public static bool IsLoopbackHost(HostString host)
    {
        if (!host.HasValue)
            return false;

        if (string.Equals(host.Host, "localhost", StringComparison.OrdinalIgnoreCase))
            return true;

        return TryParseAddress(host, out IPAddress? address) && IPAddress.IsLoopback(address);
    }

    /// <summary>
    /// Reads the <c>Host</c> header as an IP address: IPv4, or IPv6 in brackets. A DNS name that begins
    /// with an address, such as <c>127.0.0.1.attacker.example</c>, is a name and gives false.
    /// </summary>
    private static bool TryParseAddress(HostString host, [NotNullWhen(true)] out IPAddress? address)
    {
        address = null;
        if (!host.HasValue)
            return false;

        ReadOnlySpan<char> name = host.Host;
        if (name.Length > 2 && name[0] == '[' && name[^1] == ']')
            name = name[1..^1];

        return IPAddress.TryParse(name, out address);
    }
}
