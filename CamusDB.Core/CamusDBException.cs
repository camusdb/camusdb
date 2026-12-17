
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core;

public class CamusDBException : Exception
{
    public string Code { get; }

    /// <summary>
    /// How long the caller should wait before it sends the same request again, when the server knows.
    /// Null when the server gives no time.
    ///
    /// <para>The transports send it to the client: gRPC as the <c>camus-retry-after-ms</c> trailer, and the
    /// login routes as the HTTP <c>Retry-After</c> header. A login refused by the rate limiter sets it to
    /// the time until the window that refused it starts again. A client that retries sooner gets the same
    /// refusal, and each refused attempt costs the server a request.</para>
    /// </summary>
    public TimeSpan? RetryAfter { get; init; }

    /// <summary>
    /// True when the message already names the owner whose rights refused the SQL of an inline trigger or
    /// procedure. The SQL of a trigger can fire a trigger of another owner, and the refusal of the inner one
    /// passes through the session of the outer one (<see cref="Extensions.ExtensionSqlSession"/>). The outer
    /// session reads this flag and leaves the error as it is, so the outer owner is not reported for a privilege
    /// that the inner owner lacks.
    /// </summary>
    internal bool NamesOwner { get; init; }

    public CamusDBException(string code, string? msg) : base(msg)
    {
        Code = code;
    }

    /// <summary>
    /// Keeps the exception that caused this one, for example an exception thrown by extension code,
    /// so a log shows the original stack trace. The message an API caller sees is still
    /// <paramref name="msg"/> alone.
    /// </summary>
    public CamusDBException(string code, string? msg, Exception? inner) : base(msg, inner)
    {
        Code = code;
    }
}
