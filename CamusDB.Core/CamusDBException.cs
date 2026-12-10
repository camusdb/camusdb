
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
