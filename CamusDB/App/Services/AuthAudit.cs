/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core;

namespace CamusDB.App.Services;

/// <summary>
/// The authentication events every transport records: a login that succeeded, one that failed, and a
/// logout. One place, so the REST and dashboard sign-in paths cannot drift into logging different
/// things about the same event.
///
/// <para><b>What changed and why.</b> A failed login used to log its error code and nothing else. That
/// was the right instinct about the password and the wrong conclusion about everything around it: with
/// no account and no source in the record, an operator cannot answer "has someone been trying
/// <c>admin</c> from 10.0.0.9 all night". The rate limiter reacts in the moment and then forgets, so
/// there was no way to detect a brute-force attempt from the server's own logs at all.</para>
///
/// <para><b>What is safe to record.</b> The account name and the source address are not credentials.
/// The password, and anything derived from it, is never passed to these methods — the signatures give
/// it nowhere to go.</para>
///
/// <para><b>Every value is a structured log parameter.</b> An account name is text the caller chose,
/// so building the message by concatenation would let a name containing newlines forge a second log
/// line and describe an event that never happened.</para>
/// </summary>
public static class AuthAudit
{
    /// <summary>
    /// Records a rejected login at Warning, with the account that was attempted and where from.
    ///
    /// <para>Warning rather than Information because this is the line an operator greps for, and it is
    /// the one signal that distinguishes a user who mistyped a password from a sustained attempt. A
    /// flood does produce a flood of these — the rate limiter caps how fast they can arrive, and the
    /// alternative of staying quiet is what made the attack invisible.</para>
    ///
    /// <para>The account is recorded as it arrived, not normalized, because the operator reading this
    /// is matching it against what a client sent. It passes through <see cref="LoggableAccount"/> first:
    /// the caller is not authenticated and chooses its length.</para>
    ///
    /// <para><paramref name="reason"/> is the message of the server's own refusal, never text from the
    /// request. It tells apart refusals that share a code: <c>CADB0518</c> is a busy key derivation, the
    /// per-source rate limit, or the per-account rate limit.</para>
    /// </summary>
    public static void LoginFailed(ILogger<ICamusDB> logger, string account, string source, string code, string? reason = null)
    {
        if (!logger.IsEnabled(LogLevel.Warning))
            return;

        string loggable = LoggableAccount(account);

        if (string.IsNullOrEmpty(reason))
            logger.LogWarning("Login failed for {Account} from {Source}: {Code}", loggable, source, code);
        else
            logger.LogWarning("Login failed for {Account} from {Source}: {Code} ({Reason})", loggable, source, code, reason);
    }

    /// <summary>
    /// The account name as it goes into a log line. A name longer than
    /// <see cref="CamusDBConstants.MaxAccountNameLength"/> belongs to no account, and is cut to that
    /// length with its full length appended, so one request cannot write megabytes to the log. Control
    /// characters become <c>?</c>, so a name cannot split the line in a sink that writes the value raw.
    /// </summary>
    internal static string LoggableAccount(string account)
    {
        int kept = Math.Min(account.Length, CamusDBConstants.MaxAccountNameLength);

        // A cut between the two halves of a surrogate pair would leave half a character.
        if (kept < account.Length && kept > 0 && char.IsHighSurrogate(account[kept - 1]))
            kept--;

        bool clean = kept == account.Length;
        for (int i = 0; clean && i < kept; i++)
            clean = !char.IsControl(account[i]);

        if (clean)
            return account;

        System.Text.StringBuilder text = new(kept + 32);
        for (int i = 0; i < kept; i++)
            text.Append(char.IsControl(account[i]) ? '?' : account[i]);

        if (kept < account.Length)
            text.Append("... (").Append(account.Length).Append(" characters)");

        return text.ToString();
    }

    /// <summary>
    /// Sets the HTTP <c>Retry-After</c> header, in whole seconds rounded up, when a refused login carries
    /// <see cref="CamusDBException.RetryAfter"/>. A client that waits that long does not send logins the
    /// rate limiter would refuse again. The gRPC login sends the same value as a trailer.
    /// </summary>
    public static void WriteRetryAfter(HttpResponse response, CamusDBException refusal)
    {
        if (refusal.RetryAfter is { } wait && wait > TimeSpan.Zero)
            response.Headers.RetryAfter = ((long)Math.Ceiling(wait.TotalSeconds)).ToString(System.Globalization.CultureInfo.InvariantCulture);
    }

    /// <summary>
    /// Records an accepted login at Information. It is the counterpart that makes the failures
    /// readable: a run of failures ending in a success tells a different story from one that does not.
    /// </summary>
    public static void LoginSucceeded(ILogger<ICamusDB> logger, string account, string source)
    {
        if (logger.IsEnabled(LogLevel.Information))
            logger.LogInformation("Login succeeded for {Account} from {Source}", LoggableAccount(account), source);
    }

    /// <summary>
    /// Records a logout at Information. The account is deliberately absent: logout authenticates by
    /// presenting a token, and resolving it back to a name purely to log it would add a catalog read to
    /// a path that otherwise needs none.
    /// </summary>
    public static void LoggedOut(ILogger<ICamusDB> logger, string source)
    {
        if (logger.IsEnabled(LogLevel.Information))
            logger.LogInformation("Logout from {Source}", source);
    }
}
