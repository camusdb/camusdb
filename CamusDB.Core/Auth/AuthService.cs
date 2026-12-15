/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Concurrent;
using CamusDB.Core.CommandsExecutor.Controllers;
using CamusDB.Core.CommandsExecutor.Models;

namespace CamusDB.Core.Auth;

/// <summary>
/// Orchestrates authentication: password-verify at login (the only place the expensive KDF runs),
/// opaque bearer-token minting/validation, and per-node caching of the resolved principal. Sits above
/// <see cref="AuthCatalog"/> (which owns durable user/grant/session storage) and is used by the
/// transports to turn credentials into a token and a token into a <see cref="Principal"/>.
///
/// <para>Ordinary requests never run the KDF — they validate the random token's HMAC and read a cached
/// authorization snapshot bounded by <see cref="CamusDBOptions.AuthenticationCacheTtl"/>, so a revoke on
/// another node takes effect within that window. A cache hit still re-checks the token's secret HMAC on
/// every request, so the cache never authenticates a token by id alone. Login is rate-limited per source
/// and per (account, source), and the number of concurrent KDF operations is capped, so a login flood
/// cannot exhaust CPU or memory — see <see cref="RegisterAttempt"/> for why one ceiling is not
/// enough.</para>
/// </summary>
public sealed class AuthService
{
    private readonly Task<AuthCatalog> catalogTask;
    private readonly SemaphoreSlim kdfConcurrency;

    // tokenId -> cached validation. The SecretMac is re-verified on every hit (constant-time), so a
    // warm cache never lets `camus_<id>.<wrong-secret>` authenticate. Bounded by
    // AuthenticationCacheMaxEntries; expiry is capped by the session's own absolute lifetime.
    private readonly ConcurrentDictionary<string, CachedSession> principalCache = new(StringComparer.Ordinal);

    // "account\nsource" -> (attempts, window start). Fixed one-minute window; bounded and self-purging.
    // Its key carries an attacker-chosen account name, so this map alone cannot bound a flood — see
    // RegisterAttempt for why the per-source map below is the one that does.
    private readonly ConcurrentDictionary<string, (int Count, DateTime WindowStart)> loginAttempts = new(StringComparer.Ordinal);

    // source -> (attempts, window start), counted across every account that source names. The key is
    // not chosen by the request, so one caller occupies exactly one entry here no matter what it sends.
    private readonly ConcurrentDictionary<string, (int Count, DateTime WindowStart)> sourceAttempts = new(StringComparer.Ordinal);

    // A fixed verifier used to spend comparable work on an unknown/passwordless user so a failed login
    // takes about as long whether or not the account exists (reduces enumeration by timing).
    // Per-instance because its cost must match this engine's configured iteration count — a dummy
    // that hashes with different work would reintroduce the timing signal it exists to remove.
    private readonly Lazy<Credential> DummyCredential;

    private static readonly TimeSpan RateWindow = TimeSpan.FromMinutes(1);

    /// <summary>
    /// How long a login waits for a key-derivation slot before it is refused as busy: two seconds.
    /// <b>Test-only setter:</b> a test shortens it so that a busy refusal takes milliseconds. Engine code
    /// never sets it.
    /// </summary>
    internal TimeSpan KdfSlotWait { get; set; } = TimeSpan.FromSeconds(2);

    /// <summary>
    /// <b>Test-only:</b> the key-derivation slots, so a test can take them and make the next login wait for
    /// one. Engine code uses them only through <see cref="TryEnterKdfAsync"/>.
    /// </summary>
    internal SemaphoreSlim KdfSlotsForTests => kdfConcurrency;

    /// <summary><b>Test-only:</b> how many logins wait for a key-derivation slot now.</summary>
    internal int KdfWaitersForTests => Volatile.Read(ref kdfWaiters);

    /// <summary>
    /// How many logins can wait for a key-derivation slot at one time, as a multiple of the slots. A
    /// login past this is refused as busy at once.
    ///
    /// <para>A busy refusal does not count against the rate limits (see <see cref="LoginAsync"/>), so the
    /// rate limits do not bound how many logins wait. This cap does. It is far above the queue a slot
    /// can clear within <see cref="KdfSlotWait"/>, so a login it refuses would be refused as busy after
    /// the wait anyway.</para>
    /// </summary>
    private const int KdfWaitersPerSlot = 8;

    private readonly int maxKdfWaiters;

    // Logins that wait for a key-derivation slot now. Bounded by maxKdfWaiters.
    private int kdfWaiters;

    /// <summary>
    /// Where one login attempt was counted, so that <see cref="Refund"/> can take it back from the same
    /// windows. <see cref="AccountKey"/> is null when the per-(account, source) map was full and the
    /// attempt was counted per source only.
    /// </summary>
    private readonly record struct AttemptReceipt(
        string Source,
        DateTime SourceWindowStart,
        string? AccountKey,
        DateTime AccountWindowStart);

    /// <summary>
    /// One cached authorization decision, plus everything needed to tell whether it is still the right
    /// one without going back to storage.
    ///
    /// <para><see cref="Generation"/> is the catalog coherence generation the principal was built
    /// under. <see cref="CredentialEpoch"/> and <see cref="AuthorizationEpoch"/> are the account's two
    /// epochs at that moment. Together they answer the question a hit has to answer — "has anything
    /// that produced this changed?" — with two integer comparisons and no storage access. See
    /// <see cref="ResolvePrincipalAsync"/> for how the two checks divide the work.</para>
    /// </summary>
    private readonly record struct CachedSession(
        Principal Principal,
        byte[] SecretMac,
        DateTime Expires,
        long Generation,
        long CredentialEpoch,
        long AuthorizationEpoch);

    /// <summary>Configuration for the engine this service serves; injected, never ambient.</summary>
    private readonly CamusDBOptions options;

    public AuthService(Task<AuthCatalog> catalogTask, CamusDBOptions options)
    {
        this.catalogTask = catalogTask;
        this.options = options;

        // Sized from the injected configuration rather than a field initializer, which cannot see it.
        kdfConcurrency = new SemaphoreSlim(options.LoginKdfMaxConcurrency, options.LoginKdfMaxConcurrency);
        maxKdfWaiters = (int)Math.Min((long)options.LoginKdfMaxConcurrency * KdfWaitersPerSlot, int.MaxValue);
        DummyCredential = new Lazy<Credential>(() => PasswordHasher.Hash("camusdb-dummy-password", options.PasswordHashIterations));
    }

    private static string Normalize(string name) => name.ToLowerInvariant();

    /// <summary>
    /// Verifies credentials and, on success, issues a short-lived opaque bearer token whose session is
    /// persisted (storing only the token's HMAC). Failure — unknown user, no password, or wrong
    /// password — throws <see cref="CamusDBErrorCodes.AuthenticationFailed"/> with a uniform shape after
    /// spending comparable work. Rate-limited per <paramref name="source"/> and per
    /// (account, <paramref name="source"/>); a login flood surfaces as
    /// <see cref="CamusDBErrorCodes.TooManyAuthAttempts"/>.
    ///
    /// <para>Returns the session's absolute expiry alongside the token: it is the same deadline
    /// <see cref="ResolvePrincipalAsync"/> later enforces, so a client can renew ahead of it instead of
    /// guessing a lifetime or waiting for a request to fail.</para>
    ///
    /// <para>An account name longer than <see cref="CamusDBConstants.MaxAccountNameLength"/> is refused
    /// with <see cref="CamusDBErrorCodes.InvalidInput"/> before anything else, and is not counted: the
    /// rate limiter keys on the name, so counting it would keep a copy of it.</para>
    ///
    /// <para><b>A login refused as busy does not count against the rate limits.</b> It verified no
    /// password, so it is not a guess, and it used no key-derivation time. When it counted, a burst of
    /// logins from one address (a pod that holds one account for each of many databases, all logging in
    /// again together) filled the per-source window with busy refusals within seconds. The window then
    /// refused every account from that address until it started again, and the clients' retries filled
    /// the next window the same way. A refusal by the rate limiter carries
    /// <see cref="CamusDBException.RetryAfter"/>: the time until the window that refused it starts
    /// again.</para>
    /// </summary>
    public async Task<LoginResult> LoginAsync(string user, string password, string source = "")
    {
        // Startup already refuses an absent or weak key (see AuthSecretPolicy), so reaching this with
        // an empty one means the engine was built without that path — a test harness, or a host that
        // skipped bootstrap. Kept as a guard rather than removed: minting a token under an empty HMAC
        // key would produce a forgeable session, and failing here is cheaper than discovering that.
        // The code is a server fault: the caller of a login cannot fix the node's configuration.
        if (string.IsNullOrEmpty(options.AccessTokenServerKey))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInternalOperation, "Access token server key is not configured");

        // Before the name is normalized, counted, looked up or logged: no account has a longer name,
        // and every one of those steps would otherwise keep or write a copy of whatever size the
        // caller sent. The bound is public, so refusing early tells the caller nothing about accounts.
        if (user.Length > CamusDBConstants.MaxAccountNameLength)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"Account name exceeds the maximum of {CamusDBConstants.MaxAccountNameLength} characters");

        string normalized = Normalize(user);
        AttemptReceipt receipt = RegisterAttempt(normalized, source);

        AuthCatalog catalog = await catalogTask.ConfigureAwait(false);
        UserRecord? record = await catalog.TryGetUserAsync(normalized).ConfigureAwait(false);

        bool ok;
        if (!await TryEnterKdfAsync().ConfigureAwait(false))
        {
            Refund(receipt);
            throw new CamusDBException(CamusDBErrorCodes.TooManyAuthAttempts, "Authentication is busy; retry shortly");
        }

        try
        {
            // Always run a verification (real or dummy) so timing does not reveal whether the account
            // exists or has a password. PasswordHasher.Verify caps oversized input before the KDF.
            if (record?.Credential is not null)
            {
                ok = PasswordHasher.Verify(password, record.Credential);
            }
            else
            {
                _ = PasswordHasher.Verify(password, DummyCredential.Value); // spend comparable work, discard
                ok = false;
            }
        }
        finally
        {
            kdfConcurrency.Release();
        }

        if (!ok || record is null)
            throw new CamusDBException(CamusDBErrorCodes.AuthenticationFailed, "Authentication failed");

        TokenCodec.MintedToken token = TokenCodec.Mint();
        DateTime now = DateTime.UtcNow;
        DateTime expiresAt = now.Add(options.AccessTokenTtl);
        SessionRecord session = new()
        {
            TokenId = token.TokenId,
            User = normalized,
            SecretMac = TokenCodec.ComputeMac(options.AccessTokenServerKey, token.TokenId, token.Secret),
            CredentialEpoch = record.CredentialEpoch,
            AuthorizationEpoch = record.AuthorizationEpoch,
            IssuedAt = now,
            ExpiresAt = expiresAt,
        };
        await catalog.CreateSessionAsync(session).ConfigureAwait(false);

        return new LoginResult(token.Bearer, expiresAt);
    }

    /// <summary>
    /// Resolves a bearer token to a <see cref="Principal"/>, or throws
    /// <see cref="CamusDBErrorCodes.AuthenticationFailed"/>. A cache hit still recomputes and
    /// constant-time-compares the token's secret HMAC before trusting it — the cache never authenticates
    /// by token id alone. On a miss it validates the HMAC, expiry/revocation, and that the session's
    /// captured credential epoch still matches the user's, then caches the resolved principal bounded by
    /// the lesser of the session's absolute expiry and the cache TTL.
    ///
    /// <para><b>A hit is also checked against the catalog, in two steps, without touching storage.</b>
    /// First the catalog's coherence generation: unchanged means nothing in the catalog has moved since
    /// the entry was built, and this is the hot path — one volatile read of a local field. Second, when
    /// the generation has moved, the account's own two epochs: a grant or revoke advances its
    /// authorization epoch and a password change advances its credential epoch, so an account whose
    /// epochs are both unchanged is unaffected by whatever moved and its entry is restamped rather than
    /// rebuilt. Anything else falls through to the full path.</para>
    ///
    /// <para>That pairing is why an authorization change applies on the very next request on this node
    /// rather than when the cache entry happens to expire, and why one <c>GRANT</c> does not force every
    /// session on the node to re-read its own. It is sound only because the catalog publishes its
    /// generation after the maps that generation describes.</para>
    /// </summary>
    public async Task<Principal> ResolvePrincipalAsync(string? bearer)
    {
        if (!TokenCodec.TryParse(bearer, out string tokenId, out string secret))
            throw new CamusDBException(CamusDBErrorCodes.AuthenticationFailed, "Authentication failed");

        byte[] presentedMac = TokenCodec.ComputeMac(options.AccessTokenServerKey, tokenId, secret);

        // Cache hit is trusted ONLY when the presented secret still matches — a wrong secret with a
        // known id falls through to full validation (which also fails).
        if (principalCache.TryGetValue(tokenId, out CachedSession cached)
            && cached.Expires > DateTime.UtcNow
            && TokenCodec.MacEquals(presentedMac, cached.SecretMac)
            && TryRevalidateAgainstCatalog(tokenId, cached))
        {
            return cached.Principal;
        }

        AuthCatalog catalog = await catalogTask.ConfigureAwait(false);

        // Read the stamp BEFORE the records it will describe. A mutation that lands during the reads
        // below then leaves the entry stamped behind its own data, which costs one extra revalidation
        // and is always safe. Stamping afterwards would do the opposite — mark data read before a
        // change as belonging to the generation after it — and the next cache hit would serve it.
        long generationAtRead = catalog.LocalGeneration;

        // The strict read: a session that could not be read is not a session that does not exist.
        // Answering a storage hiccup with "authentication failed" tells every client to throw its
        // token away and log in again, and ends every long-lived stream on the node; a retryable
        // failure costs one retry.
        SessionRecord? session = await catalog.TryGetSessionStrictAsync(tokenId).ConfigureAwait(false);
        if (session is null || session.Revoked || session.ExpiresAt <= DateTime.UtcNow)
            throw new CamusDBException(CamusDBErrorCodes.AuthenticationFailed, "Authentication failed");

        if (!TokenCodec.MacEquals(presentedMac, session.SecretMac))
            throw new CamusDBException(CamusDBErrorCodes.AuthenticationFailed, "Authentication failed");

        UserRecord? user = await catalog.TryGetUserAsync(session.User).ConfigureAwait(false);
        if (user is null || user.CredentialEpoch != session.CredentialEpoch)
            throw new CamusDBException(CamusDBErrorCodes.AuthenticationFailed, "Authentication failed");

        IReadOnlyList<GrantRecord> grants = await catalog.ListGrantsAsync(session.User).ConfigureAwait(false);
        Principal principal = new(session.User, user.IsSuperuser, grants, user.Id);

        CachePrincipal(tokenId, principal, session.SecretMac, session.ExpiresAt, generationAtRead, user);
        return principal;
    }

    /// <summary>
    /// Decides whether a cache hit may still be served, without a storage read and without awaiting.
    ///
    /// <para>Returns true when the catalog has not moved since the entry was built, and also when it
    /// has moved but this account's credential and authorization epochs are both unchanged — nothing
    /// that produced this principal is different, so the entry is restamped to the current generation
    /// and kept. Returns false when the account's epochs moved, when its record is gone, or when the
    /// catalog is not open yet, all of which the caller answers by resolving from storage.</para>
    ///
    /// <para>Comparing the epochs against the cached maps is correct precisely because the generation
    /// being compared is the generation those maps stand at — the catalog publishes the two in that
    /// order. Reading them the other way round would compare an account's state at one generation with
    /// a stamp from another.</para>
    /// </summary>
    private bool TryRevalidateAgainstCatalog(string tokenId, CachedSession cached)
    {
        if (!catalogTask.IsCompletedSuccessfully)
            return false;

        AuthCatalog catalog = catalogTask.Result;

        long generation = catalog.LocalGeneration;
        if (generation == cached.Generation)
            return true;

        UserRecord? user = catalog.TryGetUserCached(cached.Principal.UserName);
        if (user is null
            || user.CredentialEpoch != cached.CredentialEpoch
            || user.AuthorizationEpoch != cached.AuthorizationEpoch)
        {
            return false;
        }

        // TryUpdate, not an assignment: the entry is rewritten only while it is still exactly the one
        // read above. A flush that cleared the cache between the read and here would otherwise see a
        // pre-flush decision written straight back into it.
        principalCache.TryUpdate(tokenId, cached with { Generation = generation }, cached);
        return true;
    }

    /// <summary>
    /// The coherence generation of this engine's authentication catalog, or zero while the catalog is
    /// still opening.
    ///
    /// <para>Published for a transport that holds a resolved principal for longer than one request — a
    /// long-lived duplex stream — so it can tell in constant time that the catalog moved and re-resolve,
    /// instead of serving an authorization snapshot taken when the stream opened.</para>
    /// </summary>
    public long AuthorizationGeneration =>
        catalogTask.IsCompletedSuccessfully ? catalogTask.Result.LocalGeneration : 0;

    /// <summary>
    /// Drops every cached authorization decision on this node, so the next request for each token is
    /// resolved from the catalog.
    ///
    /// <para>The flush statements need this as a separate step: a flush changes no account's epochs, so
    /// the per-account revalidation in <see cref="TryRevalidateAgainstCatalog"/> would restamp every
    /// entry and keep it. That narrowing is right for an ordinary grant and wrong for an operator
    /// saying "drop what you think you know".</para>
    /// </summary>
    public void DropPrincipalCache() => principalCache.Clear();

    // -----------------------------------------------------------------------
    // Long-lived streams — see StreamAuthority for the two-phase model
    // -----------------------------------------------------------------------

    private static CamusDBException AuthenticationFailed() =>
        new(CamusDBErrorCodes.AuthenticationFailed, "Authentication failed");

    /// <summary>
    /// Authenticates a long-lived stream from the token in its opening metadata, and returns the
    /// authority every operation on that stream then resolves its principal from. Throws
    /// <see cref="CamusDBErrorCodes.AuthenticationFailed"/> exactly where
    /// <see cref="ResolvePrincipalAsync"/> would.
    ///
    /// <para>The revocation epoch is read <b>before</b> the session is confirmed present, and the order
    /// is what makes the pair sound. A revoke-all deletes the sessions first and advances the epoch
    /// afterwards, so a stream that still found its session is certain to hold an epoch from before
    /// that revocation's advance, and will see the advance later. Read the other way round, a stream
    /// could capture the new epoch and a session the revocation was about to delete, and outlive it.</para>
    ///
    /// <para>Starts the one scheduled lookup described on <see cref="StreamAuthority"/>. The caller owns
    /// the returned object and must dispose it when the stream closes, which stops that lookup.</para>
    /// </summary>
    public async Task<StreamAuthority> OpenStreamAuthorityAsync(string? bearer)
    {
        if (!TokenCodec.TryParse(bearer, out string tokenId, out _))
            throw AuthenticationFailed();

        AuthCatalog catalog = await catalogTask.ConfigureAwait(false);

        long revocationEpoch = await catalog.ReadSessionRevocationEpochAsync().ConfigureAwait(false);
        long generation = catalog.LocalGeneration;

        Principal principal = await ResolvePrincipalAsync(bearer).ConfigureAwait(false);

        // The resolve above may have been served from the principal cache, which can outlive a deleted
        // session by up to the cache TTL. A stream is about to hold this authority for far longer than
        // one request, so its session is confirmed against storage, and its expiry is needed anyway.
        SessionRecord? session = await catalog.TryGetSessionStrictAsync(tokenId).ConfigureAwait(false);
        if (session is null || session.Revoked || session.ExpiresAt <= DateTime.UtcNow)
            throw AuthenticationFailed();

        StreamAuthority authority = new(bearer!, tokenId, session, principal, revocationEpoch);
        Publish(authority, principal, generation);

        _ = WatchStreamExpiryAsync(authority);

        return authority;
    }

    /// <summary>
    /// Returns the principal the stream's next operation runs as, refreshing it when the snapshot has
    /// aged past <see cref="CamusDBOptions.AuthenticationCacheTtl"/> or the catalog generation moved.
    ///
    /// <para>The common case is one clock read and two field reads, completes synchronously, and
    /// allocates nothing — which is why this returns a <see cref="ValueTask{TResult}"/>: it runs once
    /// per operation on a multiplexed stream. The generation check is what makes a change on this node
    /// reach the very next operation instead of the end of the cache window.</para>
    ///
    /// <para>Throws <see cref="CamusDBErrorCodes.AuthenticationFailed"/> once the authority has ended,
    /// and on every call after that. Any other failure is a storage read that did not complete; it
    /// says nothing about the authority, which stays as it was.</para>
    /// </summary>
    public ValueTask<Principal> ResolveStreamPrincipalAsync(StreamAuthority authority)
    {
        StreamAuthority.Snapshot? current = authority.Current;

        if (current is not null
            && !authority.HasEnded
            && Environment.TickCount64 < current.RefreshAtTicks
            && AuthorizationGeneration == current.Generation)
        {
            return new ValueTask<Principal>(current.Principal);
        }

        return new ValueTask<Principal>(RefreshStreamAuthorityAsync(authority));
    }

    private void Publish(StreamAuthority authority, Principal principal, long generation)
    {
        authority.Current = new StreamAuthority.Snapshot(
            principal,
            Environment.TickCount64 + (long)options.AuthenticationCacheTtl.TotalMilliseconds,
            generation);
    }

    /// <summary>
    /// Resolves the stream's principal again under its gate, moving it from token-bound to
    /// account-bound when its token's lifetime has run out, or ending it when the authority is gone.
    /// Shared by the per-operation path and the scheduled expiry lookup, so both reach the same
    /// verdict by the same steps whichever gets there first.
    /// </summary>
    private async Task<Principal> RefreshStreamAuthorityAsync(StreamAuthority authority)
    {
        await authority.Gate.WaitAsync().ConfigureAwait(false);

        try
        {
            if (authority.HasEnded)
                throw AuthenticationFailed();

            // Read before anything it will stamp: a change landing during the reads below then leaves
            // the snapshot stamped behind its own data, which costs one more refresh and is safe.
            long generation = AuthorizationGeneration;

            Principal principal = authority.Phase == StreamAuthority.TokenBound
                ? await ResolveTokenBoundAsync(authority).ConfigureAwait(false)
                : await ResolveAccountBoundAsync(authority).ConfigureAwait(false);

            Publish(authority, principal, generation);
            return principal;
        }
        finally
        {
            authority.Gate.Release();

            // Outside the gate: a listener may run the stream's teardown inline.
            if (authority.HasEnded)
                authority.SignalEnded();
        }
    }

    /// <summary>
    /// Inside the token's lifetime, the token itself is the authority and a failed resolve is a
    /// revocation. At or past the expiry, the session record decides — see <see cref="StreamAuthority"/>.
    /// </summary>
    private async Task<Principal> ResolveTokenBoundAsync(StreamAuthority authority)
    {
        if (DateTime.UtcNow < authority.ExpiresAt)
        {
            try
            {
                return await ResolvePrincipalAsync(authority.Bearer).ConfigureAwait(false);
            }
            catch (CamusDBException ex) when (ex.Code == CamusDBErrorCodes.AuthenticationFailed)
            {
                // A resolve that started inside the lifetime can finish outside it, and then its
                // failure is the expiry, not a revocation. Only a failure that is still inside the
                // lifetime afterwards is evidence that the session was ended early.
                if (DateTime.UtcNow < authority.ExpiresAt)
                {
                    authority.Phase = StreamAuthority.Ended;
                    throw;
                }
            }
        }

        AuthCatalog catalog = await catalogTask.ConfigureAwait(false);
        SessionRecord? session = await catalog.TryGetSessionStrictAsync(authority.TokenId).ConfigureAwait(false);

        // Every early ending deletes the record: a logout, a revoke-all, a drop of the account. The
        // sweep deletes it too, but only after its retention window — so inside the window "absent"
        // means "ended early", and past it the evidence is gone and the answer must be the safe one.
        if (session is null || session.Revoked || !TokenCodec.MacEquals(authority.SecretMac, session.SecretMac))
        {
            authority.Phase = StreamAuthority.Ended;
            throw AuthenticationFailed();
        }

        authority.Phase = StreamAuthority.AccountBound;
        return await ResolveAccountBoundAsync(authority).ConfigureAwait(false);
    }

    /// <summary>
    /// Builds the principal from the account the stream authenticated as, after confirming that the
    /// account is still the one that authenticated: same immutable id (so a dropped and re-created
    /// name inherits nothing), same credential epoch (so a password change ends the stream, as it
    /// ends a token), and no revoke-all since the stream opened.
    /// </summary>
    private async Task<Principal> ResolveAccountBoundAsync(StreamAuthority authority)
    {
        AuthCatalog catalog = await catalogTask.ConfigureAwait(false);

        UserRecord? user = await catalog.TryGetUserAsync(authority.UserName).ConfigureAwait(false);
        if (user is null
            || !string.Equals(user.Id, authority.UserId, StringComparison.Ordinal)
            || user.CredentialEpoch != authority.CredentialEpoch)
        {
            authority.Phase = StreamAuthority.Ended;
            throw AuthenticationFailed();
        }

        // The epoch moves only in a transaction that also moves the generation, so it is re-read only
        // when the generation has. Generation first, epoch second: an advance that lands between the
        // two reads is then seen by this epoch read, and one that lands after both moves the
        // generation past the value recorded here.
        long generation = catalog.LocalGeneration;
        if (generation != authority.RevocationCheckedAtGeneration)
        {
            long revocationEpoch = await catalog.ReadSessionRevocationEpochAsync().ConfigureAwait(false);
            if (revocationEpoch != authority.RevocationEpoch)
            {
                authority.Phase = StreamAuthority.Ended;
                throw AuthenticationFailed();
            }

            authority.RevocationCheckedAtGeneration = generation;
        }

        IReadOnlyList<GrantRecord> grants = await catalog.ListGrantsAsync(authority.UserName).ConfigureAwait(false);
        return new Principal(authority.UserName, user.IsSuperuser, grants, user.Id);
    }

    /// <summary>
    /// The scheduled expiry lookup of one stream: waits for the token's expiry, then runs the same
    /// refresh an operation would, so that an idle stream decides "expired or ended early" while the
    /// session record that answers it still exists.
    ///
    /// <para>Owned by the <see cref="StreamAuthority"/> it serves and stopped by its disposal. It never
    /// throws: a verdict is recorded on the authority, and a storage read that fails is retried for as
    /// long as the record can still exist. Past that, the next operation reaches the safe verdict by
    /// itself, so there is nothing left for this task to do.</para>
    /// </summary>
    private async Task WatchStreamExpiryAsync(StreamAuthority authority)
    {
        CancellationToken closed = authority.Closed;
        TimeSpan longestDelay = TimeSpan.FromHours(1); // Task.Delay caps out near 49 days

        try
        {
            while (true)
            {
                TimeSpan remaining = authority.ExpiresAt - DateTime.UtcNow;
                if (remaining <= TimeSpan.Zero)
                    break;

                await Task.Delay(remaining < longestDelay ? remaining : longestDelay, closed).ConfigureAwait(false);
            }

            DateTime giveUpAt = authority.ExpiresAt.AddMilliseconds(Math.Max(0, options.ExpiredSessionRetentionMs));

            while (!closed.IsCancellationRequested && authority.Phase == StreamAuthority.TokenBound)
            {
                try
                {
                    await RefreshStreamAuthorityAsync(authority).ConfigureAwait(false);
                    return;
                }
                catch (CamusDBException ex) when (ex.Code == CamusDBErrorCodes.AuthenticationFailed)
                {
                    return; // the verdict is recorded on the authority, and its stream was signalled
                }
                catch (Exception)
                {
                    if (DateTime.UtcNow >= giveUpAt)
                        return;

                    await Task.Delay(TimeSpan.FromSeconds(1), closed).ConfigureAwait(false);
                }
            }
        }
        catch (OperationCanceledException)
        {
            // The stream closed first.
        }
    }

    /// <summary>Runs the schema change of <c>OWNER TO</c> under the owner fence of the routine (see <see cref="AuthCatalog.ChangeRoutineOwnerAsync"/>).</summary>
    internal async Task ChangeRoutineOwnerAsync(GrantScope scope, string? newOwnerId, Transactions.KvTransaction? transaction, Func<Task> change)
    {
        AuthCatalog catalog = await catalogTask.ConfigureAwait(false);
        await catalog.ChangeRoutineOwnerAsync(scope, newOwnerId, transaction, change).ConfigureAwait(false);
    }

    /// <summary>Looks up a user record by name, or null when no such user exists.</summary>
    public async Task<UserRecord?> TryGetUserAsync(string name)
    {
        AuthCatalog catalog = await catalogTask.ConfigureAwait(false);
        return await catalog.TryGetUserAsync(name).ConfigureAwait(false);
    }

    /// <summary>
    /// Loads the principal a stored object's <b>owner</b> stands for, or null when that owner can no
    /// longer be established.
    /// </summary>
    /// <remarks>
    /// Verifies the immutable id as well as the name, which is the whole point: a user can be dropped
    /// and a new one created under the same name, and resolving by name alone would silently hand the
    /// old owner's authority to the new account. A mismatch, a missing user, or an owner recorded
    /// before user ids existed all return null so the caller fails closed rather than falling back to
    /// something weaker.
    /// </remarks>
    public async Task<Principal?> TryLoadOwnerPrincipalAsync(string ownerName, string? ownerId)
    {
        if (string.IsNullOrEmpty(ownerName) || string.IsNullOrEmpty(ownerId))
            return null;

        AuthCatalog catalog = await catalogTask.ConfigureAwait(false);

        UserRecord? user = await catalog.TryGetUserAsync(ownerName).ConfigureAwait(false);
        if (user is null || !string.Equals(user.Id, ownerId, StringComparison.Ordinal))
            return null;

        IReadOnlyList<GrantRecord> grants = await catalog.ListGrantsAsync(ownerName).ConfigureAwait(false);
        return new Principal(user.Name, user.IsSuperuser, grants, user.Id);
    }

    /// <summary>
    /// Revokes the presented token's session (logout). The <b>full</b> token is validated first — a
    /// token id with a wrong/absent secret does not delete anyone's session (that would be a DoS by id
    /// alone). Malformed tokens and already-absent sessions are idempotent no-ops.
    /// </summary>
    public async Task LogoutAsync(string? bearer)
    {
        if (!TokenCodec.TryParse(bearer, out string tokenId, out string secret))
            return;

        AuthCatalog catalog = await catalogTask.ConfigureAwait(false);
        SessionRecord? session = await catalog.TryGetSessionAsync(tokenId).ConfigureAwait(false);
        if (session is null)
            return;

        byte[] presentedMac = TokenCodec.ComputeMac(options.AccessTokenServerKey, tokenId, secret);
        if (!TokenCodec.MacEquals(presentedMac, session.SecretMac))
            return; // wrong secret — not authorized to revoke this session

        principalCache.TryRemove(tokenId, out _);
        await catalog.DeleteSessionAsync(tokenId).ConfigureAwait(false);
    }

    /// <summary>
    /// Stores one resolved authorization decision, stamped with the catalog generation its records were
    /// read under and with the account's two epochs, so <see cref="TryRevalidateAgainstCatalog"/> can
    /// judge a later hit without touching storage.
    /// </summary>
    /// <param name="generationAtRead">
    /// The generation observed <b>before</b> the records were read — see the comment at the read site.
    /// A stamp behind its own data is safe; a stamp ahead of it is not.
    /// </param>
    private void CachePrincipal(
        string tokenId,
        Principal principal,
        byte[] secretMac,
        DateTime sessionExpiresAt,
        long generationAtRead,
        UserRecord user)
    {
        DateTime now = DateTime.UtcNow;
        if (principalCache.Count >= options.AuthenticationCacheMaxEntries)
        {
            foreach (KeyValuePair<string, CachedSession> entry in principalCache)
            {
                if (entry.Value.Expires <= now)
                    principalCache.TryRemove(entry.Key, out _);
            }
            if (principalCache.Count >= options.AuthenticationCacheMaxEntries)
                return; // still full — skip caching rather than grow unbounded
        }

        // Never trust the cache past the token's own absolute lifetime.
        DateTime expires = now.Add(options.AuthenticationCacheTtl);
        if (sessionExpiresAt < expires)
            expires = sessionExpiresAt;

        principalCache[tokenId] = new CachedSession(
            principal, secretMac, expires, generationAtRead, user.CredentialEpoch, user.AuthorizationEpoch);
    }

    /// <summary>
    /// Counts one login attempt against two rolling-minute ceilings, and throws
    /// <see cref="CamusDBErrorCodes.TooManyAuthAttempts"/> when either is exceeded.
    ///
    /// <para><b>Why there are two ceilings, not one.</b> The per-(account, source) counter is the
    /// brute-force stop, but its key contains an account name the caller chooses freely. A caller that
    /// varies the name lands on a fresh key every time, so it never reaches that ceiling and instead
    /// inserts one map entry per attempt. The per-source counter closes that: its key is the connection's
    /// own address, which the request cannot pick, so a flood from one place occupies one entry and trips
    /// one ceiling however many accounts it names.</para>
    ///
    /// <para><b>The two maps must fail differently when full.</b> Filling the per-source map takes that
    /// many distinct addresses, which is an attack in itself, so it fails closed. The per-(account,
    /// source) map is filled by naming accounts, so failing closed there would let one caller refuse
    /// logins for every user on the node; it stops recording new keys instead and leaves admission to
    /// the per-source ceiling, which has already counted the attempt.</para>
    ///
    /// <para>Both counters advance on success as well as failure, so a valid credential replayed in a
    /// loop is bounded too. A login later refused as busy is the one exception: <see cref="Refund"/>
    /// takes it back with the receipt this returns.</para>
    ///
    /// <para>The two refusals have different messages, so a log line or a client tells which ceiling
    /// refused the attempt. Both carry <see cref="CamusDBException.RetryAfter"/>: the time until the
    /// window that refused it starts again.</para>
    /// </summary>
    private AttemptReceipt RegisterAttempt(string account, string source)
    {
        DateTime now = DateTime.UtcNow;

        // The per-source ceiling first: it is the one that holds when the account name varies, and it
        // must count the attempt even if the finer counter below is skipped.
        if (!TryPurgeToCapacity(sourceAttempts, now))
            throw new CamusDBException(CamusDBErrorCodes.TooManyAuthAttempts, "Authentication is saturated; retry later");

        (int sourceCount, DateTime sourceWindowStart) = Count(sourceAttempts, source, now);
        if (sourceCount > options.LoginMaxAttemptsPerSourcePerMinute)
            throw RateLimited("Too many authentication attempts from this address; retry later", sourceWindowStart, now);

        // A full per-(account, source) map sheds keys it is not already tracking, rather than refusing
        // the request. The attempt is counted above either way, so nothing goes unbounded — only the
        // finer attribution is lost, and only for accounts first seen while a flood is in progress. A
        // key already in the map keeps counting, so an attack cannot mask a brute-force attempt against
        // an account that was being tracked before it started.
        string key = $"{account}\n{source}";
        if (!TryPurgeToCapacity(loginAttempts, now) && !loginAttempts.ContainsKey(key))
            return new AttemptReceipt(source, sourceWindowStart, null, default);

        (int accountCount, DateTime accountWindowStart) = Count(loginAttempts, key, now);
        if (accountCount > options.LoginMaxAttemptsPerMinute)
            throw RateLimited("Too many authentication attempts for this account; retry later", accountWindowStart, now);

        return new AttemptReceipt(source, sourceWindowStart, key, accountWindowStart);
    }

    /// <summary>
    /// The refusal of a rate limiter, with <see cref="CamusDBException.RetryAfter"/> set to the time until
    /// the window that refused it starts again. <see cref="Count"/> starts a new window only once more
    /// than <see cref="RateWindow"/> has passed, so one millisecond is added.
    /// </summary>
    private static CamusDBException RateLimited(string message, DateTime windowStart, DateTime now)
    {
        TimeSpan untilNextWindow = windowStart + RateWindow - now;
        if (untilNextWindow < TimeSpan.Zero)
            untilNextWindow = TimeSpan.Zero;

        return new CamusDBException(CamusDBErrorCodes.TooManyAuthAttempts, message)
        {
            RetryAfter = untilNextWindow + TimeSpan.FromMilliseconds(1),
        };
    }

    /// <summary>
    /// Advances <paramref name="key"/>'s counter within the current window and returns the new count
    /// with the start of the window it was counted in. A window older than <see cref="RateWindow"/>
    /// restarts at one.
    /// </summary>
    private static (int Count, DateTime WindowStart) Count(
        ConcurrentDictionary<string, (int Count, DateTime WindowStart)> map, string key, DateTime now)
    {
        return map.AddOrUpdate(
            key,
            _ => (1, now),
            (_, existing) => now - existing.WindowStart > RateWindow ? (1, now) : (existing.Count + 1, existing.WindowStart));
    }

    /// <summary>
    /// Takes back an attempt that <see cref="RegisterAttempt"/> counted, for a login that was refused
    /// as busy. See <see cref="LoginAsync"/> for why that refusal does not count.
    /// </summary>
    private void Refund(AttemptReceipt receipt)
    {
        Uncount(sourceAttempts, receipt.Source, receipt.SourceWindowStart);

        if (receipt.AccountKey is not null)
            Uncount(loginAttempts, receipt.AccountKey, receipt.AccountWindowStart);
    }

    /// <summary>
    /// Decrements <paramref name="key"/>'s counter if it is still in the window the attempt was counted
    /// in. A window that started again since then no longer holds the attempt, so it is left alone.
    /// </summary>
    private static void Uncount(
        ConcurrentDictionary<string, (int Count, DateTime WindowStart)> map, string key, DateTime windowStart)
    {
        while (map.TryGetValue(key, out (int Count, DateTime WindowStart) current))
        {
            if (current.WindowStart != windowStart || current.Count <= 0)
                return;

            if (map.TryUpdate(key, (current.Count - 1, current.WindowStart), current))
                return;
        }
    }

    /// <summary>
    /// Takes a key-derivation slot, and waits up to <see cref="KdfSlotWait"/> for one when none is free.
    /// Returns false when no slot came free in that time, and at once when
    /// <see cref="maxKdfWaiters"/> logins already wait. A true return must be paired with a release of
    /// <see cref="kdfConcurrency"/>.
    /// </summary>
    private async Task<bool> TryEnterKdfAsync()
    {
        if (await kdfConcurrency.WaitAsync(0).ConfigureAwait(false))
            return true;

        if (Interlocked.Increment(ref kdfWaiters) > maxKdfWaiters)
        {
            Interlocked.Decrement(ref kdfWaiters);
            return false;
        }

        try
        {
            return await kdfConcurrency.WaitAsync(KdfSlotWait).ConfigureAwait(false);
        }
        finally
        {
            Interlocked.Decrement(ref kdfWaiters);
        }
    }

    /// <summary>
    /// Drops entries whose window has closed once <paramref name="map"/> reaches its configured size,
    /// and reports whether there is room for a new key. False means the purge could not free any, which
    /// each caller answers differently — see <see cref="RegisterAttempt"/>.
    /// </summary>
    private bool TryPurgeToCapacity(
        ConcurrentDictionary<string, (int Count, DateTime WindowStart)> map, DateTime now)
    {
        if (map.Count < options.LoginRateLimitMaxEntries)
            return true;

        foreach (KeyValuePair<string, (int Count, DateTime WindowStart)> entry in map)
        {
            if (now - entry.Value.WindowStart > RateWindow)
                map.TryRemove(entry.Key, out _);
        }

        return map.Count < options.LoginRateLimitMaxEntries;
    }
}
