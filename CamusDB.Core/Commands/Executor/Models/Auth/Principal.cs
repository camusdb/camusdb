/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.CommandsExecutor.Models;

/// <summary>
/// The authenticated identity and authorization snapshot for one request, resolved by the transport
/// from a bearer token and threaded into <c>CommandExecutor</c> via the ticket. Immutable for the
/// lifetime of the request.
///
/// <para>Enforcement is centralized in <see cref="HasPrivilege"/>: a superuser passes everything;
/// otherwise a grant satisfies a check when it holds the required privilege at the requested scope or
/// any broader one (global ⊃ database ⊃ table). Matching is by immutable id, never by name, so a
/// dropped-and-recreated object cannot inherit an old grant.</para>
/// </summary>
public sealed class Principal
{
    public string UserName { get; }

    /// <summary>
    /// The immutable id of the user this principal stands for, or null for a principal built from a
    /// record that predates user ids. Used where identity must survive a rename or outlive a name —
    /// notably view ownership, which must not transfer to a re-created username.
    /// </summary>
    public string? UserId { get; }

    public bool IsSuperuser { get; }

    private readonly IReadOnlyList<GrantRecord> grants;

    public Principal(string userName, bool isSuperuser, IReadOnlyList<GrantRecord> grants, string? userId = null)
    {
        UserName = userName;
        UserId = userId;
        IsSuperuser = isSuperuser;
        this.grants = grants;
    }

    /// <summary>
    /// True when this principal may perform <paramref name="required"/> on the object identified by
    /// <paramref name="databaseId"/> / <paramref name="tableId"/>. A superuser always passes. Otherwise
    /// a grant passes when its mask includes <paramref name="required"/> at a scope that covers the
    /// object: a global (<c>*.*</c>) grant covers everything, a database grant covers any table in that
    /// database, and a table grant covers only that table.
    /// </summary>
    public bool HasPrivilege(Privilege required, string databaseId, string? tableId)
    {
        if (IsSuperuser)
            return true;

        foreach (GrantRecord grant in grants)
        {
            if ((grant.Privileges & required) != required)
                continue;

            switch (grant.Scope.Kind)
            {
                case GrantScopeKind.Global:
                    return true;

                case GrantScopeKind.Database:
                    if (grant.Scope.DatabaseId == databaseId)
                        return true;
                    break;

                case GrantScopeKind.Table:
                    if (tableId is not null && grant.Scope.DatabaseId == databaseId && grant.Scope.TableId == tableId)
                        return true;
                    break;
            }
        }

        return false;
    }

    /// <summary>
    /// True when this principal holds a grant of <see cref="Privilege.Execute"/> on the routine
    /// <paramref name="routineId"/> of <paramref name="databaseId"/>, or is a superuser. This is the grant of
    /// the user only. Who else may call a routine (its owner, and every user when <c>PUBLIC</c> has the
    /// privilege) is decided where the record of the routine is known.
    /// </summary>
    public bool HasExecuteGrant(string databaseId, GrantScopeKind kind, string routineId)
    {
        if (IsSuperuser)
            return true;

        foreach (GrantRecord grant in grants)
        {
            if ((grant.Privileges & Privilege.Execute) != 0
                && grant.Scope.Kind == kind
                && grant.Scope.DatabaseId == databaseId
                && string.Equals(grant.Scope.RoutineId, routineId, StringComparison.Ordinal))
                return true;
        }

        return false;
    }

    /// <summary>True when this principal may administer users and grants (superuser only, for now).</summary>
    public bool CanAdministerUsers => IsSuperuser;

    /// <summary>
    /// True when this principal may read the node-wide diagnostics: a superuser, or a holder of
    /// <see cref="Privilege.Monitor"/>. The diagnostics are the node's own resource state
    /// (<c>GetNodeStats</c>, <c>GET /v1/admin/stats</c>), the diagnostic views (<c>SHOW ENGINE STATS</c>,
    /// <c>SHOW VARIABLES</c>, <c>SHOW SLOW QUERIES</c>, <c>SHOW STATEMENT STATS</c>, <c>SHOW INDEX USAGE</c>,
    /// <c>SHOW PARTITIONS</c>, <c>SHOW CLUSTER MEMBERS</c>, and every row of the activity lists), and the
    /// catalog: every database and table is visible (<see cref="CanSeeDatabase"/>, <see cref="HasAnyPrivilege"/>), and the table
    /// statements that read no row (<c>DESCRIBE</c>, <c>SHOW INDEXES</c>, <c>SHOW STATISTICS</c> and a plain
    /// <c>EXPLAIN</c> with no subquery) run on each table.
    ///
    /// <para>MONITOR gives no access to a row. A holder that is not a superuser reads the SQL text of
    /// another user only with its literals masked, gets no column bounds from <c>SHOW STATISTICS</c>, and
    /// cannot cancel or kill the work of another user. See <c>StatementAuthorizer</c> for where each
    /// rule is applied.</para>
    ///
    /// <para>Only a global grant counts. The grant validator refuses MONITOR at any narrower scope, so
    /// a database- or table-scoped grant that carries the bit can exist only if a record was written
    /// by something other than <c>GRANT</c>; ignoring it keeps the rule "MONITOR is on <c>*.*</c>"
    /// true at the point of use, not only at the point of grant.</para>
    /// </summary>
    public bool CanMonitorNode
    {
        get
        {
            if (IsSuperuser)
                return true;

            foreach (GrantRecord grant in grants)
            {
                if (grant.Scope.Kind == GrantScopeKind.Global && (grant.Privileges & Privilege.Monitor) != 0)
                    return true;
            }

            return false;
        }
    }

    /// <summary>
    /// True when this principal holds <b>at least one</b> privilege on the object identified by
    /// <paramref name="databaseId"/> / <paramref name="tableId"/>. This is the visibility test used by
    /// the catalog-listing surfaces (<c>SHOW TABLES</c>): a name is listed when the caller could do
    /// *something* with the object, which is weaker than the access checks in
    /// <see cref="HasPrivilege"/> — being able to see that a table exists does not imply being able to
    /// read it.
    ///
    /// <para>Scope covering follows <see cref="HasPrivilege"/>: a global grant makes everything
    /// visible, a database grant makes every table in that database visible. <c>MONITOR</c> makes every
    /// table visible too, because a monitoring account reads the statistics of each table. A null
    /// <paramref name="tableId"/> therefore only matches global/database grants, so an object whose id
    /// is unknown is listed only when the caller has database-wide (or broader) access.</para>
    /// </summary>
    public bool HasAnyPrivilege(string databaseId, string? tableId)
    {
        if (IsSuperuser || CanMonitorNode)
            return true;

        foreach (GrantRecord grant in grants)
        {
            // Only object privileges make an object visible. A grant of EXECUTE on a routine names a
            // routine, not a table.
            if ((grant.Privileges & Privilege.All) == Privilege.None)
                continue;

            switch (grant.Scope.Kind)
            {
                case GrantScopeKind.Global:
                    return true;

                case GrantScopeKind.Database:
                    if (grant.Scope.DatabaseId == databaseId)
                        return true;
                    break;

                case GrantScopeKind.Table:
                    if (tableId is not null && grant.Scope.DatabaseId == databaseId && grant.Scope.TableId == tableId)
                        return true;
                    break;
            }
        }

        return false;
    }

    /// <summary>
    /// True when grants of <c>EXECUTE</c> on routines are the only grants that let this principal see
    /// <paramref name="databaseId"/>. The database open then also asks <see cref="HasLiveRoutineGrant"/>, so a
    /// grant on a dropped routine does not keep the database, and its routines for <c>PUBLIC</c>, open to the user.
    /// </summary>
    internal bool SeesDatabaseOnlyThroughRoutines(string databaseId)
    {
        // MONITOR makes every database visible, so a grant on a dropped routine cannot hide one.
        if (IsSuperuser || CanMonitorNode)
            return false;

        bool throughRoutine = false;

        foreach (GrantRecord grant in grants)
        {
            if ((grant.Privileges & (Privilege.All | Privilege.Execute)) == Privilege.None)
                continue;

            if (grant.Scope.Kind == GrantScopeKind.Global)
                return false;

            if (grant.Scope.DatabaseId != databaseId)
                continue;

            if (!GrantScope.IsRoutine(grant.Scope.Kind))
                return false;

            throughRoutine = true;
        }

        return throughRoutine;
    }

    /// <summary>The databases that <see cref="SeesDatabaseOnlyThroughRoutines"/> is true for.</summary>
    internal IReadOnlySet<string> DatabasesSeenOnlyThroughRoutines()
    {
        HashSet<string> ids = new(StringComparer.Ordinal);

        if (IsSuperuser || CanMonitorNode)
            return ids;

        foreach (GrantRecord grant in grants)
        {
            if ((grant.Privileges & Privilege.Execute) != 0 && GrantScope.IsRoutine(grant.Scope.Kind)
                && !ids.Contains(grant.Scope.DatabaseId) && SeesDatabaseOnlyThroughRoutines(grant.Scope.DatabaseId))
                ids.Add(grant.Scope.DatabaseId);
        }

        return ids;
    }

    /// <summary>
    /// A copy of this principal without the grants that <paramref name="remove"/> selects. A listing of databases
    /// uses it to leave out the grants that give nothing.
    /// </summary>
    internal Principal WithoutGrants(Func<GrantRecord, bool> remove) =>
        new(UserName, IsSuperuser, [.. grants.Where(grant => !remove(grant))], UserId);

    /// <summary>True when this principal holds a grant of <c>EXECUTE</c> on a routine of <paramref name="schema"/> that still exists.</summary>
    internal bool HasLiveRoutineGrant(string databaseId, Schema schema)
    {
        foreach (GrantRecord grant in grants)
        {
            if ((grant.Privileges & Privilege.Execute) != 0 && GrantScope.IsRoutine(grant.Scope.Kind)
                && grant.Scope.DatabaseId == databaseId && ExecutableRoutine.IsLive(grant.Scope, schema))
                return true;
        }

        return false;
    }

    /// <summary>
    /// True when this principal should see <paramref name="databaseId"/> in <c>SHOW DATABASES</c>.
    ///
    /// <para>Unlike <see cref="HasAnyPrivilege"/> this deliberately looks *upward* as well as
    /// downward: a grant on a single table inside the database makes the database itself visible,
    /// because a caller who may touch <c>db.t</c> has to be able to discover <c>db</c> to reach it.
    /// Only the database's identity is revealed — which tables it contains is still filtered
    /// per-table by <c>SHOW TABLES</c>. A grant of <c>EXECUTE</c> on one routine counts for the same
    /// reason: without it, the user could not call the routine.</para>
    /// </summary>
    /// <remarks>
    /// A grant of <c>EXECUTE</c> on a routine that was dropped still counts here, because the routines are not
    /// known at this point. The database open checks it (<see cref="SeesDatabaseOnlyThroughRoutines"/>).
    /// </remarks>
    public bool CanSeeDatabase(string databaseId)
    {
        // MONITOR reveals every database, as it reveals every table (see HasAnyPrivilege).
        if (IsSuperuser || CanMonitorNode)
            return true;

        foreach (GrantRecord grant in grants)
        {
            if ((grant.Privileges & (Privilege.All | Privilege.Execute)) == Privilege.None)
                continue;

            if (grant.Scope.Kind == GrantScopeKind.Global)
                return true;

            // Database-, table- and routine-scoped grants all name their database, and any one is
            // enough to make that database discoverable.
            if (grant.Scope.DatabaseId == databaseId)
                return true;
        }

        return false;
    }
}
