/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.CommandsExecutor.Models;

/// <summary>
/// The object a grant applies to. The first three are ordered <c>Global ⊃ Database ⊃ Table</c>. The routine
/// kinds that follow are outside that order: no broader grant gives <see cref="Privilege.Execute"/>. Persisted
/// by value: never renumber.
/// </summary>
public enum GrantScopeKind
{
    /// <summary><c>*.*</c> — every database and table.</summary>
    Global = 0,

    /// <summary><c>db.*</c> — every table in one database.</summary>
    Database = 1,

    /// <summary><c>db.table</c> — one table.</summary>
    Table = 2,

    /// <summary><c>EXTENSION db.extension</c> — every member of one installed extension.</summary>
    Extension = 3,

    /// <summary><c>FUNCTION db.function</c> — one inline function.</summary>
    Function = 4,

    /// <summary><c>PROCEDURE db.procedure</c> — one inline procedure.</summary>
    Procedure = 5,
}

/// <summary>
/// The object a grant targets. Matching is done by <b>immutable id</b>
/// (<see cref="DatabaseId"/>/<see cref="TableId"/>), never by name: a drop-and-recreate of the same
/// name yields a new id, so a stale grant can never silently re-activate on a different object. The
/// display names are retained only so <c>SHOW GRANTS</c> can render the original <c>db</c>/<c>db.table</c>
/// text.
///
/// <para>A routine has no id of its own. <see cref="RoutineId"/> is made from its name and its creation time,
/// which identify one routine in the same way: neither a replace nor an update changes them, and a drop and a
/// new create does.</para>
///
/// <para><see cref="ScopeKey"/> is the order-preserving string embedded in the KV key of the grant. It uses
/// ids, not names, for the same reason matching does.</para>
/// </summary>
public sealed class GrantScope
{
    public GrantScopeKind Kind { get; set; }

    /// <summary>Immutable database id. Empty for <see cref="GrantScopeKind.Global"/>.</summary>
    public string DatabaseId { get; set; } = "";

    /// <summary>Immutable table id. Empty unless <see cref="GrantScopeKind.Table"/>.</summary>
    public string TableId { get; set; } = "";

    /// <summary>Display database name (for <c>SHOW GRANTS</c> only). Empty for global.</summary>
    public string DatabaseName { get; set; } = "";

    /// <summary>Display table name (for <c>SHOW GRANTS</c> only). Empty unless table-scoped.</summary>
    public string TableName { get; set; } = "";

    /// <summary>The id of the routine (<see cref="ExecutableRoutine.Id"/>). Empty unless <see cref="IsRoutine"/>.</summary>
    public string RoutineId { get; set; } = "";

    /// <summary>Display name of the routine (for <c>SHOW GRANTS</c> only). Empty unless <see cref="IsRoutine"/>.</summary>
    public string RoutineName { get; set; } = "";

    /// <summary>True when <paramref name="kind"/> is an object that <see cref="Privilege.Execute"/> applies to.</summary>
    public static bool IsRoutine(GrantScopeKind kind) =>
        kind is GrantScopeKind.Extension or GrantScopeKind.Function or GrantScopeKind.Procedure;

    /// <summary>
    /// The id-based key fragment used to name this scope's grant key. Global is <c>*</c>, a database
    /// is <c>d:{databaseId}</c>, a table is <c>t:{databaseId}:{tableId}</c>, and a routine is <c>e:</c>,
    /// <c>f:</c> or <c>p:</c> with its database and its routine id. Uniquely identifies the
    /// (user, scope) pair so a repeated GRANT on the same object overwrites rather than duplicates.
    /// </summary>
    public string ScopeKey() => Kind switch
    {
        GrantScopeKind.Global => "*",
        GrantScopeKind.Database => $"d:{DatabaseId}",
        GrantScopeKind.Table => $"t:{DatabaseId}:{TableId}",
        GrantScopeKind.Extension => $"e:{DatabaseId}:{RoutineId}",
        GrantScopeKind.Function => $"f:{DatabaseId}:{RoutineId}",
        GrantScopeKind.Procedure => $"p:{DatabaseId}:{RoutineId}",
        _ => throw new CamusDBException(CamusDBErrorCodes.InvalidInput, $"Unknown grant scope kind {Kind}"),
    };

    /// <summary>
    /// Human-readable <c>db.table</c> / <c>db.*</c> / <c>*.*</c> / <c>FUNCTION db.function</c> form for
    /// <c>SHOW GRANTS</c>. It is the text that <c>GRANT ... ON</c> accepts.
    /// </summary>
    public string DisplayObject() => Kind switch
    {
        GrantScopeKind.Global => "*.*",
        GrantScopeKind.Database => $"{DatabaseName}.*",
        GrantScopeKind.Table => $"{DatabaseName}.{TableName}",
        GrantScopeKind.Extension => $"EXTENSION {DatabaseName}.{RoutineName}",
        GrantScopeKind.Function => $"FUNCTION {DatabaseName}.{RoutineName}",
        GrantScopeKind.Procedure => $"PROCEDURE {DatabaseName}.{RoutineName}",
        _ => "",
    };
}
