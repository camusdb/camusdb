/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using Kommander.Time;

namespace CamusDB.Core.CommandsExecutor.Models;

/// <summary>
/// One object that <see cref="Privilege.Execute"/> applies to, as its schema record describes it: an installed
/// extension, an inline function or an inline procedure. The three records have different types, and this is
/// what <c>GRANT</c>, <c>SHOW GRANTS</c> and the check at a call need from each of them.
///
/// <para>The unit for code that an extension defines is the extension, not its member: <c>CREATE EXTENSION</c>
/// installs the members together, and an update can add and remove them.</para>
/// </summary>
/// <param name="Kind">One of the routine kinds (<see cref="GrantScope.IsRoutine"/>).</param>
/// <param name="Name">The name, in the case the record has.</param>
/// <param name="CreatedAt">The creation time, or the install time of an extension. Tells two routines of one name apart.</param>
/// <param name="OwnerId">The id of the owner, who may call the routine and grant it. Null for an extension.</param>
/// <param name="PublicExecute">What a <c>GRANT</c> or a <c>REVOKE</c> for <c>PUBLIC</c> set, or null for the default of the kind.</param>
internal readonly record struct ExecutableRoutine(
    GrantScopeKind Kind, string Name, HLCTimestamp CreatedAt, string? OwnerId, bool? PublicExecute)
{
    /// <summary>
    /// The name that stands for every user in <c>GRANT</c>, <c>REVOKE</c> and <c>SHOW GRANTS</c>. It is not an
    /// account, and <c>CREATE USER</c> refuses it.
    /// </summary>
    internal const string Public = "public";

    internal static bool IsPublicName(string userName) => string.Equals(userName, Public, StringComparison.OrdinalIgnoreCase);

    internal static ExecutableRoutine Of(ExtensionDefinition extension) =>
        new(GrantScopeKind.Extension, extension.Name, extension.InstalledAt, null, extension.PublicExecute);

    internal static ExecutableRoutine Of(InlineFunctionDefinition function) =>
        new(GrantScopeKind.Function, function.Name, function.CreatedAt, function.OwnerId, function.PublicExecute);

    internal static ExecutableRoutine Of(InlineProcedureDefinition procedure) =>
        new(GrantScopeKind.Procedure, procedure.Name, procedure.CreatedAt, procedure.OwnerId, procedure.PublicExecute);

    /// <summary>The routine of <paramref name="kind"/> named <paramref name="name"/> in <paramref name="schema"/>, or null.</summary>
    internal static ExecutableRoutine? Find(Schema schema, GrantScopeKind kind, string name) => kind switch
    {
        GrantScopeKind.Extension when schema.Extensions.TryGetValue(name, out ExtensionDefinition? extension) => Of(extension),
        GrantScopeKind.Function when schema.Functions.TryGetValue(name, out InlineFunctionDefinition? function) => Of(function),
        GrantScopeKind.Procedure when schema.Procedures.TryGetValue(name, out InlineProcedureDefinition? procedure) => Of(procedure),
        _ => null,
    };

    /// <summary>
    /// True when the routine that the grant scope <paramref name="scope"/> names still exists in
    /// <paramref name="schema"/>. A routine that was dropped, or dropped and created again, has another identity,
    /// and its grants give nothing: the visibility of the database, <c>SHOW GRANTS</c> and a dump ignore them.
    /// </summary>
    internal static bool IsLive(GrantScope scope, Schema schema) =>
        Find(schema, scope.Kind, scope.RoutineName) is { } routine && string.Equals(routine.Id, scope.RoutineId, StringComparison.Ordinal);

    /// <summary>
    /// The identity that a grant binds to: the name in lower case and the creation time. It has no <c>/</c>,
    /// which a key of the authentication catalog may not contain.
    /// </summary>
    internal string Id => $"{Name.ToLowerInvariant()}@{CreatedAt.L}.{CreatedAt.C}.{CreatedAt.N}";

    /// <summary>
    /// True when every user may call some of this routine: the whole of a function or a procedure, and for an
    /// extension with the default, its functions (see <see cref="ExtensionDefinition.PublicExecute"/>).
    /// </summary>
    internal bool IsPublic => PublicExecute ?? Kind != GrantScopeKind.Procedure;

    /// <summary>
    /// True for an extension that no <c>GRANT</c> or <c>REVOKE</c> for <c>PUBLIC</c> changed: every user may
    /// call its functions, and only a user with a grant may call its procedures.
    /// </summary>
    internal bool IsPublicForFunctionsOnly => Kind == GrantScopeKind.Extension && PublicExecute is null;

    /// <summary>The kind in lower case, for a message.</summary>
    internal string KindText => KindTextOf(Kind);

    internal static string KindTextOf(GrantScopeKind kind) => kind switch
    {
        GrantScopeKind.Extension => "extension",
        GrantScopeKind.Function => "function",
        GrantScopeKind.Procedure => "procedure",
        _ => throw new CamusDBException(CamusDBErrorCodes.InvalidInternalOperation, $"Grant scope kind {kind} is not a routine"),
    };

    /// <summary>The scope of a grant on this routine.</summary>
    internal GrantScope ToScope(DatabaseDescriptor database) => new()
    {
        Kind = Kind,
        DatabaseId = database.Id,
        DatabaseName = database.Name,
        RoutineId = Id,
        RoutineName = Name,
    };
}
