/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Kommander.Time;

namespace CamusDB.Core.Catalogs.Models;

/// <summary>
/// One procedure whose body is C# source text, created by <c>CREATE PROCEDURE ... LANGUAGE csharp AS
/// $$ ... $$</c> and run by <c>CALL</c>. Stored at <c>{dbId}/meta/procedure:{name}</c>, in the
/// <c>{dbId}/meta</c> bucket, so the schema load reads it and a database drop purges it with the rest
/// of the bucket. Changes replicate through the schema log (<see cref="SchemaOp.CreateProcedure"/>,
/// <see cref="SchemaOp.ReplaceProcedure"/>, <see cref="SchemaOp.DropProcedure"/>,
/// <see cref="SchemaOp.SetProcedureOwner"/>, <see cref="SchemaOp.SetProcedurePublicExecute"/>).
///
/// <para><b>A record of its own, apart from the functions.</b> Every reader of the function map (the
/// expression evaluator, the caches, the function stubs of a body) can treat each of its records as a
/// scalar function. A procedure runs SQL, so it must never be reachable from an expression. It is in a
/// different map for that reason.</para>
///
/// <para><b>Source, never code.</b> As for <see cref="InlineFunctionDefinition"/>: the record carries the
/// source text and its SHA-256, and each node compiles the source itself at the first <c>CALL</c>.</para>
///
/// <para><b>The owner decides the rights.</b> The SQL of the body runs with the privileges of
/// <see cref="OwnerId"/>, whoever calls the procedure. The owner and superusers can replace and drop it.
/// They can also call it, and so can each user with the <c>EXECUTE</c> privilege on it. A grant of
/// <c>EXECUTE</c> therefore lends the caller the rights of the owner, for what the body does.</para>
///
/// <para><b>The record names the functions it needs.</b> The proposer finds them once, when it compiles the
/// body: <see cref="CalledFunctions"/> and <see cref="SqlFunctions"/>. <c>DROP FUNCTION</c> and the bind of
/// the body on each node read these lists. Neither parses a body, so the work under the schema lock does not
/// grow with the size of the bodies.</para>
///
/// <para><b>Immutable once published.</b> A change replaces the record and the map that holds it.</para>
/// </summary>
public sealed class InlineProcedureDefinition
{
    /// <summary>The SQL name, in the case the statement wrote. Names compare case-insensitively.</summary>
    public string Name { get; set; } = "";

    /// <summary>
    /// The parameters, in call order. Each is a nullable local of the body: a NULL argument arrives as
    /// <c>null</c>, and no argument stops the body from running.
    /// </summary>
    public List<InlineFunctionParameter> Parameters { get; set; } = [];

    /// <summary>The language of <see cref="Source"/>. Always <see cref="InlineFunctionDefinition.CSharp"/> today.</summary>
    public string Language { get; set; } = InlineFunctionDefinition.CSharp;

    /// <summary>The body: the statements of an async C# method, exactly as the statement gave them.</summary>
    public string Source { get; set; } = "";

    /// <summary>The lowercase hex SHA-256 of the UTF-8 bytes of <see cref="Source"/>.</summary>
    public string SourceSha256 { get; set; } = "";

    /// <summary>The C# language version the proposer compiled the body with, as text (for example <c>CSharp13</c>).</summary>
    public string LanguageVersion { get; set; } = "";

    /// <summary>The revision of the allowed-member list the proposer checked the body against.</summary>
    public int RuleRevision { get; set; }

    /// <summary>
    /// The inline functions that the body calls as C# methods, by their exact names, in name order. The class
    /// around the body has a method for each of them and for no other function. A local variable with the name
    /// of a function that existed at <c>CREATE PROCEDURE</c> counts as a call.
    /// </summary>
    public List<string> CalledFunctions { get; set; } = [];

    /// <summary>
    /// The names that the SQL of the body calls as functions, in lower case, sorted, built-in functions
    /// included. The SQL texts of a body are constants, so the list is complete. A name in it can have no
    /// function: the SQL is bound when it runs, so a body can name a function that is created later.
    /// </summary>
    public List<string> SqlFunctions { get; set; } = [];

    /// <summary>The name of the owning account when the procedure was created or last given away. For display.</summary>
    public string? Owner { get; set; }

    /// <summary>
    /// The immutable id of the owning account, whose rights the body's SQL runs with. Null when the
    /// procedure was created with authentication off; once authentication is on, only a superuser can call
    /// it and each SQL statement of its body is refused.
    /// </summary>
    public string? OwnerId { get; set; }

    /// <summary>When the procedure was created, on the proposing node's clock. Tells two procedures of one name apart.</summary>
    public HLCTimestamp CreatedAt { get; set; }

    /// <summary>When the record last changed (equal to <see cref="CreatedAt"/> before any change).</summary>
    public HLCTimestamp UpdatedAt { get; set; }

    /// <summary>
    /// How many times <c>CREATE OR REPLACE</c> replaced the body: 0 for a new procedure. With
    /// <see cref="CreatedAt"/> it identifies one exact record, which is how a re-delivered delta is
    /// recognized.
    /// </summary>
    public long Generation { get; set; }

    /// <summary>
    /// Whether every user may call the procedure: the <c>EXECUTE</c> privilege of <c>PUBLIC</c>. Null until a
    /// <c>GRANT</c> or a <c>REVOKE</c> names <c>PUBLIC</c>, and then no user gets it from <c>PUBLIC</c>: the
    /// body runs with its owner's rights, so the owner decides who may use them. A replace and a change of the
    /// owner keep it.
    /// </summary>
    public bool? PublicExecute { get; set; }

    /// <summary>True when every user may call the procedure; see <see cref="PublicExecute"/>.</summary>
    internal bool IsPublic => PublicExecute ?? false;

    /// <summary>
    /// A copy with another owner, for <c>ALTER PROCEDURE ... OWNER TO</c>. The body, the generation and
    /// <see cref="PublicExecute"/> stay.
    /// </summary>
    public InlineProcedureDefinition WithOwner(string? owner, string? ownerId, HLCTimestamp updatedAt) =>
        With(owner, ownerId, PublicExecute, updatedAt);

    /// <summary>A copy with another <see cref="PublicExecute"/>. The body, the generation and the owner stay.</summary>
    public InlineProcedureDefinition WithPublicExecute(bool publicExecute, HLCTimestamp updatedAt) =>
        With(Owner, OwnerId, publicExecute, updatedAt);

    private InlineProcedureDefinition With(string? owner, string? ownerId, bool? publicExecute, HLCTimestamp updatedAt) => new()
    {
        Name = Name,
        Parameters = Parameters,
        Language = Language,
        Source = Source,
        SourceSha256 = SourceSha256,
        LanguageVersion = LanguageVersion,
        RuleRevision = RuleRevision,
        CalledFunctions = CalledFunctions,
        SqlFunctions = SqlFunctions,
        Owner = owner,
        OwnerId = ownerId,
        CreatedAt = CreatedAt,
        UpdatedAt = updatedAt,
        Generation = Generation,
        PublicExecute = publicExecute,
    };

    /// <summary>True when the two records are the same version of the same procedure.</summary>
    public bool IsSameRecord(InlineProcedureDefinition other) =>
        CreatedAt == other.CreatedAt
        && Generation == other.Generation
        && UpdatedAt == other.UpdatedAt
        && string.Equals(SourceSha256, other.SourceSha256, StringComparison.Ordinal)
        && string.Equals(OwnerId, other.OwnerId, StringComparison.Ordinal)
        && string.Equals(Owner, other.Owner, StringComparison.Ordinal);
}
