/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;

namespace CamusDB.Core.Catalogs.Apply;

/// <summary>
/// Applies the committed deltas that add, replace, remove and give away an inline procedure
/// (<see cref="SchemaOp.CreateProcedure"/>, <see cref="SchemaOp.ReplaceProcedure"/>,
/// <see cref="SchemaOp.DropProcedure"/>, <see cref="SchemaOp.SetProcedureOwner"/>,
/// <see cref="SchemaOp.SetProcedurePublicExecute"/>).
///
/// <para>The rules are those of <see cref="InlineFunctionDeltaApplier"/>: metadata only and never the
/// compiler, because the apply runs inside the commit pipeline; every check before the first change; a
/// re-delivered delta and a delta proposed against a record that is gone are no-ops; the map is replaced
/// and a published record is never changed. Each arm returns null, because a procedure is not a
/// relation.</para>
///
/// <para><b>Names.</b> A procedure shares one name space with the inline functions of the database and
/// with the members of its installed extensions. The proposer checks this rule before it proposes. The
/// apply checks it again, in log order, because two nodes can propose a procedure and a function of one
/// name at the same time.</para>
/// </summary>
internal static class InlineProcedureDeltaApplier
{
    internal static TableSchema? ApplyCreateProcedure(Schema schema, SchemaProcedurePayload payload)
    {
        InlineProcedureDefinition procedure = RequireRecord(payload, "CreateProcedure");

        if (schema.Procedures.TryGetValue(procedure.Name, out InlineProcedureDefinition? existing))
        {
            if (existing.IsSameRecord(procedure))
                return null;

            throw new CamusDBException(
                CamusDBErrorCodes.ProcedureAlreadyExists,
                $"Procedure '{procedure.Name}' already exists; use CREATE OR REPLACE PROCEDURE to change it");
        }

        RequireNameFree(schema, procedure.Name);
        Publish(schema, procedure.Name, procedure);
        return null;
    }

    internal static TableSchema? ApplyReplaceProcedure(Schema schema, SchemaProcedurePayload payload)
    {
        InlineProcedureDefinition procedure = RequireRecord(payload, "ReplaceProcedure");

        if (!IsCurrent(schema, procedure, payload.FromGeneration))
            return null;

        Publish(schema, procedure.Name, procedure);
        return null;
    }

    internal static TableSchema? ApplyDropProcedure(Schema schema, SchemaDropProcedurePayload payload)
    {
        if (!schema.Procedures.TryGetValue(payload.ProcedureName, out InlineProcedureDefinition? existing) ||
            existing.CreatedAt != payload.CreatedAt)
            return null;

        Publish(schema, existing.Name, null);
        return null;
    }

    internal static TableSchema? ApplySetProcedureOwner(Schema schema, SchemaSetProcedureOwnerPayload payload)
    {
        if (!schema.Procedures.TryGetValue(payload.ProcedureName, out InlineProcedureDefinition? existing) ||
            existing.CreatedAt != payload.CreatedAt || WasOwnerSet(existing, payload))
            return null;

        Publish(schema, existing.Name, existing.WithOwner(payload.Owner, payload.OwnerId, payload.UpdatedAt));
        return null;
    }

    internal static TableSchema? ApplySetPublicExecute(Schema schema, SchemaSetPublicExecutePayload payload)
    {
        if (!schema.Procedures.TryGetValue(payload.Name, out InlineProcedureDefinition? existing) || WasSetPublicExecuteApplied(schema, payload))
            return null;

        Publish(schema, existing.Name, existing.WithPublicExecute(payload.PublicExecute, payload.UpdatedAt));
        return null;
    }

    internal static bool WasCreateApplied(Schema schema, SchemaProcedurePayload payload) =>
        payload.Procedure is { } procedure
        && schema.Procedures.TryGetValue(procedure.Name, out InlineProcedureDefinition? existing)
        && existing.IsSameRecord(procedure);

    /// <summary>
    /// Applied when the record the delta carries is published, and also when the procedure is gone or is
    /// no longer at the generation the replace was proposed against: the apply is a no-op then, and a
    /// proposer must not wait for a change that cannot happen.
    /// </summary>
    internal static bool WasReplaceApplied(Schema schema, SchemaProcedurePayload payload) =>
        payload.Procedure is not { } procedure
        || !schema.Procedures.TryGetValue(procedure.Name, out InlineProcedureDefinition? existing)
        || existing.IsSameRecord(procedure)
        || !IsCurrent(schema, procedure, payload.FromGeneration);

    internal static bool WasDropApplied(Schema schema, SchemaDropProcedurePayload payload) =>
        !schema.Procedures.TryGetValue(payload.ProcedureName, out InlineProcedureDefinition? existing)
        || existing.CreatedAt != payload.CreatedAt;

    internal static bool WasSetOwnerApplied(Schema schema, SchemaSetProcedureOwnerPayload payload) =>
        !schema.Procedures.TryGetValue(payload.ProcedureName, out InlineProcedureDefinition? existing)
        || existing.CreatedAt != payload.CreatedAt
        || WasOwnerSet(existing, payload);

    internal static bool WasSetPublicExecuteApplied(Schema schema, SchemaSetPublicExecutePayload payload) =>
        !schema.Procedures.TryGetValue(payload.Name, out InlineProcedureDefinition? existing)
        || existing.CreatedAt != payload.CreatedAt
        || (existing.UpdatedAt == payload.UpdatedAt && existing.PublicExecute == payload.PublicExecute);

    /// <summary>The procedure a procedure delta targets, for the checkpoint that persists its key.</summary>
    internal static string GetProcedureName(SchemaChangeLogEntry entry) => entry.Op switch
    {
        SchemaOp.CreateProcedure or SchemaOp.ReplaceProcedure =>
            SchemaDeltaApplier.DecodePayload<SchemaProcedurePayload>(entry).Procedure?.Name ?? "",
        SchemaOp.DropProcedure => SchemaDeltaApplier.DecodePayload<SchemaDropProcedurePayload>(entry).ProcedureName,
        SchemaOp.SetProcedureOwner => SchemaDeltaApplier.DecodePayload<SchemaSetProcedureOwnerPayload>(entry).ProcedureName,
        SchemaOp.SetProcedurePublicExecute => SchemaDeltaApplier.DecodePayload<SchemaSetPublicExecutePayload>(entry).Name,
        _ => throw new CamusDBException(
            CamusDBErrorCodes.InvalidInternalOperation,
            $"Schema operation '{entry.Op}' does not target a procedure")
    };

    /// <summary>True for the operations this class applies.</summary>
    internal static bool IsProcedureOp(SchemaOp op) =>
        op is SchemaOp.CreateProcedure or SchemaOp.ReplaceProcedure or SchemaOp.DropProcedure or SchemaOp.SetProcedureOwner
            or SchemaOp.SetProcedurePublicExecute;

    /// <summary>
    /// Refuses a procedure name that an inline function or a member of an installed extension has. Read
    /// from the replicated records, so every node gives the same answer.
    /// </summary>
    internal static void RequireNameFree(Schema schema, string name)
    {
        if (schema.Functions.TryGetValue(name, out InlineFunctionDefinition? function))
            throw new CamusDBException(
                CamusDBErrorCodes.ProcedureAlreadyExists,
                $"Cannot create procedure '{name}': the database has an inline function '{function.Name}', and functions and procedures share their names");

        foreach (ExtensionDefinition extension in schema.Extensions.Values)
        {
            foreach (ExtensionMemberDefinition member in extension.Members)
            {
                if (SharesNameSpace(member.Kind) && string.Equals(member.Name, name, StringComparison.OrdinalIgnoreCase))
                    throw new CamusDBException(
                        CamusDBErrorCodes.ProcedureAlreadyExists,
                        $"Cannot create procedure '{name}': the installed extension '{extension.Name}' uses that name ({ExtensionMemberKinds.Describe(member.Kind)} '{member.Name}')");
            }
        }
    }

    /// <summary>The installed extension that defines a procedure called <paramref name="name"/>, or null.</summary>
    internal static ExtensionDefinition? ExtensionThatDefinesProcedure(Schema schema, string name)
    {
        foreach (ExtensionDefinition extension in schema.Extensions.Values)
        {
            if (extension.HasMember(ExtensionMemberKind.Procedure, name))
                return extension;
        }

        return null;
    }

    /// <summary>True for the extension members whose names an inline procedure cannot have.</summary>
    internal static bool SharesNameSpace(ExtensionMemberKind kind) =>
        kind == ExtensionMemberKind.Procedure || ExtensionMemberKinds.IsCallable(kind);

    /// <summary>
    /// True when the published record is the procedure the replace was proposed against: the same creation
    /// time and the generation the proposer saw.
    /// </summary>
    private static bool IsCurrent(Schema schema, InlineProcedureDefinition procedure, long? fromGeneration) =>
        schema.Procedures.TryGetValue(procedure.Name, out InlineProcedureDefinition? existing)
        && existing.CreatedAt == procedure.CreatedAt
        && existing.Generation == fromGeneration;

    private static bool WasOwnerSet(InlineProcedureDefinition existing, SchemaSetProcedureOwnerPayload payload) =>
        existing.UpdatedAt == payload.UpdatedAt
        && string.Equals(existing.OwnerId, payload.OwnerId, StringComparison.Ordinal)
        && string.Equals(existing.Owner, payload.Owner, StringComparison.Ordinal);

    private static InlineProcedureDefinition RequireRecord(SchemaProcedurePayload payload, string op) =>
        payload.Procedure is { Name.Length: > 0 } procedure
            ? procedure
            : throw new CamusDBException(CamusDBErrorCodes.InvalidInternalOperation, $"A {op} delta carries no procedure record");

    /// <summary>Publishes a copy of the procedure map with <paramref name="name"/> set to <paramref name="record"/>, or removed when it is null.</summary>
    private static void Publish(Schema schema, string name, InlineProcedureDefinition? record)
    {
        Dictionary<string, InlineProcedureDefinition> next = new(schema.Procedures, StringComparer.OrdinalIgnoreCase);

        if (record is null)
            next.Remove(name);
        else
            next[name] = record;

        schema.ProcedureCatalog.Publish(next);
    }
}
