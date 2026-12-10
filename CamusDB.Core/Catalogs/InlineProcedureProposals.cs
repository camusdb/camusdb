/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Apply;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.Catalogs.Replication;
using CamusDB.Core.CommandsExecutor.Models;
using Kommander.Time;

namespace CamusDB.Core.Catalogs;

/// <summary>
/// Proposes the replicated changes to a database's inline procedures: create, replace, drop and owner
/// change. The same shape and the same rules as <see cref="InlineFunctionProposals"/>: each operation
/// checks, builds and validates its delta in one critical section of the schema lock, releases the lock,
/// and hands the delta to <see cref="SchemaChangePublisher"/>. The checks that need the session's
/// principal arrive as callbacks that run under the lock with the current record.
/// </summary>
internal sealed class InlineProcedureProposals
{
    private readonly SchemaChangePublisher publisher;

    public InlineProcedureProposals(SchemaChangePublisher publisher)
    {
        ArgumentNullException.ThrowIfNull(publisher);

        this.publisher = publisher;
    }

    /// <summary>
    /// Proposes a <see cref="SchemaOp.CreateProcedure"/> delta for <paramref name="procedure"/>, or, when
    /// <paramref name="replace"/> is true and the procedure exists, a <see cref="SchemaOp.ReplaceProcedure"/>
    /// delta, and waits for it to apply locally.
    ///
    /// <para>A replace keeps the creation time, the owner and <c>PUBLIC</c>'s <c>EXECUTE</c> of the current
    /// record and takes the next generation. The owner stays because the body runs with the owner's rights: a superuser who replaces
    /// another user's procedure must not raise the rights of its SQL.</para>
    /// </summary>
    /// <returns>True when a procedure was replaced, false when one was created.</returns>
    internal async Task<bool> CreateOrReplaceAsync(
        DatabaseDescriptor database,
        InlineProcedureDefinition procedure,
        bool replace,
        Action<Schema> checkNew,
        Action<InlineProcedureDefinition> checkReplace)
    {
        SchemaChangeLogEntry entry;
        bool replaced;

        await database.Schema.AcquireLockAsync().ConfigureAwait(false);
        try
        {
            if (database.Schema.Procedures.TryGetValue(procedure.Name, out InlineProcedureDefinition? existing))
            {
                if (!replace)
                    throw new CamusDBException(
                        CamusDBErrorCodes.ProcedureAlreadyExists,
                        $"Procedure '{existing.Name}' already exists; use CREATE OR REPLACE PROCEDURE to change it");

                checkReplace(existing);

                procedure.Name = existing.Name;
                procedure.CreatedAt = existing.CreatedAt;
                procedure.Owner = existing.Owner;
                procedure.OwnerId = existing.OwnerId;
                procedure.PublicExecute = existing.PublicExecute;
                procedure.Generation = existing.Generation + 1;

                entry = SchemaChangeEntryFactory.ReplaceProcedureEntry(database, procedure, existing.Generation);
                replaced = true;
            }
            else
            {
                checkNew(database.Schema);

                procedure.Generation = 0;
                entry = SchemaChangeEntryFactory.CreateProcedureEntry(database, procedure);
                replaced = false;
            }

            SchemaDeltaApplier.ValidateSchemaDelta(database, entry);
        }
        finally
        {
            database.Schema.ReleaseLock();
        }

        await publisher.ReplicateAndWaitLocalApplyAsync(database, entry).ConfigureAwait(false);
        return replaced;
    }

    /// <summary>
    /// Proposes a <see cref="SchemaOp.DropProcedure"/> delta and waits for it to apply locally.
    /// <paramref name="check"/> runs under the lock with the current record and throws when the caller
    /// may not drop it.
    /// </summary>
    internal async Task DropAsync(DatabaseDescriptor database, string procedureName, Action<InlineProcedureDefinition> check)
    {
        SchemaChangeLogEntry entry;

        await database.Schema.AcquireLockAsync().ConfigureAwait(false);
        try
        {
            InlineProcedureDefinition existing = Require(database, procedureName);

            check(existing);

            entry = SchemaChangeEntryFactory.DropProcedureEntry(database, existing);
            SchemaDeltaApplier.ValidateSchemaDelta(database, entry);
        }
        finally
        {
            database.Schema.ReleaseLock();
        }

        await publisher.ReplicateAndWaitLocalApplyAsync(database, entry).ConfigureAwait(false);
    }

    /// <summary>
    /// Proposes a <see cref="SchemaOp.SetProcedureOwner"/> delta and waits for it to apply locally.
    /// <paramref name="check"/> runs under the lock with the current record and throws when the caller
    /// may not give the procedure away.
    /// </summary>
    internal async Task SetOwnerAsync(
        DatabaseDescriptor database, string procedureName, string? owner, string? ownerId, HLCTimestamp now, Action<InlineProcedureDefinition> check)
    {
        SchemaChangeLogEntry entry;

        await database.Schema.AcquireLockAsync().ConfigureAwait(false);
        try
        {
            InlineProcedureDefinition existing = Require(database, procedureName);

            check(existing);

            entry = SchemaChangeEntryFactory.SetProcedureOwnerEntry(database, existing, owner, ownerId, now);
            SchemaDeltaApplier.ValidateSchemaDelta(database, entry);
        }
        finally
        {
            database.Schema.ReleaseLock();
        }

        await publisher.ReplicateAndWaitLocalApplyAsync(database, entry).ConfigureAwait(false);
    }

    private static InlineProcedureDefinition Require(DatabaseDescriptor database, string procedureName) =>
        database.Schema.Procedures.TryGetValue(procedureName, out InlineProcedureDefinition? existing)
            ? existing
            : throw new CamusDBException(
                CamusDBErrorCodes.ProcedureNotFound,
                $"Procedure '{procedureName}' does not exist in database '{database.Name}'");
}
