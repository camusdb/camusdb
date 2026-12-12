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
/// Builds and proposes the deltas of <c>GRANT</c> and <c>REVOKE EXECUTE</c> for <c>PUBLIC</c>. The state is a
/// field of the schema record of the routine (see <see cref="ExtensionDefinition.PublicExecute"/>), so it
/// replicates and survives a restart as the record does. The delta is built and checked under the schema lock
/// and sent after the lock is free, as for every other schema change.
/// </summary>
internal sealed class PublicExecuteProposals
{
    private readonly SchemaChangePublisher publisher;

    public PublicExecuteProposals(SchemaChangePublisher publisher)
    {
        ArgumentNullException.ThrowIfNull(publisher);

        this.publisher = publisher;
    }

    /// <summary>
    /// Sets whether every user may execute <paramref name="routine"/>, and waits for the change to apply locally.
    /// <paramref name="check"/> runs under the lock with the current record and throws when the caller may not
    /// grant it, so the check and the change see the same owner.
    /// </summary>
    /// <returns>False when the routine already had that state. Nothing is proposed then.</returns>
    internal async Task<bool> SetAsync(
        DatabaseDescriptor database, ExecutableRoutine routine, bool publicExecute, HLCTimestamp now, Action<ExecutableRoutine> check)
    {
        SchemaChangeLogEntry entry;

        await database.Schema.AcquireLockAsync().ConfigureAwait(false);
        try
        {
            ExecutableRoutine? found = ExecutableRoutine.Find(database.Schema, routine.Kind, routine.Name);

            if (found is not { } current || current.CreatedAt != routine.CreatedAt)
                throw new CamusDBException(
                    CamusDBErrorCodes.TransactionMustRetry,
                    $"The {routine.KindText} '{routine.Name}' changed while the statement ran; run the statement again");

            check(current);

            // An extension with the default is public for its functions only, so a GRANT changes it.
            if (current.IsPublic == publicExecute && !current.IsPublicForFunctionsOnly)
                return false;

            entry = SchemaChangeEntryFactory.SetPublicExecuteEntry(
                database, OpFor(current.Kind), current.Name, current.CreatedAt, publicExecute, now);

            SchemaDeltaApplier.ValidateSchemaDelta(database, entry);
        }
        finally
        {
            database.Schema.ReleaseLock();
        }

        await publisher.ReplicateAndWaitLocalApplyAsync(database, entry).ConfigureAwait(false);
        return true;
    }

    /// <summary>The schema op that changes what <c>PUBLIC</c> may execute on a routine of <paramref name="kind"/>.</summary>
    internal static SchemaOp OpFor(GrantScopeKind kind) => kind switch
    {
        GrantScopeKind.Extension => SchemaOp.SetExtensionPublicExecute,
        GrantScopeKind.Function => SchemaOp.SetFunctionPublicExecute,
        GrantScopeKind.Procedure => SchemaOp.SetProcedurePublicExecute,
        _ => throw new CamusDBException(CamusDBErrorCodes.InvalidInternalOperation, $"Grant scope kind {kind} is not a routine"),
    };
}
