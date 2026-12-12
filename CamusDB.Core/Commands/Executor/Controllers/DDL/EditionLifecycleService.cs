/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Apply;
using CamusDB.Core.Catalogs.Editions;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.Catalogs.Replication;
using CamusDB.Core.Catalogs.Transactional;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.SQLParser;
using CamusDB.Core.Transactions;
using Kommander.Time;

namespace CamusDB.Core.CommandsExecutor.Controllers.DDL;

/// <summary>
/// Runs the statements of the schema edition lifecycle: <c>BEGIN EDITION</c>, a <c>DROP</c> inside its block,
/// <c>ALTER DATABASE … COMPLETE EDITION</c>, <c>ALTER DATABASE … ROLLBACK EDITION</c> and
/// <c>ALTER DATABASE … ALTER EDITION … SET (DEADLINE = …)</c>.
///
/// <para><b>The block is a DDL transaction.</b> <c>BEGIN EDITION</c> is the first schema statement of an
/// explicit transaction. It opens the private schema of the transaction and records a
/// <see cref="SchemaOp.BeginEdition"/> delta in its change set. The schema statements after it join the same
/// change set, and the commit of the transaction adds the delta that ends the block
/// (<see cref="TransactionSchemaOverlay.CloseEditionBlockAsync"/>) and publishes all of them as one step. A
/// rollback, a failed statement or a lost session discards the change set, so nothing of the block is
/// published.</para>
///
/// <para><b>A drop in the block is a rename.</b> The relation gets a hidden name
/// (<see cref="EditionNames.RetiredName"/>) that no SQL text can spell. It keeps its storage, its meta key and
/// its checkpoints, so the previous edition can still read it under its previous name. The completion drops
/// it with an ordinary drop; the rollback renames it back.</para>
///
/// <para><b>The lifecycle steps.</b> Each step is one ordinary schema change, proposed from the node that runs
/// the statement and forwarded to the schema leader by the publisher. A state step
/// (<see cref="SchemaOp.SetEditionState"/>) waits for every live node, so no node admits a request to an
/// edition that the step closed. The edition record holds the state of the job: a <c>COMPLETE</c> or a
/// <c>ROLLBACK</c> that runs again continues from the state it finds, and each step is safe to run two
/// times.</para>
/// </summary>
internal sealed class EditionLifecycleService
{
    private readonly ExecutorContext context;

    private readonly CatalogsManager catalogs;

    private readonly SchemaDdlService schemaDdl;

    private readonly SequenceDdlService sequenceDdl;

    private readonly SqlParserCache sqlParserCache;

    internal EditionLifecycleService(
        ExecutorContext context, CatalogsManager catalogs, SchemaDdlService schemaDdl, SequenceDdlService sequenceDdl, SqlParserCache sqlParserCache)
    {
        this.context = context;
        this.catalogs = catalogs;
        this.schemaDdl = schemaDdl;
        this.sequenceDdl = sequenceDdl;
        this.sqlParserCache = sqlParserCache;
    }

    /// <summary>
    /// Test-only: awaited before each lifecycle step, with the name of the step. A fault test stops the job
    /// here with a task that throws. Null in production.
    /// </summary>
    internal Func<string, Task>? TestBeforeStep;

    /// <summary>
    /// Runs <c>BEGIN EDITION 'name' [WITH (DEADLINE = '…')]</c>: opens the private schema of the caller's
    /// transaction and records the delta that creates the edition. The checks here fail early; the apply
    /// checks the one-migration rule and the name rule again, in log order.
    /// </summary>
    internal async Task BeginAsync(DatabaseDescriptor database, ExecuteSQLTicket ticket, NodeAst ast, ChangeSetCommitter committer)
    {
        if (ticket.TxnState is not { IsSessionOwned: true } tx)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                "BEGIN EDITION runs inside an explicit transaction: start a transaction, run BEGIN EDITION and the " +
                "schema statements of the migration, then commit the transaction");

        if (tx.SchemaChanges is not null)
            throw new CamusDBException(
                CamusDBErrorCodes.StatementNotAllowedInTransaction,
                "BEGIN EDITION must be the first schema statement of its transaction; roll back and start again");

        if (!database.Options.TransactionalDdlEnabled)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                "BEGIN EDITION needs transactional DDL; set transactional_ddl_enabled and try again");

        string name = SqlStringLiteral.Decode(ast.leftAst?.yytext ?? "");
        EditionNames.Validate(name, database.Options.MaxIdentifierLength);

        TimeSpan? deadline = EditionStatementOptions.ReadDeadline(ast.rightAst, database.Options);

        RequireCanBegin(database.SharedSchema.Editions ?? SchemaEditions.Baseline, name);

        await RequirePeersKnowEditionsAsync(database).ConfigureAwait(false);

        await DdlStatementDispatcher.JoinTransactionSchemaAsync(context, committer, database, tx).ConfigureAwait(false);

        TransactionSchemaOverlay overlay = (TransactionSchemaOverlay)tx.SchemaChanges!;
        overlay.EditionPublishCheck = () => RequirePeersKnowEditionsAsync(database);
        SchemaEditions editions = overlay.Schema.Editions ?? SchemaEditions.Baseline;
        HLCTimestamp now = Now(database);

        SchemaChangeLogEntry entry = new()
        {
            Ts = tx.TransactionId,
            Database = database.Id,
            FromVersion = overlay.Schema.SchemaVersion,
            ToVersion = overlay.Schema.SchemaVersion + 1,
            Op = SchemaOp.BeginEdition,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaBeginEditionPayload
            {
                Number = editions.NextNumber,
                Name = name,
                ParentNumber = editions.Current.Number,
                CreatedAt = now,
                Deadline = deadline is { } span ? now + span : HLCTimestamp.Zero,
            }),
        };

        await overlay.ApplyStatementDeltaAsync(entry).ConfigureAwait(false);
    }

    private static void RequireCanBegin(SchemaEditions editions, string name)
    {
        if (editions.Find(name) is { } named)
            throw new CamusDBException(
                CamusDBErrorCodes.EditionAlreadyExists,
                $"Edition '{named.Name}' exists or existed in this database; an edition name is not used again");

        if (editions.Migrating is { } migrating)
            throw new CamusDBException(
                CamusDBErrorCodes.EditionMigrationActive,
                $"Edition '{migrating.Name}' is {migrating.State}; complete or roll it back before BEGIN EDITION");
    }

    /// <summary>
    /// The relation kind and the names that a statement inside an edition block may run on, or an error. The
    /// block accepts creates, renames and drops, and any statement on a relation that the block created. A
    /// statement that changes the shape of a relation that both editions see has no edition form yet.
    /// </summary>
    internal static void RequireAllowedInBlock(Schema overlaySchema, NodeAst ast)
    {
        switch (ast.nodeType)
        {
            case NodeType.CreateTable or NodeType.CreateTableIfNotExists or
                NodeType.CreateView or NodeType.CreateSequence or NodeType.CreateSequenceIfNotExists or
                NodeType.AlterTableRenameTo or NodeType.AlterTableRenameColumn or
                NodeType.AlterViewRenameTo or NodeType.AlterMaterializedViewRenameTo or NodeType.AlterSequenceRenameTo or
                NodeType.DropTable or NodeType.DropTableIfExists or
                NodeType.DropView or NodeType.DropViewIfExists or
                NodeType.DropMaterializedView or NodeType.DropMaterializedViewIfExists or
                NodeType.DropSequence or NodeType.DropSequenceIfExists:
                return;

            case NodeType.CreateOrReplaceView:
            {
                // A new view, or a view the block created. Replacing a view that the previous edition reads
                // would change it in both editions.
                string viewName = ast.leftAst?.yytext ?? "";
                if (!overlaySchema.Views.TryGetValue(viewName, out ViewSchema? existing) || IsIntroduced(overlaySchema, existing.Id))
                    return;
                break;
            }

            case NodeType.BeginEdition:
                throw new CamusDBException(
                    CamusDBErrorCodes.StatementNotAllowedInTransaction,
                    "The transaction already runs an edition block; commit or roll it back first");
        }

        // Any other statement is accepted on a relation that the block created, and refused on the others.
        if (ast.leftAst?.yytext is { } target && overlaySchema.Tables.TryGetValue(target, out TableSchema? table) && IsIntroduced(overlaySchema, table.Id))
            return;

        throw new CamusDBException(
            CamusDBErrorCodes.StatementNotAllowedInTransaction,
            $"{ast.nodeType} is not supported in an edition block on a relation that the previous edition uses; " +
            "an edition block accepts CREATE, RENAME and DROP, and any statement on a relation that the block created");
    }

    private static bool IsIntroduced(Schema schema, string? id) => schema.Editions?.IsIntroduced(id) == true;

    /// <summary>
    /// Refuses an INSERT, UPSERT, UPDATE or DELETE in a transaction that runs an edition block. A block changes
    /// the schema only: its rows would commit with the publish of the edition, written through names that no
    /// edition has before the commit. The SQL of a trigger or a procedure in the block comes through the same
    /// check. A read is allowed.
    /// </summary>
    internal static void RequireNoRowWriteInBlock(KvTransaction? tx, NodeAst ast)
    {
        if (tx?.SchemaChanges is not TransactionSchemaOverlay { IsEditionBlock: true })
            return;

        if (ReadOnlyStatementRule.WriteStatementName(ast) is { } write)
            throw RowWriteInBlock(write);
    }

    /// <summary>
    /// The same rule for a row write of the typed API (<see cref="CommandsExecutor.CommandExecutor.Insert"/>,
    /// <c>Update</c>, <c>Delete</c>), which has no statement tree. <paramref name="write"/> names the write.
    /// </summary>
    internal static void RequireNoRowWriteInBlock(KvTransaction? tx, string write)
    {
        if (tx?.SchemaChanges is TransactionSchemaOverlay { IsEditionBlock: true })
            throw RowWriteInBlock(write);
    }

    private static CamusDBException RowWriteInBlock(string write) => new(
        CamusDBErrorCodes.StatementNotAllowedInTransaction,
        $"{write} is not allowed in an edition block; a block changes the schema only. " +
        "Commit the block, then write the rows through the edition that reads them");

    /// <summary>
    /// Runs a <c>DROP TABLE</c>, <c>DROP VIEW</c>, <c>DROP MATERIALIZED VIEW</c> or <c>DROP SEQUENCE</c> inside an
    /// edition block: renames the object to its hidden name. Checks the dependencies an ordinary drop checks,
    /// against the objects that the new edition still sees. Returns false when <c>IF EXISTS</c> found nothing,
    /// and null when the block created the object: the previous edition does not see it, so the caller runs an
    /// ordinary drop.
    /// </summary>
    internal async Task<bool?> RetireInBlockAsync(DatabaseDescriptor database, ExecuteSQLTicket ticket, NodeAst ast)
    {
        bool ifExists = ast.nodeType is NodeType.DropTableIfExists or NodeType.DropViewIfExists
            or NodeType.DropMaterializedViewIfExists or NodeType.DropSequenceIfExists;

        if (string.Equals(ast.yytext, "cascade", StringComparison.OrdinalIgnoreCase))
            throw new CamusDBException(
                CamusDBErrorCodes.StatementNotAllowedInTransaction,
                "DROP … CASCADE is not supported in an edition block; drop each object on its own");

        if (ast.leftAst?.nodeType is NodeType.IdentifierList || ast.leftAst?.yytext is null)
            throw new CamusDBException(
                CamusDBErrorCodes.StatementNotAllowedInTransaction,
                "A DROP of more than one object is not supported in an edition block; drop each object on its own");

        string name = ast.leftAst.yytext;
        Schema schema = database.Schema;

        switch (ast.nodeType)
        {
            case NodeType.DropTable or NodeType.DropTableIfExists or NodeType.DropMaterializedView or NodeType.DropMaterializedViewIfExists:
            {
                bool materialized = ast.nodeType is NodeType.DropMaterializedView or NodeType.DropMaterializedViewIfExists;

                if (!schema.Tables.TryGetValue(name, out TableSchema? table) || table.IsMaterializedView != materialized)
                {
                    if (ifExists)
                        return false;

                    throw new CamusDBException(
                        materialized ? CamusDBErrorCodes.ViewDoesntExist : CamusDBErrorCodes.TableDoesntExist,
                        materialized ? $"Materialized view '{name}' does not exist" : $"Table '{name}' does not exist");
                }

                if (IsIntroduced(schema, table.Id))
                    return null;

                RequireNoLiveDependents(schema, table);

                string hidden = EditionNames.RetiredName(EditionRelationKind.Table, table.Id!);
                Dictionary<string, ViewDefinition>? rewrites = ViewDependencyMaintainer.BuildRenameConversions(
                    schema, table.Id!, sql => SQLParserProcessor.Parse(sql, sqlParserCache));

                await schemaDdl.ExecuteDdlInTransaction(database,
                    tx => catalogs.RenameTable(database, new RenameTableTicket(ticket.DatabaseName, table.Name!, hidden, allowMaterializedView: true), tx, rewrites),
                    tableNames: [table.Name!, hidden]).ConfigureAwait(false);
                return true;
            }

            case NodeType.DropView or NodeType.DropViewIfExists:
            {
                if (!schema.Views.TryGetValue(name, out ViewSchema? view))
                {
                    if (ifExists)
                        return false;

                    throw new CamusDBException(CamusDBErrorCodes.ViewDoesntExist, $"View '{name}' does not exist");
                }

                if (IsIntroduced(schema, view.Id))
                    return null;

                List<string> dependents = LiveNames(ViewDependencyGraph.DirectDependentsOfView(schema, view.Id!));
                if (dependents.Count > 0)
                    throw new CamusDBException(
                        CamusDBErrorCodes.DependentObjectsExist,
                        $"Cannot drop view '{view.Name}' because other objects depend on it: {string.Join(", ", dependents)}. Drop them first.");

                await catalogs.RenameViewAsync(database, view.Name!, EditionNames.RetiredName(EditionRelationKind.View, view.Id!), null).ConfigureAwait(false);
                return true;
            }

            default:
            {
                if (!schema.Sequences.TryGetValue(name, out SequenceSchema? sequence))
                {
                    if (ifExists)
                        return false;

                    throw new CamusDBException(CamusDBErrorCodes.SequenceDoesntExist, $"Sequence '{name}' does not exist");
                }

                if (IsIntroduced(schema, sequence.Id))
                    return null;

                RequireSequenceNotUsed(schema, sequence);

                await catalogs.RenameSequenceAsync(database, sequence.Name!, EditionNames.RetiredName(EditionRelationKind.Sequence, sequence.Id!)).ConfigureAwait(false);
                return true;
            }
        }
    }

    /// <summary>
    /// Refuses the drop of a table that a foreign key of another live table references, or that a live view
    /// reads. A relation that the block dropped before does not count: it is gone from the new edition too.
    /// </summary>
    private static void RequireNoLiveDependents(Schema schema, TableSchema table)
    {
        foreach (ForeignKeyPlan plan in schema.ForeignKeys.ParentPlansOf(table.Id!))
        {
            if (plan.IsSelfReference)
                continue;

            string? child = schema.TryGetRelationNameById(plan.ChildTableId, out string? childName) ? childName : null;
            if (EditionNames.IsRetiredName(child))
                continue;

            throw new CamusDBException(
                CamusDBErrorCodes.DependentObjectsExist,
                $"Cannot drop table '{table.Name}': foreign key '{plan.Constraint.Name}' on table '{child ?? plan.ChildTableId}' references it");
        }

        List<string> readers = LiveNames(ViewDependencyGraph.DirectDependentsOfTable(schema, table.Id!));
        if (readers.Count > 0)
            throw new CamusDBException(
                CamusDBErrorCodes.DependentObjectsExist,
                $"Cannot drop '{table.Name}' because other objects depend on it: {string.Join(", ", readers)}. Drop them first.");
    }

    private static void RequireSequenceNotUsed(Schema schema, SequenceSchema sequence)
    {
        if (sequence.OwnedByTableId is { Length: > 0 })
            throw new CamusDBException(
                CamusDBErrorCodes.SequenceInUse,
                $"Sequence '{sequence.Name}' is owned by an identity column and cannot be dropped on its own. Drop the column or the table instead.");

        List<string> users = [];
        foreach (TableSchema table in schema.Tables.Values)
        {
            if (table.Columns is null || EditionNames.IsRetiredName(table.Name))
                continue;

            foreach (TableColumnSchema column in table.Columns)
            {
                if (string.Equals(column.DefaultSequenceId, sequence.Id, StringComparison.Ordinal))
                    users.Add($"{table.Name}.{column.Name}");
            }
        }

        if (users.Count > 0)
            throw new CamusDBException(
                CamusDBErrorCodes.SequenceInUse,
                $"Cannot drop sequence '{sequence.Name}' because these column defaults draw from it: {string.Join(", ", users)}. Remove the defaults first.");
    }

    private static List<string> LiveNames(List<string> names)
    {
        names.RemoveAll(EditionNames.IsRetiredName);
        names.Sort(StringComparer.OrdinalIgnoreCase);
        return names;
    }

    /// <summary>
    /// Runs <c>ALTER DATABASE d COMPLETE EDITION 'name'</c>:
    /// <list type="number">
    /// <item>The edition goes to <see cref="EditionState.Completing"/> and the previous edition to
    /// <see cref="EditionState.Retired"/>, in one step that every live node applies before the job goes on.</item>
    /// <item>Each relation with a hidden name is dropped, with the rules of an ordinary drop.</item>
    /// <item>The edition goes to <see cref="EditionState.Current"/>, and its migration data goes away.</item>
    /// </list>
    /// A run that finds the edition in <see cref="EditionState.Completing"/> continues at step 2; a run that finds
    /// it complete does nothing. A step that fails records its error in the edition and fails the statement.
    /// </summary>
    internal async Task CompleteAsync(ExecuteSQLTicket ticket, NodeAst ast)
    {
        // A lifecycle step reads and locks the shared schema, never the view of an edition.
        EditionScope.Suppress();

        (DatabaseDescriptor database, string name) = await OpenAsync(ast).ConfigureAwait(false);
        using DatabaseUseHandle _ = database.Use();

        await using StatementDdlLock.Share? share = await EnterLockAsync(database).ConfigureAwait(false);

        EditionRecord record = Require(database, name);

        switch (record.State)
        {
            case EditionState.Active:
                await StepAsync(database, "complete:start", new SchemaEditionStatePayload
                {
                    Number = record.Number,
                    ExpectedState = EditionState.Active,
                    State = EditionState.Completing,
                    ParentState = EditionState.Retired,
                }).ConfigureAwait(false);
                break;

            case EditionState.Completing:
                break;

            case EditionState.Current when record.ParentNumber is not null:
                return;

            default:
                throw new CamusDBException(
                    CamusDBErrorCodes.EditionMigrationActive,
                    $"Edition '{record.Name}' is {record.State}; only an active edition can be completed");
        }

        await RunRecordingErrorAsync(database, record.Number, EditionState.Completing, async () =>
        {
            await AtStepAsync("complete:contract").ConfigureAwait(false);
            await DropRetiredRelationsAsync(database).ConfigureAwait(false);
        }).ConfigureAwait(false);

        await StepAsync(database, "complete:end", new SchemaEditionStatePayload
        {
            Number = record.Number,
            ExpectedState = EditionState.Completing,
            State = EditionState.Current,
            ClearsMigration = true,
        }).ConfigureAwait(false);
    }

    /// <summary>
    /// Runs <c>ALTER DATABASE d ROLLBACK EDITION 'name'</c>, the mirror of <see cref="CompleteAsync"/>:
    /// <list type="number">
    /// <item>The edition goes to <see cref="EditionState.RollingBack"/>; the previous edition stays current.</item>
    /// <item>Each relation and column that the migration renamed or dropped gets a temporary hidden name.</item>
    /// <item>Each relation that the migration created is dropped.</item>
    /// <item>Each relation and column gets its previous name back.</item>
    /// <item>The edition goes to <see cref="EditionState.RolledBack"/>, and its migration data goes away.</item>
    /// </list>
    /// The two rename passes let two objects that the migration swapped take each other's names. Returns a
    /// warning that names what the rollback dropped, or null.
    /// </summary>
    internal async Task<string?> RollbackAsync(ExecuteSQLTicket ticket, NodeAst ast)
    {
        // A lifecycle step reads and locks the shared schema, never the view of an edition.
        EditionScope.Suppress();

        (DatabaseDescriptor database, string name) = await OpenAsync(ast).ConfigureAwait(false);
        using DatabaseUseHandle _ = database.Use();

        await using StatementDdlLock.Share? share = await EnterLockAsync(database).ConfigureAwait(false);

        EditionRecord record = Require(database, name);

        switch (record.State)
        {
            case EditionState.Active:
                await StepAsync(database, "rollback:start", new SchemaEditionStatePayload
                {
                    Number = record.Number,
                    ExpectedState = EditionState.Active,
                    State = EditionState.RollingBack,
                }).ConfigureAwait(false);
                break;

            case EditionState.RollingBack:
                break;

            case EditionState.RolledBack:
                return null;

            default:
                throw new CamusDBException(
                    CamusDBErrorCodes.EditionMigrationActive,
                    $"Edition '{record.Name}' is {record.State}; only an active edition can be rolled back, and not after its completion started");
        }

        List<string> dropped = [];

        await RunRecordingErrorAsync(database, record.Number, EditionState.RollingBack, async () =>
        {
            EditionMigration migration = database.SharedSchema.Editions?.Find(record.Number)?.Migration
                ?? throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInternalOperation,
                    $"Edition '{record.Name}' is rolling back and holds no migration data");

            await AtStepAsync("rollback:move").ConfigureAwait(false);
            await RenameTouchedAsync(database, migration, toMovingNames: true).ConfigureAwait(false);

            await AtStepAsync("rollback:drop").ConfigureAwait(false);
            await DropIntroducedAsync(database, migration, dropped).ConfigureAwait(false);

            await AtStepAsync("rollback:restore").ConfigureAwait(false);
            await RenameTouchedAsync(database, migration, toMovingNames: false).ConfigureAwait(false);
        }).ConfigureAwait(false);

        await StepAsync(database, "rollback:end", new SchemaEditionStatePayload
        {
            Number = record.Number,
            ExpectedState = EditionState.RollingBack,
            State = EditionState.RolledBack,
            ClearsMigration = true,
        }).ConfigureAwait(false);

        if (dropped.Count == 0)
            return null;

        dropped.Sort(StringComparer.OrdinalIgnoreCase);
        return $"The rollback of edition '{record.Name}' dropped what only that edition had: {string.Join(", ", dropped)}";
    }

    /// <summary>
    /// Runs <c>ALTER DATABASE d ALTER EDITION 'name' SET (DEADLINE = '…')</c>. The deadline counts from now.
    /// </summary>
    internal async Task SetDeadlineAsync(ExecuteSQLTicket ticket, NodeAst ast)
    {
        // A lifecycle step reads and locks the shared schema, never the view of an edition.
        EditionScope.Suppress();

        (DatabaseDescriptor database, string name) = await OpenAsync(ast).ConfigureAwait(false);
        using DatabaseUseHandle _ = database.Use();

        TimeSpan deadline = EditionStatementOptions.ReadDeadline(ast.extendedOne, database.Options)
            ?? throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "ALTER EDITION … SET needs DEADLINE");

        await using StatementDdlLock.Share? share = await EnterLockAsync(database).ConfigureAwait(false);

        EditionRecord record = Require(database, name);

        if (record.State is not (EditionState.Starting or EditionState.Active))
            throw new CamusDBException(
                CamusDBErrorCodes.EditionMigrationActive,
                $"Edition '{record.Name}' is {record.State}; only an edition that is starting or active has a deadline");

        await ProposeAsync(database, SchemaOp.SetEditionDeadline, new SchemaEditionDeadlinePayload
        {
            Number = record.Number,
            Deadline = Now(database) + deadline,
        }).ConfigureAwait(false);
    }

    private async Task<(DatabaseDescriptor Database, string Name)> OpenAsync(NodeAst ast)
    {
        string databaseName = ast.leftAst?.yytext ?? "";
        string name = SqlStringLiteral.Decode(ast.rightAst?.yytext ?? "");

        DatabaseDescriptor database = await context.DatabaseOpener.Open(databaseName).ConfigureAwait(false);
        return (database, name);
    }

    private static EditionRecord Require(DatabaseDescriptor database, string name) =>
        (database.SharedSchema.Editions ?? SchemaEditions.Baseline).Find(name)
        ?? throw new CamusDBException(
            CamusDBErrorCodes.EditionNotSelectable,
            $"Edition '{name}' does not exist in database '{database.Name}'");

    /// <summary>
    /// Takes the DDL lock of the database for the whole job when transactional DDL is on, as a schema statement
    /// outside a transaction does, so no DDL transaction commits against a schema that the job changes
    /// between two steps.
    /// </summary>
    private async Task<StatementDdlLock.Share?> EnterLockAsync(DatabaseDescriptor database) =>
        database.Options.TransactionalDdlEnabled
            ? await DdlStatementDispatcher.AcquireStatementDdlLockAsync(context, database).ConfigureAwait(false)
            : null;

    private async Task AtStepAsync(string step)
    {
        if (TestBeforeStep is { } hook)
            await hook(step).ConfigureAwait(false);
    }

    private async Task StepAsync(DatabaseDescriptor database, string step, SchemaEditionStatePayload payload)
    {
        await AtStepAsync(step).ConfigureAwait(false);

        payload.At = Now(database);
        await ProposeAsync(database, SchemaOp.SetEditionState, payload).ConfigureAwait(false);
    }

    /// <summary>
    /// Runs the work of a lifecycle state. A failure is recorded in the edition, which keeps its state, so
    /// <c>SHOW EDITIONS</c> shows it and the statement can run again; then the failure fails the statement.
    /// A success clears a recorded error.
    /// </summary>
    private async Task RunRecordingErrorAsync(DatabaseDescriptor database, long number, EditionState state, Func<Task> work)
    {
        try
        {
            await work().ConfigureAwait(false);
        }
        catch (CamusDBException failure)
        {
            try
            {
                await ProposeAsync(database, SchemaOp.SetEditionState, new SchemaEditionStatePayload
                {
                    Number = number,
                    ExpectedState = state,
                    State = state,
                    At = Now(database),
                    Error = $"{failure.Code}: {failure.Message}",
                }).ConfigureAwait(false);
            }
            catch (CamusDBException)
            {
                // The record of the error is best effort; the statement reports the failure itself.
            }

            throw;
        }
    }

    /// <summary>
    /// Drops every relation with a hidden name (<see cref="DropRelationsAsync"/>). A relation that is gone
    /// already is skipped, so a second run drops the rest.
    /// </summary>
    private Task DropRetiredRelationsAsync(DatabaseDescriptor database) =>
        DropRelationsAsync(database, static (_, name) => EditionNames.IsRetiredName(name), dropped: null);

    /// <summary>
    /// Drops the views and tables that <paramref name="selects"/> picks, then the sequences it picks, and
    /// names each dropped relation in <paramref name="dropped"/>.
    ///
    /// <para>A relation is dropped only when no other picked relation depends on it: a view or a
    /// materialized view that reads it, or a table whose foreign key references it. An ordinary drop refuses
    /// a relation that still has a dependent, so a drop in map order fails when a parent comes before its
    /// child. The schema is read again after each drop. The dependencies have no cycle: a view cannot read
    /// itself through other views, and the engine refuses a foreign key that closes a cycle. Sequences go
    /// last, because a column default of a picked table can draw from one.</para>
    /// </summary>
    private async Task DropRelationsAsync(DatabaseDescriptor database, Func<string, string, bool> selects, List<string>? dropped)
    {
        while (true)
        {
            Schema shared = database.SharedSchema;
            Dictionary<string, (bool IsView, string Name)> pending = PickRelations(shared, selects);

            if (pending.Count == 0)
                break;

            string? next = null;
            foreach ((string id, (bool isView, string _)) in pending)
            {
                if (!HasPickedDependent(shared, id, isView, pending))
                {
                    next = id;
                    break;
                }
            }

            if (next is null)
                throw new CamusDBException(
                    CamusDBErrorCodes.DependentObjectsExist,
                    $"Cannot drop {string.Join(", ", pending.Values.Select(p => DisplayName(p.Name)).Order(StringComparer.OrdinalIgnoreCase))}: each one has a dependent that is also to be dropped");

            (bool nextIsView, string nextName) = pending[next];

            if (nextIsView)
                await catalogs.DropViewAsync(database, nextName, expectedViewId: next).ConfigureAwait(false);
            else
                await DropTableAsync(database, shared.Tables[nextName]).ConfigureAwait(false);

            dropped?.Add(DisplayName(nextName));
        }

        foreach (SequenceSchema sequence in database.SharedSchema.Sequences.Values.ToArray())
        {
            if (sequence.Id is { } id && sequence.Name is { } name && selects(id, name))
            {
                await sequenceDdl.DropByNameAsync(database, name).ConfigureAwait(false);
                dropped?.Add(DisplayName(name));
            }
        }
    }

    /// <summary>The views, tables and materialized views of <paramref name="shared"/> that <paramref name="selects"/> picks, by id.</summary>
    private static Dictionary<string, (bool IsView, string Name)> PickRelations(Schema shared, Func<string, string, bool> selects)
    {
        Dictionary<string, (bool IsView, string Name)> picked = new(StringComparer.Ordinal);

        foreach (ViewSchema view in shared.Views.Values.ToArray())
        {
            if (view.Id is { } id && view.Name is { } name && selects(id, name))
                picked[id] = (true, name);
        }

        foreach (TableSchema table in shared.Tables.Values.ToArray())
        {
            if (table.Id is { } id && table.Name is { } name && selects(id, name))
                picked[id] = (false, name);
        }

        return picked;
    }

    /// <summary>
    /// True when a relation of <paramref name="pending"/> other than <paramref name="id"/> reads it or holds
    /// a foreign key that references it.
    /// </summary>
    private static bool HasPickedDependent(Schema shared, string id, bool isView, Dictionary<string, (bool IsView, string Name)> pending)
    {
        if (!isView)
        {
            foreach (ForeignKeyPlan plan in shared.ForeignKeys.ParentPlansOf(id))
            {
                if (!plan.IsSelfReference && pending.ContainsKey(plan.ChildTableId))
                    return true;
            }
        }

        List<string> readers = isView ? ViewDependencyGraph.DirectDependentsOfView(shared, id) : ViewDependencyGraph.DirectDependentsOfTable(shared, id);

        foreach (string reader in readers)
        {
            string? readerId = shared.Views.TryGetValue(reader, out ViewSchema? view) ? view.Id
                : shared.Tables.TryGetValue(reader, out TableSchema? table) ? table.Id
                : null;

            if (readerId is not null && !string.Equals(readerId, id, StringComparison.Ordinal) && pending.ContainsKey(readerId))
                return true;
        }

        return false;
    }

    private async Task DropTableAsync(DatabaseDescriptor database, TableSchema table)
    {
        TableDescriptor descriptor = await context.TableOpener.Open(database, table.Name!).ConfigureAwait(false);

        await schemaDdl.DropTableWithSequencesAsync(
            database, descriptor,
            new DropTableTicket(database.Name, table.Name!, ifExists: true, allowMaterializedView: true, expectedTableId: table.Id)).ConfigureAwait(false);
    }

    /// <summary>
    /// Drops what the migration created and the new edition still has, and names each one in
    /// <paramref name="dropped"/>, in the order of <see cref="DropRelationsAsync"/>.
    /// </summary>
    private Task DropIntroducedAsync(DatabaseDescriptor database, EditionMigration migration, List<string> dropped)
    {
        HashSet<string> introduced = new(migration.IntroducedIds, StringComparer.Ordinal);
        return DropRelationsAsync(database, (id, _) => introduced.Contains(id), dropped);
    }

    private static string DisplayName(string? name) =>
        EditionNames.IsHidden(name) ? $"{name} (dropped in the edition)" : name ?? "";

    /// <summary>
    /// One pass of the rollback renames. With <paramref name="toMovingNames"/> each relation and column that the
    /// migration renamed or dropped goes to its temporary hidden name; without it, each one goes from that name
    /// to its previous name. An object that already has the target name is skipped, so a second run of the
    /// pass does nothing.
    /// </summary>
    private async Task RenameTouchedAsync(DatabaseDescriptor database, EditionMigration migration, bool toMovingNames)
    {
        foreach (EditionRenamedColumn column in migration.RenamedColumns)
        {
            if (FindTableById(database.SharedSchema, column.TableId) is not { } table
                || table.Columns?.Find(c => string.Equals(c.Id, column.ColumnId, StringComparison.Ordinal)) is not { } current)
                continue;

            string target = toMovingNames ? EditionNames.MovingName(column.ColumnId) : column.PreviousName;

            if (string.Equals(current.Name, target, StringComparison.Ordinal))
                continue;

            if (!toMovingNames && !string.Equals(current.Name, EditionNames.MovingName(column.ColumnId), StringComparison.Ordinal))
                continue;

            AlterColumnTicket rename = new(
                database.Name, table.Name!, new ColumnInfo(current.Name!, current.Type), AlterTableOperation.RenameColumn, target);

            await schemaDdl.ExecuteDdlInTransaction(database,
                tx => catalogs.AlterTable(database, rename, tx),
                tableNames: [table.Name!]).ConfigureAwait(false);
        }

        foreach (EditionRenamedRelation relation in migration.RenamedRelations)
        {
            string target = toMovingNames ? EditionNames.MovingName(relation.Id) : relation.PreviousName;
            string? currentName = CurrentName(database.SharedSchema, relation);

            if (currentName is null || string.Equals(currentName, target, StringComparison.Ordinal))
                continue;

            if (!toMovingNames && !string.Equals(currentName, EditionNames.MovingName(relation.Id), StringComparison.Ordinal))
                continue;

            switch (relation.Kind)
            {
                case EditionRelationKind.View:
                    await catalogs.RenameViewAsync(database, currentName, target, null).ConfigureAwait(false);
                    break;

                case EditionRelationKind.Sequence:
                    await catalogs.RenameSequenceAsync(database, currentName, target).ConfigureAwait(false);
                    break;

                default:
                {
                    Dictionary<string, ViewDefinition>? rewrites = ViewDependencyMaintainer.BuildRenameConversions(
                        database.SharedSchema, relation.Id, sql => SQLParserProcessor.Parse(sql, sqlParserCache));

                    await schemaDdl.ExecuteDdlInTransaction(database,
                        tx => catalogs.RenameTable(database, new RenameTableTicket(database.Name, currentName, target, allowMaterializedView: true), tx, rewrites),
                        tableNames: [currentName, target]).ConfigureAwait(false);
                    break;
                }
            }
        }
    }

    private static string? CurrentName(Schema schema, EditionRenamedRelation relation) => relation.Kind switch
    {
        EditionRelationKind.View => schema.Views.Values.FirstOrDefault(v => string.Equals(v.Id, relation.Id, StringComparison.Ordinal))?.Name,
        EditionRelationKind.Sequence => schema.Sequences.Values.FirstOrDefault(s => string.Equals(s.Id, relation.Id, StringComparison.Ordinal))?.Name,
        _ => FindTableById(schema, relation.Id)?.Name,
    };

    private static TableSchema? FindTableById(Schema schema, string id)
    {
        foreach (TableSchema table in schema.Tables.Values)
        {
            if (string.Equals(table.Id, id, StringComparison.Ordinal))
                return table;
        }

        return null;
    }

    /// <summary>
    /// Proposes one edition delta outside a transaction, as the other catalog records are proposed: built and
    /// checked on a copy under the schema lock, then published. On a follower the publisher forwards it to the
    /// schema leader. A refusal in log order is raised with its code.
    /// </summary>
    private async Task ProposeAsync<T>(DatabaseDescriptor database, SchemaOp op, T payload)
    {
        await database.SchemaDdlSemaphore.WaitAsync().ConfigureAwait(false);
        try
        {
            SchemaChangeLogEntry entry;

            await database.Schema.AcquireLockAsync().ConfigureAwait(false);
            try
            {
                entry = new SchemaChangeLogEntry
                {
                    Ts = Now(database),
                    Database = database.Id,
                    FromVersion = database.Schema.SchemaVersion,
                    ToVersion = database.Schema.SchemaVersion + 1,
                    Op = op,
                    Payload = SchemaChangeLogEntryCodec.EncodePayload(payload),
                };

                SchemaDeltaApplier.ValidateSchemaDelta(database, entry);
            }
            finally
            {
                database.Schema.ReleaseLock();
            }

            await catalogs.ProposeChangeSetEntryAsync(database, entry).ConfigureAwait(false);
        }
        finally
        {
            database.SchemaDdlSemaphore.Release();
        }
    }

    /// <summary>
    /// In cluster mode, asks every other node in the roster which schema operations it knows, and refuses
    /// <c>BEGIN EDITION</c> with <see cref="CamusDBErrorCodes.NodeBuildTooOld"/> when a node does not know the
    /// edition operations or does not answer. Such a node would stop at the first edition delta with "Unknown
    /// schema operation", and the schema log of the database could not go past that entry on it. A node that
    /// does not answer can run any build, so it is refused as well (<see cref="SchemaOpsPeerGate.RequireEveryPeerKnowsAsync"/>).
    /// Runs at <c>BEGIN EDITION</c> and again when the block publishes, at the commit
    /// (<see cref="TransactionSchemaOverlay.EditionPublishCheck"/>), so a node that changed its build during
    /// the block is found too. A node that changes its build after the publish stops at the delta; it does not
    /// apply a wrong schema.
    /// </summary>
    private async Task RequirePeersKnowEditionsAsync(DatabaseDescriptor database)
    {
        if (!context.IsClusterMode || context.SharedNode is not { } node)
            return;

        await SchemaOpsPeerGate.RequireEveryPeerKnowsAsync(
            node,
            SchemaOp.SetEditionDeadline,
            lacking => $"Nodes {lacking} run a build that does not know schema editions; upgrade them, then run BEGIN EDITION again",
            silent => $"Nodes {silent} did not answer the check of their build; a schema edition needs an answer from each node of the cluster. " +
                      "Bring the nodes back or remove them from the cluster, then run BEGIN EDITION again").ConfigureAwait(false);
    }

    private static HLCTimestamp Now(DatabaseDescriptor database) =>
        database.Kahuna.Raft.HybridLogicalClock.SendOrLocalEvent(database.Kahuna.Raft.GetLocalNodeId());
}
