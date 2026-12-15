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
using CamusDB.Core.CommandsExecutor.Controllers.Functions;
using CamusDB.Core.CommandsExecutor.Models.Queries;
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

    private readonly Diagnostics.QueryActivityService activity;

    // Builds the row source of a view body without reading a row, as CREATE VIEW does, to get its output columns.
    private readonly Func<DatabaseDescriptor, NodeAst, ExecuteSQLTicket, Task<SelectRowSource>> viewSource;

    internal EditionLifecycleService(
        ExecutorContext context,
        CatalogsManager catalogs,
        SchemaDdlService schemaDdl,
        SequenceDdlService sequenceDdl,
        SqlParserCache sqlParserCache,
        Diagnostics.QueryActivityService activity,
        Func<DatabaseDescriptor, NodeAst, ExecuteSQLTicket, Task<SelectRowSource>> viewSource)
    {
        this.context = context;
        this.catalogs = catalogs;
        this.schemaDdl = schemaDdl;
        this.sequenceDdl = sequenceDdl;
        this.sqlParserCache = sqlParserCache;
        this.activity = activity;
        this.viewSource = viewSource;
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
                Deadline = deadline is { } span && span != EditionStatementOptions.NoDeadline ? now + span : HLCTimestamp.Zero,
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
                NodeType.DropSequence or NodeType.DropSequenceIfExists or
                NodeType.AlterTableAddColumn or NodeType.AlterTableDropColumn or NodeType.AlterTableAlterColumnType:
                return;

            // SET NOT NULL with USING replaces the column for the new edition. Without USING it would apply to
            // both editions, and the previous edition could not write a NULL any more.
            case NodeType.AlterTableSetNotNull when ast.extendedOne is not null:
                return;

            case NodeType.AlterTableRenameIndex:
                RequireIndexRenamableInBlock(overlaySchema, ast);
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
            "an edition block accepts CREATE, RENAME and DROP, ADD COLUMN, DROP COLUMN, ALTER COLUMN ... TYPE and SET NOT NULL ... USING, " +
            "and any statement on a relation that the block created");
    }

    /// <summary>
    /// Refuses <c>ALTER TABLE t RENAME INDEX a TO b</c> in an edition block for an index that cannot have one name in
    /// each edition. The rename records the previous name in the edition data
    /// (<see cref="EditionMigration.RenamedIndexes"/>), and the view of the previous edition gives the index that name
    /// back (<see cref="EditionView"/>). Two kinds of index cannot take part:
    /// <list type="bullet">
    /// <item>An index with no id. Its entries are stored under its name (<see cref="TableIndexSchema.KvId"/>), and the
    /// edition data finds an index by its id. The rename outside a block refuses it for the same reason.</item>
    /// <item>An index with a hidden name. A type change in the block gave it that name, and the migration owns it.</item>
    /// </list>
    /// An index of a table that the block created needs no edition data, so this check lets it pass. A name that is not
    /// an index of the table gets the error of the rename itself.
    /// </summary>
    private static void RequireIndexRenamableInBlock(Schema overlaySchema, NodeAst ast)
    {
        string tableName = ast.leftAst?.yytext ?? "";
        string indexName = ast.rightAst?.yytext ?? "";

        if (!overlaySchema.Tables.TryGetValue(tableName, out TableSchema? table) || IsIntroduced(overlaySchema, table.Id)
            || table.Indexes?.Find(i => string.Equals(i.Name, indexName, StringComparison.OrdinalIgnoreCase)) is not { } index)
            return;

        if (EditionNames.IsHidden(index.Name))
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"Index '{index.Name}' of table '{tableName}' belongs to the migration of the edition block; it cannot be renamed");

        if (string.IsNullOrEmpty(index.Id))
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"Cannot rename index '{index.Name}' of table '{tableName}' in an edition block: its entries are stored under its " +
                "name, so the two editions cannot read it under two names. After the migration, drop it and create it again " +
                "under the new name");
    }

    /// <summary>
    /// Runs <c>ALTER TABLE … ADD COLUMN</c> or <c>DROP COLUMN</c> in an edition block, on a table of both
    /// editions. Returns null when the ordinary statement must run: for a table that the block created, and for
    /// ADD COLUMN after its check.
    ///
    /// <list type="bullet">
    /// <item><b>ADD COLUMN</b> runs as in any transaction: it stages the column on the shared table, fills it and
    /// makes it readable at the publish. The recorder lists it as an added column
    /// (<see cref="EditionMigration.IntroducedColumns"/>), and the view of the previous edition hides it. A write
    /// through the previous edition gives the column its default, so a NOT NULL column needs one. With
    /// <c>USING (expr)</c> such a write, and the fill, give it the value of the expression instead
    /// (<see cref="ComputedColumns"/>), and a NOT NULL column needs no default.</item>
    /// <item><b>DROP COLUMN</b> keeps the column and renames it to a hidden name
    /// (<see cref="EditionNames.RetiredColumnName"/>). The previous edition still reads it under its name, and a
    /// write through the new edition gives it its default, so a NOT NULL column needs one. With
    /// <c>DOWN USING (expr)</c> such a write gives it the value of the expression instead. The refusals of an
    /// ordinary drop apply now (<see cref="TableColumnDropper.Validate"/>), because the completion drops the
    /// column with an ordinary drop.</item>
    /// </list>
    ///
    /// <para>An expression reads only columns that the edition whose writes compute it can read: a <c>USING</c>
    /// expression is computed by the previous edition, so it cannot read a column that the block added. A column with
    /// <c>USING</c> can also have a DEFAULT, which a write of the new edition uses. A row written before the column
    /// reads NULL for it, not the default, until the fill writes the computed value (see
    /// <see cref="CamusDB.Core.Storage.Kv.RowEncoder"/>): an update of that row by the previous edition then keeps a NULL, which
    /// the fill computes, and not the default. An identity or a sequence default is refused with <c>USING</c>.</para>
    /// </summary>
    internal async Task<bool?> AlterColumnInBlockAsync(DatabaseDescriptor database, AlterTableTicket ticket)
    {
        Schema schema = database.Schema;
        ColumnInfo column = ticket.Column;

        if (!schema.Tables.TryGetValue(ticket.TableName, out TableSchema? table))
            return null;

        if (IsIntroduced(schema, table.Id))
        {
            if (column.UsingSql is not null)
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    $"Table '{table.Name}' was created in this edition block, and the previous edition does not see it; " +
                    $"{UsingClause(ticket)} applies to a column of a table that both editions see");

            return null;
        }

        SchemaEditions editions = schema.Editions ?? SchemaEditions.Baseline;
        IReadOnlySet<string>? introducedColumns = editions.IntroducedColumns(table.Id);

        if (ticket.Operation == AlterTableOperation.AddColumn)
        {
            if (column.UsingSql is { } upSql)
            {
                if (column.Identity is not null || column.DefaultSequenceName is not null)
                    throw new CamusDBException(
                        CamusDBErrorCodes.InvalidInput,
                        $"Column '{column.Name}' cannot take its value from a sequence and from a USING expression. A write of " +
                        "the previous edition gives the column the value of USING; add the column without the sequence");

                TableDescriptor target = await context.TableOpener.Open(database, table.Name!).ConfigureAwait(false);

                column.UsingExpression = IndexExpressionBinder.PrepareColumnUsing(
                    target.Name,
                    new ColumnUsingTarget(null, column.Name, column.Type, column.ArrayElementType, column.NotNull),
                    upSql,
                    ReadableColumns(target.Schema),
                    read => introducedColumns?.Contains(read.Id) == true
                        ? $"column '{read.Name}' was added in this edition block, and the previous edition, whose writes compute the expression, does not see it"
                        : null,
                    ColumnUsingDirection.Up,
                    (editions.Previous ?? editions.Current).Name);

                return null;
            }

            if (column.NotNull && !HasDefault(column.Default, column.DefaultFunction, column.DefaultSequenceId ?? column.DefaultSequenceName) && column.Identity is null)
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    $"Column '{column.Name}' is NOT NULL with no default. A write of the previous edition gives the new column its " +
                    "default, so in an edition block a NOT NULL column needs a DEFAULT or a USING expression; add one, or add the column as nullable");

            return null;
        }

        if (ticket.Operation != AlterTableOperation.DropColumn)
            return null;

        TableDescriptor descriptor = await context.TableOpener.Open(database, table.Name!).ConfigureAwait(false);

        TableColumnSchema? dropped = descriptor.Schema.Columns?.Find(c =>
            SchemaElementStateRules.IsReadable(c) && string.Equals(c.Name, column.Name, StringComparison.OrdinalIgnoreCase));

        if (dropped is null)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                "Column " + column.Name + " does not exist in table " + table.Name);

        if (introducedColumns?.Contains(dropped.Id) == true)
        {
            if (column.UsingSql is not null)
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    $"Column '{dropped.Name}' was added in this edition block, and the previous edition does not see it; " +
                    "DOWN USING applies to a column that the previous edition reads");

            return null;
        }

        TableColumnDropper.Validate(database, descriptor, new AlterColumnTicket(
            database.Name, table.Name!, new ColumnInfo(dropped.Name, dropped.Type), AlterTableOperation.DropColumn));

        ColumnUsingExpression? down = null;

        if (column.UsingSql is { } downSql)
            down = IndexExpressionBinder.PrepareColumnUsing(
                descriptor.Name,
                new ColumnUsingTarget(dropped.Id, dropped.Name, dropped.Type, dropped.ArrayElementType, dropped.NotNull),
                downSql,
                ReadableColumns(descriptor.Schema),
                static _ => null,
                ColumnUsingDirection.Down,
                (editions.Migrating ?? editions.Current).Name);
        else if (dropped.NotNull && !HasDefault(dropped.DefaultValue, dropped.DefaultFunction, dropped.DefaultSequenceId))
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"Column '{dropped.Name}' is NOT NULL with no default. The previous edition still reads the dropped column, and a " +
                "write of the new edition gives it its default, so in an edition block only a column with a DEFAULT, a nullable " +
                "column, or a column dropped with DOWN USING (expression) can be dropped");

        AlterColumnTicket hide = new(
            database.Name, table.Name!, new ColumnInfo(dropped.Name, dropped.Type), AlterTableOperation.RenameColumn,
            EditionNames.RetiredColumnName(dropped.Id));

        // The expression and the hidden name are two deltas of the change set of the block, which publishes them
        // together.
        await schemaDdl.ExecuteDdlInTransaction(database,
            async tx =>
            {
                if (down is not null)
                    await catalogs.ReplicateSetColumnUsingAsync(database, table.Name!, dropped.Id, down).ConfigureAwait(false);

                return await catalogs.AlterTable(database, hide, tx).ConfigureAwait(false);
            },
            tableNames: [table.Name!]).ConfigureAwait(false);

        return true;
    }

    /// <summary>
    /// Runs <c>ALTER TABLE t ALTER COLUMN c TYPE type USING (up) DOWN USING (down)</c> in an edition block, and
    /// <c>ALTER COLUMN c SET NOT NULL USING (up) [DOWN USING (down)]</c> (<see cref="AlterColumnTypeTicket.SetNotNull"/>),
    /// which keeps the type and makes the new column NOT NULL; its down expression is the column itself when it is not
    /// given. The column does not change in place. The block adds a new column, and each edition reads its own column
    /// under the name <c>c</c>:
    /// <list type="number">
    /// <item>The new column is added under a hidden name (<see cref="EditionNames.ReplacementColumnName"/>) with
    /// <c>USING (up)</c>, through the staged add. The fill gives each row its value, and a write of the previous
    /// edition computes it (<see cref="ComputedColumns"/>).</item>
    /// <item>The old column gets <c>DOWN USING (down)</c>, which a write of the new edition computes, and its name
    /// becomes <see cref="EditionNames.RetiredColumnName"/>. The previous edition still reads it as <c>c</c>.</item>
    /// <item>The new column takes the name <c>c</c>.</item>
    /// </list>
    /// The completion drops the old column, and the rollback drops the new one, as for an ADD COLUMN and a DROP
    /// COLUMN of the block.
    ///
    /// <para>The completion drops the old column, so each dependent of the old column must move to the new one
    /// (<see cref="EditionColumnDependents"/>). An ordered index gets a copy over the new column, built before the
    /// renames; the copy takes the name of the index in the new edition, and the index keeps its name in the previous
    /// edition. A CHECK reads the column of each edition by name. A view whose body names the column by id reads the
    /// new column in the new edition. Every other dependent refuses the statement: a primary key, a GIN index, an index
    /// of a constraint, a foreign key, a materialized view, a trigger, the row-level TTL setting and another
    /// <c>USING</c> expression. This release also refuses an identity column, a column with a sequence or a function
    /// default, a storage setting that the new type cannot hold, a column that the block added, and a table that the
    /// block created. A constant default is kept when it converts to the new type. The new column comes last in the
    /// column order of the new edition.</para>
    /// </summary>
    internal async Task<bool> AlterColumnTypeInBlockAsync(DatabaseDescriptor database, AlterColumnTypeTicket ticket, ExecuteSQLTicket sqlTicket)
    {
        Schema schema = database.Schema;

        if (!schema.Tables.TryGetValue(ticket.TableName, out TableSchema? table))
            throw new CamusDBException(CamusDBErrorCodes.TableDoesntExist, $"Table '{ticket.TableName}' does not exist");

        if (IsIntroduced(schema, table.Id))
            throw TypeChangeRefused(ticket, $"table '{table.Name}' was created in this edition block, and the previous edition " +
                (ticket.SetNotNull ? "does not see it; use SET NOT NULL without USING" : "does not see it; drop the column and add it again with the new type"));

        SchemaEditions editions = schema.Editions ?? SchemaEditions.Baseline;
        IReadOnlySet<string>? introducedColumns = editions.IntroducedColumns(table.Id);

        TableDescriptor descriptor = await context.TableOpener.Open(database, table.Name!).ConfigureAwait(false);

        // The new column is added and filled on the shared table, which does not have an earlier change of the table
        // in this block. The staged add refuses that case too; this check names the statement that the user wrote.
        if (TransactionSchemaScope.OverlayFor(database) is { } overlay)
            Catalogs.Transactional.TransactionalDdlRules.RequireStageableSharedTable(overlay, descriptor, ticket.Statement);

        TableColumnSchema old = descriptor.Schema.Columns?.Find(c =>
                SchemaElementStateRules.IsReadable(c) && string.Equals(c.Name, ticket.ColumnName, StringComparison.OrdinalIgnoreCase))
            ?? throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                "Column " + ticket.ColumnName + " does not exist in table " + table.Name);

        // SET NOT NULL keeps the type of the column.
        if (ticket.SetNotNull)
            ticket = ticket with
            {
                Type = old.Type,
                MaxLength = old.MaxLength,
                ArrayElementType = old.ArrayElementType,
                IntegerBits = old.IntegerBits,
                DownSql = ticket.DownSql ?? QuotedColumn(old.Name),
            };

        List<TableIndexSchema> copied = RequireTypeChangeAllowed(database, descriptor, old, ticket, introducedColumns);
        RequireRoomForIndexCopies(database, descriptor, ticket, copied.Count);

        // Before any work: this rule reads only the stored view bodies. The bind of each view needs the new column and
        // runs after the renames (RequireViewsReadNewTypeAsync).
        if (old.Type != ticket.Type || old.ArrayElementType != ticket.ArrayElementType)
            RequirePlainReadsOfNewType(database.Schema, ticket, old);

        ColumnValue? newDefault = ConvertDefault(ticket, old);
        bool notNull = old.NotNull || ticket.SetNotNull;

        string replacementName = EditionNames.ReplacementColumnName(old.Id);

        // The new column takes the name of the NOT NULL constraint of the old one, and SET NOT NULL names its
        // constraint as the ordinary statement does. The two columns are one constraint while the edition is
        // live (ConstraintNameRules), and each edition sees one of them. The completion and the rollback each
        // drop one column of the pair, so the name stays on the column that stays, with no step that moves it.
        string? notNullName = old.NotNullConstraintName;
        if (ticket.SetNotNull)
        {
            notNullName = TableConstraintAlterer.NotNullConstraintName(descriptor, old.Name);
            ConstraintNameRules.RequireUnusedForNotNull(descriptor.Schema, notNullName, old.Id);
        }

        ColumnInfo replacement = new(
            replacementName,
            ticket.Type,
            notNull,
            newDefault,
            ticket.MaxLength,
            ticket.ArrayElementType,
            notNullConstraintName: notNullName,
            comment: old.Comment,
            storage: old.Storage,
            integerBits: ticket.IntegerBits);

        // The checks of an added column, under the name that the new edition gives it.
        context.Validator.Validate(new AlterTableTicket(database.Name, table.Name!, AlterTableOperation.AddColumn, new ColumnInfo(
            old.Name, ticket.Type, notNull, newDefault, ticket.MaxLength, ticket.ArrayElementType,
            comment: old.Comment, storage: old.Storage, integerBits: ticket.IntegerBits)));

        ColumnUsingTarget upTarget = new(null, old.Name, ticket.Type, ticket.ArrayElementType, notNull);
        ColumnUsingTarget downTarget = new(old.Id, old.Name, old.Type, old.ArrayElementType, old.NotNull);
        string downSql = ticket.DownSql!;

        replacement.UsingExpression = IndexExpressionBinder.PrepareColumnUsing(
            descriptor.Name,
            upTarget,
            ticket.UpSql,
            ReadableColumns(descriptor.Schema),
            read => introducedColumns?.Contains(read.Id) == true
                ? $"column '{read.Name}' was added in this edition block, and the previous edition, whose writes compute the expression, does not see it"
                : null,
            ColumnUsingDirection.Up,
            (editions.Previous ?? editions.Current).Name).Replacing(old.Id);

        string newEdition = (editions.Migrating ?? editions.Current).Name;

        // The down expression is checked before the add and its fill: the new column has no id yet, so a
        // placeholder stands for it. The expression is bound again to the real id after the add.
        IndexExpressionColumn placeholder = new(EditionNames.HiddenPlaceholderId, old.Name, ticket.Type, ticket.ArrayElementType, true);

        IndexExpressionBinder.PrepareColumnUsing(
            descriptor.Name, downTarget, downSql,
            NewEditionColumns(descriptor.Schema, old, placeholder),
            static _ => null, ColumnUsingDirection.Down, newEdition);

        // Each index copy is checked against the new type before any work, with the placeholder for the new column.
        foreach (TableIndexSchema index in copied)
            WithCopyRefusal(ticket, old, index, () => EditionColumnDependents.CopyOf(
                descriptor.Schema, index, old, placeholder, NewEditionColumns(descriptor.Schema, old, placeholder)));

        await schemaDdl.AlterColumnWithSequencesAsync(
            database, descriptor, new AlterTableTicket(database.Name, table.Name!, AlterTableOperation.AddColumn, replacement)).ConfigureAwait(false);

        TableDescriptor afterAdd = await context.TableOpener.Open(database, table.Name!).ConfigureAwait(false);

        TableColumnSchema added = afterAdd.Schema.Columns?.Find(c => string.Equals(c.Name, replacementName, StringComparison.Ordinal))
            ?? throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                $"The replacement column of '{table.Name}.{old.Name}' is missing after its add");

        ColumnUsingExpression down = IndexExpressionBinder.PrepareColumnUsing(
            afterAdd.Name, downTarget, downSql,
            NewEditionColumns(afterAdd.Schema, old, IndexExpressionColumn.From(added) with { Name = old.Name }),
            static _ => null, ColumnUsingDirection.Down, newEdition);

        // The copies read the values of the new column, so they are built after its fill. A write of either edition
        // computes the new column and keeps each copy up to date while it is built.
        IndexExpressionColumn replacementColumn = IndexExpressionColumn.From(added) with { Name = old.Name, IsPublic = true };

        foreach (TableIndexSchema index in copied)
            await WithCopyRefusalAsync(ticket, old, index, () => schemaDdl.StageIndexCopyAsync(database, table.Name!, shared =>
            {
                TableIndexSchema current = shared.Schema.Indexes?.Find(i => string.Equals(i.Id, index.Id, StringComparison.Ordinal))
                    ?? throw new CamusDBException(CamusDBErrorCodes.ConcurrentSchemaChange, $"Index '{index.Name}' of table '{table.Name}' is gone");

                return EditionColumnDependents.CopyOf(shared.Schema, current, old, replacementColumn, NewEditionColumns(shared.Schema, old, replacementColumn));
            }, ticket.Statement)).ConfigureAwait(false);

        AlterColumnTicket hide = new(
            database.Name, table.Name!, new ColumnInfo(old.Name, old.Type), AlterTableOperation.RenameColumn,
            EditionNames.RetiredColumnName(old.Id));

        AlterColumnTicket takeName = new(
            database.Name, table.Name!, new ColumnInfo(replacementName, ticket.Type), AlterTableOperation.RenameColumn, old.Name);

        // The down expression and the renames are deltas of the change set of the block, which publishes them together
        // with the new column and the index copies. Each copy takes the name of the index it replaces, which takes a
        // hidden name; the previous edition gives the names back (EditionView).
        await schemaDdl.ExecuteDdlInTransaction(database,
            async tx =>
            {
                await catalogs.ReplicateSetColumnUsingAsync(database, table.Name!, old.Id, down).ConfigureAwait(false);
                await catalogs.AlterTable(database, hide, tx).ConfigureAwait(false);
                TableSchema renamed = await catalogs.AlterTable(database, takeName, tx).ConfigureAwait(false);

                foreach (TableIndexSchema index in copied)
                {
                    await catalogs.RenameIndexInTableAsync(database, new AlterIndexTicket(
                        database.Name, table.Name!, index.Name, [], AlterIndexOperation.RenameIndex,
                        newName: EditionNames.RetiredIndexName(index.Id!)), tx).ConfigureAwait(false);

                    await catalogs.RenameIndexInTableAsync(database, new AlterIndexTicket(
                        database.Name, table.Name!, EditionNames.ReplacementIndexName(index.Id!), [], AlterIndexOperation.RenameIndex,
                        newName: index.Name), tx).ConfigureAwait(false);

                    // The build of a copy carries no comment.
                    if (index.Comment is not null)
                        await catalogs.ReplicateSetCommentAsync(database, table.Name!, CommentTarget.Index, index.Name, index.Comment).ConfigureAwait(false);
                }

                return renamed;
            },
            tableNames: [table.Name!]).ConfigureAwait(false);

        // After the renames, so a body that reads the old column binds to the new column, as a request of the new
        // edition does. A refusal fails the statement, and the rollback of the block removes the column and the copies.
        await RequireViewsReadNewTypeAsync(database, ticket, sqlTicket, old).ConfigureAwait(false);

        return true;
    }

    /// <summary>
    /// The views and materialized views that read column <paramref name="columnId"/>: each one whose body reads it, and
    /// each one that reads such a view, at any depth. Each name once, with whether it is materialized.
    /// </summary>
    private static List<(string Name, bool Materialized)> ViewsReading(Schema schema, string columnId)
    {
        List<(string Name, bool Materialized)> found = [];
        HashSet<string> seen = new(StringComparer.OrdinalIgnoreCase);

        foreach (string direct in ViewDependencyGraph.DependentsOfColumn(schema, columnId))
        {
            Add(direct);

            string? id = schema.Views.TryGetValue(direct, out ViewSchema? view) ? view.Id
                : schema.Tables.TryGetValue(direct, out TableSchema? relation) ? relation.Id
                : null;

            if (id is null)
                continue;

            foreach (string dependent in ViewDependencyGraph.TransitiveDependentsOfView(schema, id))
                Add(dependent);
        }

        return found;

        void Add(string name)
        {
            if (!seen.Add(name))
                return;

            bool materialized = schema.Tables.TryGetValue(name, out TableSchema? table) && table.IsMaterializedView;
            if (materialized || schema.Views.ContainsKey(name))
                found.Add((name, materialized));
        }
    }

    private static ViewDefinition? DefinitionOf(Schema schema, string name, bool materialized) =>
        materialized
            ? schema.Tables.TryGetValue(name, out TableSchema? table) ? table.ViewDefinition : null
            : schema.Views.TryGetValue(name, out ViewSchema? view) ? view.Definition : null;

    /// <summary>
    /// The output columns of the stored body of view <paramref name="viewName"/>, bound in <paramref name="schema"/> as a
    /// query that reads the view binds it. No row is read. A body that does not bind throws the error of the bind.
    /// </summary>
    private async Task<IReadOnlyList<DerivedColumnSchema>> BindViewAsync(
        DatabaseDescriptor database, Schema schema, string viewName, ViewDefinition definition, ExecuteSQLTicket ticket)
    {
        NodeAst body = SQLParserProcessor.Parse(definition.Sql);

        if (StoredBodyBinder.MayContainReferences(definition.Sql))
            body = StoredBodyBinder.ResolveStoredForm(schema, body, viewName);

        await using SelectRowSource source = await viewSource(database, body, ticket).ConfigureAwait(false);
        return [.. source.Columns];
    }

    /// <summary>
    /// Refuses the type change when a view that reads the old column, directly or through other views, cannot read
    /// the new type:
    /// <list type="bullet">
    /// <item>When the column type changes, a view can read the column only as an output column with no change, and a
    /// view that reads that output column can read it only in the same way (<see cref="RequirePlainReadsOfNewType"/>,
    /// which the statement runs before its add).
    /// The binder checks an operator, a comparison and a CASE or COALESCE against the column types when it binds, but a
    /// function call and any expression over a column of another view only when it reads a row, so a bind alone does
    /// not find every expression that fails with the new type.</item>
    /// <item>A materialized view that reads such an output column is refused: its stored rows keep the old type, so its
    /// next refresh would fail. A materialized view that reads only other columns of the view passes.</item>
    /// <item>Each view that reads the column, directly or through other views, must bind with the new type.</item>
    /// </list>
    /// The new declared types of the views are set at the completion (<see cref="MoveViewsToNewColumnsAsync"/>).
    /// </summary>
    private async Task RequireViewsReadNewTypeAsync(DatabaseDescriptor database, AlterColumnTypeTicket ticket, ExecuteSQLTicket sqlTicket, TableColumnSchema old)
    {
        Schema schema = database.Schema;

        foreach ((string name, bool materialized) in ViewsReading(schema, old.Id))
        {
            if (DefinitionOf(schema, name, materialized) is not { } definition)
                continue;

            string kind = materialized ? "materialized view" : "view";
            IReadOnlyList<DerivedColumnSchema> bound;

            try
            {
                bound = await BindViewAsync(database, schema, name, definition, sqlTicket).ConfigureAwait(false);
            }
            catch (CamusDBException e)
            {
                throw DependentRefused(ticket, $"{kind} '{name}' does not read the new type: {e.Message}. Drop or replace the {kind} first");
            }

            if (!materialized)
                continue;

            List<ViewColumnSchema> declared = definition.Columns ?? [];
            for (int i = 0; i < Math.Min(declared.Count, bound.Count); i++)
            {
                if (declared[i].Type != bound[i].Type)
                    throw DependentRefused(ticket,
                        $"materialized view '{name}' stores column '{declared[i].Name}' as {declared[i].Type}, and the new edition gives it "
                        + $"type {bound[i].Type}. Drop the materialized view first");
            }
        }
    }

    /// <summary>
    /// Follows the value of the old column through the views: from each view whose body reads the column, to each view
    /// or materialized view that reads an output column that returns it. A view that reads the value in any place other
    /// than an output column with no change, and a materialized view that reads it at all, refuses the statement. The
    /// match of an output column in a reading view is by name (<see cref="EditionColumnDependents.ViewUses"/>), so it
    /// can refuse a view that reads another column with the same name, and it never passes a view that reads the value.
    /// </summary>
    private static void RequirePlainReadsOfNewType(Schema schema, AlterColumnTypeTicket ticket, TableColumnSchema old)
    {
        string token = StoredColumnRef.Format(old.Id);
        string change = $"its type changes from {old.Type} to {ticket.Type}";

        Queue<(string Name, string What, Func<string, bool> Matches)> pending = new();
        foreach (string direct in ViewDependencyGraph.DependentsOfColumn(schema, old.Id))
            pending.Enqueue((direct, $"column '{ticket.TableName}.{ticket.ColumnName}'", name => string.Equals(name, token, StringComparison.OrdinalIgnoreCase)));

        // The view graph has no cycle (ViewDependencyGraph.RequireAcyclic), so the walk ends.
        while (pending.TryDequeue(out (string Name, string What, Func<string, bool> Matches) item))
        {
            bool materialized = schema.Tables.TryGetValue(item.Name, out TableSchema? relation) && relation.IsMaterializedView;
            if (DefinitionOf(schema, item.Name, materialized) is not { } definition)
                continue;

            (List<int> plain, bool otherUse) = EditionColumnDependents.ViewUses(definition.Sql, item.Matches);
            if (plain.Count == 0 && !otherUse)
                continue;

            if (materialized)
                throw DependentRefused(ticket, $"materialized view '{item.Name}' reads {item.What}, and {change}; its stored rows keep the old type. " +
                    "Drop the materialized view first");

            if (otherUse)
                throw DependentRefused(ticket, $"view '{item.Name}' computes with {item.What}, and {change}; a view can read a value whose type " +
                    "changes only as an output column. Drop or replace the view first");

            HashSet<string> outputs = new(StringComparer.OrdinalIgnoreCase);
            foreach (int position in plain)
            {
                if (definition.Columns is { } columns && position < columns.Count)
                    outputs.Add(columns[position].Name);
            }

            string? id = relation?.Id ?? (schema.Views.TryGetValue(item.Name, out ViewSchema? view) ? view.Id : null);
            if (outputs.Count == 0 || id is null)
                continue;

            string what = string.Join(", ", outputs.Select(output => $"column '{item.Name}.{output}'"));
            foreach (string dependent in ViewDependencyGraph.DirectDependentsOfView(schema, id)
                         .Concat(ViewDependencyGraph.DirectDependentsOfTable(schema, id))
                         .Distinct(StringComparer.OrdinalIgnoreCase))
                pending.Enqueue((dependent, what, outputs.Contains));
        }
    }

    /// <summary>
    /// Refuses the type change with <see cref="CamusDBErrorCodes.SchemaLimitExceeded"/> when its index copies take the
    /// table past <see cref="CamusDBOptions.MaxIndexesPerTable"/>. Until the completion the table holds each old index
    /// and its copy, and each write maintains both, so the copies count as a <c>CREATE INDEX</c> does.
    /// </summary>
    private static void RequireRoomForIndexCopies(DatabaseDescriptor database, TableDescriptor table, AlterColumnTypeTicket ticket, int copies)
    {
        int max = database.Options.MaxIndexesPerTable;
        if (max <= 0 || copies == 0)
            return;

        int count = 0;
        foreach (string key in table.AllIndexes.Keys)
        {
            if (!key.StartsWith('~'))
                count++;
        }

        if (count + copies > max)
            throw new CamusDBException(
                CamusDBErrorCodes.SchemaLimitExceeded,
                $"{ticket.Statement} cannot change column '{ticket.TableName}.{ticket.ColumnName}' in an edition block: it copies {copies} " +
                $"index(es) onto the new column, and table '{table.Name}' would have {count + copies} indexes, above the maximum of {max} " +
                "indexes per table. The old indexes go at the completion of the edition. Drop an index first");
    }

    private static CamusDBException DependentRefused(AlterColumnTypeTicket ticket, string reason) => new(
        CamusDBErrorCodes.DependentObjectsExist,
        $"{ticket.Statement} cannot change column '{ticket.TableName}.{ticket.ColumnName}' in an edition block: {reason}. " +
        "The statement adds a new column, and the completion of the edition drops the old one");

    /// <summary>
    /// Runs <paramref name="check"/>, and gives a refusal a prefix that names the index whose copy it refused. The code
    /// of the refusal is kept.
    /// </summary>
    private static void WithCopyRefusal(AlterColumnTypeTicket ticket, TableColumnSchema old, TableIndexSchema index, Func<IndexBuildInfo> check)
    {
        try
        {
            check();
        }
        catch (CamusDBException e)
        {
            throw CopyRefused(ticket, old, index, e);
        }
    }

    private static async Task WithCopyRefusalAsync(AlterColumnTypeTicket ticket, TableColumnSchema old, TableIndexSchema index, Func<Task> build)
    {
        try
        {
            await build().ConfigureAwait(false);
        }
        catch (CamusDBException e)
        {
            throw CopyRefused(ticket, old, index, e);
        }
    }

    private static CamusDBException CopyRefused(AlterColumnTypeTicket ticket, TableColumnSchema old, TableIndexSchema index, CamusDBException e) => new(
        e.Code,
        $"{ticket.Statement} on column '{old.Name}' builds a copy of index '{index.Name}' over the new column, and the copy failed: {e.Message}",
        e);

    /// <summary>
    /// The refusals of <see cref="AlterColumnTypeInBlockAsync"/> that do not depend on the expressions, and the
    /// indexes that get a copy over the new column. A dependent of the old column that cannot move to the new column
    /// refuses the statement (<see cref="EditionColumnDependents"/>), with a reason that says why a type change moves
    /// it.
    /// </summary>
    private static List<TableIndexSchema> RequireTypeChangeAllowed(
        DatabaseDescriptor database, TableDescriptor table, TableColumnSchema old, AlterColumnTypeTicket ticket, IReadOnlySet<string>? introducedColumns)
    {
        if (introducedColumns?.Contains(old.Id) == true)
            throw TypeChangeRefused(ticket, "the column was added in this edition block, and the previous edition does not see it; " +
                "drop it and add it again with the new type");

        if (ticket.SetNotNull)
        {
            if (old.NotNull)
                throw TypeChangeRefused(ticket, "the column is NOT NULL already");
        }
        else if (old.Type == ticket.Type && old.ArrayElementType == ticket.ArrayElementType
            && old.MaxLength == ticket.MaxLength && old.IntegerBits == ticket.IntegerBits)
            throw TypeChangeRefused(ticket, "the column already has this type");

        if (table.AllIndexes.TryGetValue(CamusDBConstants.PrimaryKeyInternalName, out TableIndexSchema? primaryKey)
            && primaryKey.Columns.Contains(old.Name, StringComparer.OrdinalIgnoreCase))
            throw TypeChangeRefused(ticket, "the column is part of the primary key");

        if (old.DefaultSequenceId is not null || old.IdentityAlways)
            throw TypeChangeRefused(ticket, "the column is an identity column or takes its default from a sequence");

        if (old.DefaultFunction is not null)
            throw TypeChangeRefused(ticket, $"the column has the function default {old.DefaultFunction}, and this release keeps only a constant default");

        if (table.Schema.Settings is { } settings
            && settings.TryGetValue(TableSettings.TtlExpirationExpressionKey, out string? ttlColumn)
            && string.Equals(ttlColumn, old.Name, StringComparison.OrdinalIgnoreCase))
            throw TypeChangeRefused(ticket, "the column is the row-level TTL column of the table");

        if (old.Storage is not null && !TableColumnSchema.SupportsStorageStrategy(ticket.Type))
            throw TypeChangeRefused(ticket, $"the column has the storage setting {old.Storage}, and a column of type {ticket.Type} cannot hold it");

        // The columns that the block added or changed already. A dependent that also reads one of them is refused: its
        // copy would read the new column of one change and the old column of another.
        HashSet<string> changed = new(StringComparer.Ordinal);
        if (introducedColumns is not null)
            changed.UnionWith(introducedColumns);
        foreach (TableColumnSchema column in table.Schema.Columns ?? [])
        {
            if (column.UsingExpression is not null)
                changed.Add(column.Id);
        }

        List<TableIndexSchema> copied = [];

        foreach (ColumnDependent dependent in EditionColumnDependents.List(
            database.Schema, table.Schema, old, new ExpressionType(ticket.Type, ticket.ArrayElementType ?? ColumnType.Null), changed))
        {
            if (dependent.Rule == ColumnDependentRule.Refuse)
                throw new CamusDBException(
                    dependent.Kind is ColumnDependentKind.Check or ColumnDependentKind.ForeignKey or ColumnDependentKind.View
                        or ColumnDependentKind.MaterializedView or ColumnDependentKind.Trigger
                        ? CamusDBErrorCodes.DependentObjectsExist
                        : CamusDBErrorCodes.InvalidInput,
                    $"{ticket.Statement} cannot change column '{ticket.TableName}.{ticket.ColumnName}' in an edition block: {dependent.Reason}. " +
                    "The statement adds a new column, and the completion of the edition drops the old one");

            if (dependent.Rule == ColumnDependentRule.CopyOnNewColumn
                && table.Schema.Indexes?.Find(i => string.Equals(i.Name, dependent.Name, StringComparison.OrdinalIgnoreCase)) is { } index)
                copied.Add(index);
        }

        return copied;
    }

    /// <summary>
    /// The default of the old column, converted to the new type, or null when it has none. A default that does not
    /// convert is refused: the new edition would write a value that the column cannot hold.
    /// </summary>
    private static ColumnValue? ConvertDefault(AlterColumnTypeTicket ticket, TableColumnSchema old)
    {
        if (old.DefaultValue is not { } value || value.Type == ColumnType.Null)
            return null;

        ColumnValue converted;

        try
        {
            converted = CastScalarFunctions.CoerceToColumnType(value, ticket.Type, ticket.ArrayElementType);
        }
        catch (CamusDBException e)
        {
            throw TypeChangeRefused(ticket, $"the default of the column does not convert to type {ticket.Type}: {e.Message}");
        }

        if (converted.Type != ticket.Type)
            throw TypeChangeRefused(ticket, $"the default of the column, of type {value.Type}, does not convert to type {ticket.Type}");

        return converted;
    }

    /// <summary>
    /// The columns that the new edition reads after the type change: the readable columns of <paramref name="table"/>
    /// with <paramref name="replacement"/> in place of <paramref name="old"/>.
    /// </summary>
    private static List<IndexExpressionColumn> NewEditionColumns(TableSchema table, TableColumnSchema old, IndexExpressionColumn replacement)
    {
        List<IndexExpressionColumn> columns = ReadableColumns(table);
        columns.RemoveAll(c => string.Equals(c.Id, old.Id, StringComparison.Ordinal));
        columns.Add(replacement);
        return columns;
    }

    /// <summary>
    /// <paramref name="name"/> in backquotes, for the SQL text of an expression. A column name can be a word that the
    /// parser reads as a keyword (<c>`select`</c>), and the implicit <c>DOWN USING</c> of <c>SET NOT NULL</c> is the
    /// name of the column alone.
    /// </summary>
    private static string QuotedColumn(string name) => "`" + name + "`";

    private static CamusDBException TypeChangeRefused(AlterColumnTypeTicket ticket, string reason) => new(
        CamusDBErrorCodes.InvalidInput,
        $"{ticket.Statement} cannot change column '{ticket.TableName}.{ticket.ColumnName}' in an edition block: {reason}");

    /// <summary>The columns of <paramref name="table"/> that its edition reads, as the expression binder sees them.</summary>
    private static List<IndexExpressionColumn> ReadableColumns(TableSchema table)
    {
        List<IndexExpressionColumn> columns = new(table.Columns?.Count ?? 0);

        foreach (TableColumnSchema column in table.Columns ?? [])
        {
            if (SchemaElementStateRules.IsReadable(column))
                columns.Add(IndexExpressionColumn.From(column));
        }

        return columns;
    }

    private static string UsingClause(AlterTableTicket ticket) =>
        ticket.Operation == AlterTableOperation.DropColumn ? "DOWN USING" : "USING";

    private static bool HasDefault(ColumnValue? value, string? function, string? sequence) =>
        (value is not null && value.Type != ColumnType.Null) || function is not null || sequence is not null;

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
    ///
    /// <para>A statement without <c>FORCE</c> is refused while the previous edition had recent use
    /// (<see cref="RequireNoRecentPreviousUseAsync"/>). The check runs before step 1, and again after every live node
    /// applied step 1, which closes the previous edition to new requests: a request that the previous edition took
    /// between the first check and step 1 then counts too. When the second check refuses, the edition goes back to
    /// <see cref="EditionState.Active"/> and the previous edition takes requests again
    /// (<see cref="RequireNoUseBeforeCloseAsync"/>). A run that continues at step 2 does not check it again.</para>
    /// </summary>
    internal async Task CompleteAsync(ExecuteSQLTicket ticket, NodeAst ast)
    {
        // A lifecycle step reads and locks the shared schema, never the view of an edition.
        EditionScope.Suppress();

        (DatabaseDescriptor database, string name) = await OpenAsync(ast).ConfigureAwait(false);
        using DatabaseUseHandle _ = database.Use();

        await using StatementDdlLock.Share? share = await EnterLockAsync(database).ConfigureAwait(false);

        EditionRecord record = Require(database, name);

        while (true)
        {
            switch (record.State)
            {
                case EditionState.Active:
                    bool force = string.Equals(ast.yytext, "force", StringComparison.Ordinal);
                    if (!force)
                        await RequireNoRecentPreviousUseAsync(database, record, ticket.CancellationToken).ConfigureAwait(false);

                    if (!await TryStartAsync(database, name, "complete:start", new SchemaEditionStatePayload
                    {
                        Number = record.Number,
                        ExpectedState = EditionState.Active,
                        State = EditionState.Completing,
                        ParentState = EditionState.Retired,
                    }).ConfigureAwait(false))
                    {
                        record = Require(database, name);
                        continue;
                    }

                    if (!force)
                        await RequireNoUseBeforeCloseAsync(database, record).ConfigureAwait(false);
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

            break;
        }

        await RunRecordingErrorAsync(database, record.Number, EditionState.Completing, async () =>
        {
            await AtStepAsync("complete:contract").ConfigureAwait(false);

            // Before the expressions go: the seals are found by the UP expressions.
            await PendingUsingOutcome.DeleteSealsAsync(database).ConfigureAwait(false);
            await DropRetiredRelationsAsync(database).ConfigureAwait(false);

            // Before the expressions go: the pairs of a type change are found by the UP expressions.
            await AtStepAsync("complete:views").ConfigureAwait(false);
            await MoveViewsToNewColumnsAsync(database, ticket.Principal).ConfigureAwait(false);

            // The previous edition takes no more requests, so no write computes a column that the new edition
            // reads. A hidden column keeps its expression until its drop: the new edition still writes it.
            await AtStepAsync("complete:expressions").ConfigureAwait(false);
            await ClearColumnExpressionsAsync(database, static (_, column) => !EditionNames.IsRetiredColumnName(column.Name)).ConfigureAwait(false);

            // Before the column drops: a drop refuses a column that an index reads.
            await AtStepAsync("complete:indexes").ConfigureAwait(false);
            if (database.SharedSchema.Editions?.Find(record.Number)?.Migration is { } migration)
                await DropRetiredIndexesAsync(database, migration).ConfigureAwait(false);

            await AtStepAsync("complete:columns").ConfigureAwait(false);
            await DropColumnsAsync(database, static (_, column) => EditionNames.IsRetiredColumnName(column.Name), dropped: null).ConfigureAwait(false);
        }).ConfigureAwait(false);

        await StepAsync(database, "complete:end", new SchemaEditionStatePayload
        {
            Number = record.Number,
            ExpectedState = EditionState.Completing,
            State = EditionState.Current,
            ClearsMigration = true,
        }).ConfigureAwait(false);

        await ForgetOldEditionsAsync(database).ConfigureAwait(false);
    }

    /// <summary>
    /// The second use check of a completion, after the step to <see cref="EditionState.Completing"/>. The publish of
    /// that step waits until every live node applied it, so no node admits a new request for the previous edition, and
    /// each request that a node took before is counted. A refusal moves the edition back to
    /// <see cref="EditionState.Active"/> and the previous edition back to <see cref="EditionState.Current"/>, so the
    /// previous edition takes requests again; between the two steps its requests get an error. When the step back
    /// fails, the edition stays <see cref="EditionState.Completing"/>, and the next run of the completion finishes it.
    /// The check does not take the cancel of the statement: a cancel here would leave the edition half closed.
    /// </summary>
    private async Task RequireNoUseBeforeCloseAsync(DatabaseDescriptor database, EditionRecord record)
    {
        try
        {
            await AtStepAsync("complete:recheck").ConfigureAwait(false);
            await RequireNoRecentPreviousUseAsync(database, record, CancellationToken.None).ConfigureAwait(false);
        }
        catch (CamusDBException refused) when (refused.Code == CamusDBErrorCodes.EditionInUse)
        {
            try
            {
                await StepAsync(database, "complete:reopen", new SchemaEditionStatePayload
                {
                    Number = record.Number,
                    ExpectedState = EditionState.Completing,
                    State = EditionState.Active,
                    ParentState = EditionState.Current,
                }).ConfigureAwait(false);
            }
            catch (CamusDBException failed)
            {
                throw new CamusDBException(
                    CamusDBErrorCodes.EditionInUse,
                    $"{refused.Message}. The completion closed the previous edition and could not open it again ({failed.Message}); " +
                    "run the completion again to finish it", refused);
            }

            throw;
        }
    }

    /// <summary>
    /// Refuses the completion of <paramref name="record"/> with <see cref="CamusDBErrorCodes.EditionInUse"/> while
    /// the previous edition had use inside <see cref="CamusDBOptions.EditionRecentUseMs"/>: a statement that named it,
    /// or a statement that named no edition during this migration, on any node. Those clients use the new edition
    /// after the completion, and an old client then fails on the new schema. A node that does not answer refuses too,
    /// because its use is not known. <c>FORCE</c> skips this check.
    ///
    /// <para>The counts are in memory on each node and a restart sets them to zero, so a node that restarted inside
    /// the window reports less use than it had. A statement that the deadline refused is not counted, so a closed
    /// previous edition stops blocking the completion one window after its last accepted statement.</para>
    /// </summary>
    private async Task RequireNoRecentPreviousUseAsync(DatabaseDescriptor database, EditionRecord record, CancellationToken ct)
    {
        long windowMs = database.Options.EditionRecentUseMs;
        if (windowMs <= 0)
            return;

        SchemaEditions editions = database.SharedSchema.Editions ?? SchemaEditions.Baseline;
        EditionRecord previous = editions.Previous ?? editions.Current;

        ClusterEditionUse use = new(await activity.GatherEditionUseAsync(database.Id, ct).ConfigureAwait(false));
        string force = $"ALTER DATABASE {database.Name} COMPLETE EDITION '{record.Name}' FORCE";

        if (use.UnansweredNodes > 0)
            throw new CamusDBException(
                CamusDBErrorCodes.EditionInUse,
                $"Edition '{record.Name}' of database '{database.Name}' is not completed: {use.UnansweredNodes} node(s) did not "
                + $"report their use of edition '{previous.Name}' ({string.Join("; ", use.Errors)}). Run the statement again, "
                + $"or run {force} to complete it anyway");

        long since = Now(database).L - windowMs;
        (long named, long namedLastMs) = use.Named(previous.Number);
        (long unnamed, long unnamedLastMs) = use.Unnamed(record.Number);

        if (namedLastMs < since && unnamedLastMs < since)
            return;

        throw new CamusDBException(
            CamusDBErrorCodes.EditionInUse,
            $"Edition '{record.Name}' of database '{database.Name}' is not completed: edition '{previous.Name}' was used in the "
            + $"last {windowMs} ms. {named} statement(s) named edition '{previous.Name}'{LastAt(namedLastMs)}, and {unnamed} "
            + $"statement(s) named no edition{LastAt(unnamedLastMs)}. After the completion, these clients use edition "
            + $"'{record.Name}'. Move them to edition '{record.Name}' ({database.Name}@{record.Name}), or run {force} to "
            + "complete it anyway");

        static string LastAt(long unixMs) =>
            unixMs <= 0 ? "" : $" (the last at {DateTimeOffset.FromUnixTimeMilliseconds(unixMs).UtcDateTime:yyyy-MM-ddTHH:mm:ss.fffZ})";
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

        while (true)
        {
            // Checked before the first step, while the edition is still Active and nothing changed, and again on a run
            // that finds the edition RollingBack, before its drops.
            if (record.State is EditionState.Active or EditionState.RollingBack && record.Migration is { } toDrop)
                RequireRollbackCanDrop(database.SharedSchema, record, toDrop);

            switch (record.State)
            {
                case EditionState.Active:
                    if (!await TryStartAsync(database, name, "rollback:start", new SchemaEditionStatePayload
                    {
                        Number = record.Number,
                        ExpectedState = EditionState.Active,
                        State = EditionState.RollingBack,
                    }).ConfigureAwait(false))
                    {
                        record = Require(database, name);
                        continue;
                    }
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

            break;
        }

        List<string> dropped = [];

        await RunRecordingErrorAsync(database, record.Number, EditionState.RollingBack, async () =>
        {
            EditionMigration migration = database.SharedSchema.Editions?.Find(record.Number)?.Migration
                ?? throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInternalOperation,
                    $"Edition '{record.Name}' is rolling back and holds no migration data");

            // Before the first rename of this run, while the objects still have the names of the new edition.
            RollbackLossNames names = RollbackLossNames.Capture(database.SharedSchema, migration);

            await AtStepAsync("rollback:move").ConfigureAwait(false);

            // Before the added columns go: the seals are found by the UP expressions.
            await PendingUsingOutcome.DeleteSealsAsync(database).ConfigureAwait(false);

            // Before the column drops: a drop refuses a column that an index reads.
            await AtStepAsync("rollback:indexes").ConfigureAwait(false);
            await RestoreIndexesAsync(database, migration).ConfigureAwait(false);

            await AtStepAsync("rollback:hide").ConfigureAwait(false);
            await RenameTouchedAsync(database, migration, toMovingNames: true).ConfigureAwait(false);

            await AtStepAsync("rollback:drop").ConfigureAwait(false);
            await DropIntroducedAsync(database, migration, (kind, id, relationName) => dropped.Add($"{kind} {names.Relation(id, relationName)}")).ConfigureAwait(false);

            HashSet<(string, string)> added = [];
            foreach (EditionIntroducedColumn column in migration.IntroducedColumns)
                added.Add((column.TableId, column.ColumnId));

            // The new edition takes no more requests, so no write computes a column that the previous edition
            // reads. An added column keeps its expression until its drop: the previous edition still writes it.
            await AtStepAsync("rollback:expressions").ConfigureAwait(false);
            await ClearColumnExpressionsAsync(database, (table, column) => !added.Contains((table.Id!, column.Id))).ConfigureAwait(false);
            await AtStepAsync("rollback:columns").ConfigureAwait(false);
            await DropColumnsAsync(database, (table, column) => added.Contains((table.Id!, column.Id)), (table, column) => dropped.Add(names.Column(table, column))).ConfigureAwait(false);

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

        await ForgetOldEditionsAsync(database).ConfigureAwait(false);

        if (dropped.Count == 0)
            return null;

        dropped.Sort(StringComparer.OrdinalIgnoreCase);
        return $"The rollback of edition '{record.Name}' dropped what only that edition had: {string.Join(", ", dropped)}";
    }

    /// <summary>
    /// Refuses the rollback of <paramref name="record"/> while an object that the migration did not create depends on
    /// an object that it created: a foreign key that references a created table, a view that reads a created relation
    /// or an added column, or a column default that draws from a created sequence. The rollback drops what the
    /// migration created, and an ordinary drop refuses an object with a dependent, so the rollback would stop half
    /// way. The guard of ordinary DDL (<see cref="EditionDeltaApplier.RequireNotTouchedByActiveMigration"/>) refuses
    /// such a dependent while the edition is active; this check finds one that a catalog holds from before that
    /// guard, while the edition can still be repaired. The error names each dependent.
    /// </summary>
    private static void RequireRollbackCanDrop(Schema shared, EditionRecord record, EditionMigration migration)
    {
        HashSet<string> introduced = new(migration.IntroducedIds, StringComparer.Ordinal);
        SortedSet<string> blockers = new(StringComparer.OrdinalIgnoreCase);

        foreach (string id in introduced)
        {
            foreach (ForeignKeyPlan plan in shared.ForeignKeys.ParentPlansOf(id))
            {
                if (plan.IsSelfReference || introduced.Contains(plan.ChildTableId))
                    continue;

                string child = shared.TryGetRelationNameById(plan.ChildTableId, out string? childName) ? childName! : plan.ChildTableId;
                blockers.Add($"foreign key '{plan.Constraint.Name}' of table '{child}'");
            }

            AddViewReaders(shared, introduced, ViewDependencyGraph.DirectDependentsOfTable(shared, id), blockers);
            AddViewReaders(shared, introduced, ViewDependencyGraph.DirectDependentsOfView(shared, id), blockers);
        }

        foreach (EditionIntroducedColumn column in migration.IntroducedColumns)
            AddViewReaders(shared, introduced, ViewDependencyGraph.DependentsOfColumn(shared, column.ColumnId), blockers);

        foreach (TableSchema table in shared.Tables.Values)
        {
            if (table.Id is null || introduced.Contains(table.Id) || table.Columns is null)
                continue;

            foreach (TableColumnSchema column in table.Columns)
            {
                if (column.DefaultSequenceId is { } sequenceId && introduced.Contains(sequenceId))
                    blockers.Add($"the default of column '{table.Name}.{column.Name}'");
            }
        }

        if (blockers.Count == 0)
            return;

        throw new CamusDBException(
            CamusDBErrorCodes.DependentObjectsExist,
            $"Edition '{record.Name}' cannot roll back: {string.Join(", ", blockers)} depend on objects that the edition " +
            "created, and the rollback drops them. Drop or change these first.");
    }

    /// <summary>Adds each view of <paramref name="readers"/> (names) that the migration did not create to <paramref name="blockers"/>.</summary>
    private static void AddViewReaders(Schema shared, HashSet<string> introduced, List<string> readers, SortedSet<string> blockers)
    {
        foreach (string reader in readers)
        {
            string? readerId = shared.Views.TryGetValue(reader, out ViewSchema? view) ? view.Id
                : shared.Tables.TryGetValue(reader, out TableSchema? table) ? table.Id
                : null;

            if (readerId is null || !introduced.Contains(readerId))
                blockers.Add($"view '{reader}'");
        }
    }

    /// <summary>
    /// Runs <c>ALTER DATABASE d ALTER EDITION 'name' SET (DEADLINE = '…')</c>. The deadline counts from now.
    /// <c>DEADLINE = 'none'</c> removes the deadline. Either form opens the previous edition again when the old
    /// deadline closed it (<see cref="EditionRecord.PreviousRefusedAt"/>).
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
            Deadline = deadline == EditionStatementOptions.NoDeadline ? HLCTimestamp.Zero : Now(database) + deadline,
        }).ConfigureAwait(false);
    }

    /// <summary>
    /// Closes the previous edition of <paramref name="database"/> to requests when the deadline of its active
    /// edition passed at <paramref name="now"/>. Called by <see cref="EditionDeadlineWatcher"/> on each node; it
    /// proposes only on the schema leader of the database, so one clock decides, and it never completes or rolls
    /// back the edition. Returns the refused edition, or null when nothing was due or this node does not lead.
    ///
    /// <para>The conditions are read again under the DDL lock, and the delta applies only while the edition is
    /// active with the same deadline (<see cref="EditionDeltaApplier.ApplyRefusePreviousEdition"/>), so a deadline
    /// that a statement moved meanwhile wins. A refused proposal raises its error; the caller logs it and tries at
    /// its next pass.</para>
    ///
    /// <para>The decision is the decision of the leader that sends it. Leadership is checked again after the waits,
    /// and the proposal goes to the local schema log only: a node that lost leadership during a wait does not
    /// forward its decision to the new leader, whose clock can disagree. The log refuses an entry of a node that is
    /// no longer the leader, and the next pass on the new leader decides with its own clock. A cancel of
    /// <paramref name="ct"/> stops the pass before the send; after the send the proposal runs to its end.</para>
    ///
    /// <para><paramref name="requirePeers"/> checks the builds of the peers once for each pass, for all databases
    /// (<see cref="RequirePeersKnowRefusalAsync"/>).</para>
    /// </summary>
    internal async Task<EditionRecord?> RefusePreviousIfDueAsync(DatabaseDescriptor database, HLCTimestamp now, Func<Task> requirePeers, CancellationToken ct)
    {
        if (!IsDue(database.SharedSchema.Editions, now))
            return null;

        if (!await database.Kahuna.AmISchemaLeaderAsync(database.Id, ct).ConfigureAwait(false))
            return null;

        await requirePeers().WaitAsync(ct).ConfigureAwait(false);

        using DatabaseUseHandle _ = database.Use();
        await using StatementDdlLock.Share? share = await EnterLockAsync(database).ConfigureAwait(false);
        ct.ThrowIfCancellationRequested();

        SchemaEditions? editions = database.SharedSchema.Editions;
        if (!IsDue(editions, now))
            return null;

        if (!await database.Kahuna.AmISchemaLeaderAsync(database.Id, ct).ConfigureAwait(false))
            return null;

        EditionRecord record = editions!.Migrating!;

        await ProposeAsync(database, SchemaOp.RefusePreviousEdition, new SchemaEditionRefusalPayload
        {
            Number = record.Number,
            Deadline = record.Deadline,
            At = now,
        }, ct, leaderOnly: true).ConfigureAwait(false);

        return record;

        static bool IsDue(SchemaEditions? editions, HLCTimestamp now) =>
            editions?.Migrating is { State: EditionState.Active } migrating
            && !migrating.Deadline.IsNull()
            && migrating.PreviousRefusedAt.IsNull()
            && migrating.Deadline <= now;
    }

    /// <summary>
    /// Takes the oldest finished editions past <see cref="CamusDBOptions.EditionHistoryLimit"/> out of
    /// <c>SHOW EDITIONS</c> with one <see cref="SchemaOp.ForgetEditions"/> delta. Runs after the last step of a
    /// completion or a rollback, under the DDL lock of that statement. The statement succeeded already, so a failure
    /// here is logged and the next completion or rollback tries again; a node that does not know the delta also skips
    /// it, because an edition can start on an older build.
    /// </summary>
    private async Task ForgetOldEditionsAsync(DatabaseDescriptor database)
    {
        int limit = database.Options.EditionHistoryLimit;
        if (limit <= 0)
            return;

        SchemaEditions editions = database.SharedSchema.Editions ?? SchemaEditions.Baseline;
        List<long> finished = [];
        foreach (EditionRecord record in editions.Listed)
        {
            if (record.State is EditionState.Retired or EditionState.RolledBack)
                finished.Add(record.Number);
        }

        if (finished.Count <= limit)
            return;

        // Records are sorted by number, so the first ones are the oldest.
        List<long> forget = finished.GetRange(0, finished.Count - limit);

        try
        {
            if (context.IsClusterMode && context.SharedNode is { } node)
                await SchemaOpsPeerGate.RequireEveryPeerKnowsAsync(
                    node,
                    SchemaOp.ForgetEditions,
                    lacking => $"Nodes {lacking} run a build that cannot shorten the edition history",
                    silent => $"Nodes {silent} did not answer the check of their build").ConfigureAwait(false);

            await ProposeAsync(database, SchemaOp.ForgetEditions, new SchemaEditionForgetPayload { Numbers = forget }).ConfigureAwait(false);
        }
        catch (CamusDBException failure)
        {
            Log.LogEditionHistoryNotShortened(context.Logger, database.Name, failure.Code, failure.Message);
        }
    }

    /// <summary>
    /// Logs a warning when the previous edition that the deadline of <paramref name="record"/> closed at
    /// <paramref name="at"/> had use inside <see cref="CamusDBOptions.EditionRecentUseMs"/> on any node. Those
    /// clients now get <see cref="CamusDBErrorCodes.EditionPreviousRefused"/>, so this is the line to alert on. Runs
    /// after the refusal, outside the DDL lock, because it asks every node.
    /// </summary>
    internal async Task WarnIfClosedInUseAsync(DatabaseDescriptor database, EditionRecord record, HLCTimestamp at, CancellationToken ct)
    {
        long windowMs = database.Options.EditionRecentUseMs;
        if (windowMs <= 0)
            return;

        SchemaEditions editions = database.SharedSchema.Editions ?? SchemaEditions.Baseline;
        EditionRecord previous = editions.Find(record.ParentNumber ?? 0) ?? editions.Current;

        ClusterEditionUse use = new(await activity.GatherEditionUseAsync(database.Id, ct).ConfigureAwait(false));
        long since = at.L - windowMs;
        (long named, long namedLastMs) = use.Named(previous.Number);
        (long unnamed, long unnamedLastMs) = use.Unnamed(record.Number);

        if (namedLastMs < since && unnamedLastMs < since)
            return;

        Log.LogEditionClosedInUse(context.Logger, database.Name, record.Name, previous.Name, windowMs, named, unnamed, use.UnansweredNodes);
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

    /// <summary>
    /// Proposes the first step of a completion or a rollback, and returns false when the schema log refused it
    /// because another lifecycle statement moved the edition out of <see cref="EditionState.Active"/> first. The
    /// caller then reads the edition again and answers from its new state: a second run of the same statement
    /// continues the job or finds it finished, and the other statement is refused with
    /// <see cref="CamusDBErrorCodes.EditionMigrationActive"/>.
    ///
    /// <para>Lifecycle statements share the DDL lock with every schema statement outside a transaction
    /// (<see cref="StatementDdlLock"/>), so two of them can run at once, on one node or on two. Each later step reads
    /// the shared schema and the edition record again and changes only what is still left, so a second run of the
    /// same statement beside the first finishes the same job.</para>
    /// </summary>
    private async Task<bool> TryStartAsync(DatabaseDescriptor database, string name, string step, SchemaEditionStatePayload payload)
    {
        try
        {
            await StepAsync(database, step, payload).ConfigureAwait(false);
            return true;
        }
        catch (CamusDBException e) when (e.Code == CamusDBErrorCodes.ConcurrentSchemaChange
            && Require(database, name).State != EditionState.Active)
        {
            return false;
        }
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
    /// reports each dropped relation to <paramref name="dropped"/> with its kind (<c>table</c>, <c>materialized view</c>,
    /// <c>view</c> or <c>sequence</c>), its id and the name it had at the drop.
    ///
    /// <para>A relation is dropped only when no other picked relation depends on it: a view or a
    /// materialized view that reads it, or a table whose foreign key references it. An ordinary drop refuses
    /// a relation that still has a dependent, so a drop in map order fails when a parent comes before its
    /// child. The schema is read again after each drop. The dependencies have no cycle: a view cannot read
    /// itself through other views, and the engine refuses a foreign key that closes a cycle. Sequences go
    /// last, because a column default of a picked table can draw from one.</para>
    /// </summary>
    private async Task DropRelationsAsync(DatabaseDescriptor database, Func<string, string, bool> selects, Action<string, string, string>? dropped)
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

            string kind;

            if (nextIsView)
            {
                await catalogs.DropViewAsync(database, nextName, expectedViewId: next).ConfigureAwait(false);
                kind = "view";
            }
            else
            {
                TableSchema table = shared.Tables[nextName];
                await DropTableAsync(database, table).ConfigureAwait(false);
                kind = table.IsMaterializedView ? "materialized view" : "table";
            }

            dropped?.Invoke(kind, next, nextName);
        }

        foreach (SequenceSchema sequence in database.SharedSchema.Sequences.Values.ToArray())
        {
            if (sequence.Id is { } id && sequence.Name is { } name && selects(id, name))
            {
                await sequenceDdl.DropByNameAsync(database, name).ConfigureAwait(false);
                dropped?.Invoke("sequence", id, name);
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

    /// <summary>
    /// Drops each column that <paramref name="selects"/> picks, with the rules of an ordinary column drop, and
    /// reports each one to <paramref name="dropped"/> with the table it had at the drop. The completion drops the columns that the migration hid;
    /// the rollback drops the columns that the migration added. Each drop changes the schema only
    /// (<see cref="AlterTableTicket.KeepsStoredRows"/>), so K columns cost K schema changes and no row rewrite. A
    /// column that is gone already is skipped, so a second run drops the rest. Runs after the relation drops, so a view that the migration created and that
    /// reads an added column is gone first.
    /// </summary>
    private async Task DropColumnsAsync(DatabaseDescriptor database, Func<TableSchema, TableColumnSchema, bool> selects, Action<TableSchema, TableColumnSchema>? dropped)
    {
        List<(TableSchema Table, TableColumnSchema Column)> picked = [];

        foreach (TableSchema table in database.SharedSchema.Tables.Values.ToArray())
        {
            if (table.Id is null || table.Name is null || table.Columns is null)
                continue;

            foreach (TableColumnSchema column in table.Columns)
            {
                if (selects(table, column))
                    picked.Add((table, column));
            }
        }

        foreach ((TableSchema table, TableColumnSchema column) in picked)
        {
            string tableName = table.Name!;
            TableDescriptor descriptor = await context.TableOpener.Open(database, tableName).ConfigureAwait(false);

            // Changes the schema only: the rows keep the cell, and no reader decodes it by the dropped id.
            await schemaDdl.AlterColumnWithSequencesAsync(database, descriptor, new AlterTableTicket(
                database.Name, tableName, AlterTableOperation.DropColumn, new ColumnInfo(column.Name, column.Type))
            {
                KeepsStoredRows = true,
            }).ConfigureAwait(false);

            dropped?.Invoke(table, column);
        }
    }

    /// <summary>
    /// Clears the <c>USING</c> or <c>DOWN USING</c> expression of each column that <paramref name="selects"/> picks:
    /// the columns that stay after the completion or the rollback. Runs before the column drops, because a drop
    /// refuses a column that an expression reads (<see cref="TableColumnDropper.Validate"/>), and the old column of
    /// <c>ALTER COLUMN … TYPE</c> is read by the expression of the new one. A column without an expression is
    /// skipped, so a second run proposes nothing.
    /// </summary>
    private async Task ClearColumnExpressionsAsync(DatabaseDescriptor database, Func<TableSchema, TableColumnSchema, bool> selects)
    {
        List<(string Table, string ColumnId)> picked = [];

        foreach (TableSchema table in database.SharedSchema.Tables.Values.ToArray())
        {
            if (table.Id is null || table.Name is null || table.Columns is null)
                continue;

            foreach (TableColumnSchema column in table.Columns)
            {
                if (column.UsingExpression is not null && selects(table, column))
                    picked.Add((table.Name, column.Id));
            }
        }

        foreach ((string tableName, string columnId) in picked)
            await ProposeAsync(database, SchemaOp.SetColumnUsing, new SchemaColumnUsingPayload
            {
                TableName = tableName,
                ColumnId = columnId,
                Expression = null,
            }).ConfigureAwait(false);
    }

    /// <summary>
    /// Moves each view that reads a column that <c>ALTER COLUMN … TYPE</c> replaced to the new column, and gives each
    /// view that reads such a view the types that its body now gives:
    /// <list type="bullet">
    /// <item>The body of a view that reads the old column is bound again: the id token of the old column becomes the
    /// id of the new column, and the list of the columns that the view reads follows. The body is resolved to names and
    /// bound back to ids as a tree, so a string literal that looks like a token stays as it is.</item>
    /// <item>Each declared column of an affected view takes the type of its bound body, a computed column too.</item>
    /// </list>
    /// The completion calls it before the expressions go, because the pairs are found by the <c>UP</c> expressions and
    /// a stored body that reads the old column binds to the new column through them, and before the old columns go,
    /// because a drop refuses a column that a view reads. The block statement checked that each view binds
    /// (<see cref="RequireViewsReadNewTypeAsync"/>). A view that a later statement changed so that it does not bind
    /// stops the completion with the error, and the completion runs again after the user drops or replaces the view. A
    /// moved view has no old id and the types of its body, so a second run proposes nothing.
    /// </summary>
    private async Task MoveViewsToNewColumnsAsync(DatabaseDescriptor database, Principal? principal)
    {
        Schema shared = database.SharedSchema;
        KvTransaction? bindTx = null;

        try
        {
            foreach (TableSchema table in shared.Tables.Values.ToArray())
            {
                foreach (TableColumnSchema replacement in table.Columns ?? [])
                {
                    if (replacement.UsingExpression?.ReplacesColumnId is not { } oldId || table.Id is null)
                        continue;

                    HashSet<string> direct = new(ViewDependencyGraph.DependentsOfColumn(shared, oldId), StringComparer.OrdinalIgnoreCase);

                    foreach ((string name, bool materialized) in ViewsReading(shared, oldId))
                    {
                        if (materialized || !shared.Views.TryGetValue(name, out ViewSchema? view) || view.Definition is not { } definition)
                            continue;

                        bindTx ??= await database.Transactions.BeginAsync().ConfigureAwait(false);
                        ExecuteSQLTicket bindTicket = new(bindTx, database.Name, definition.Sql, null, principal);

                        IReadOnlyList<DerivedColumnSchema> bound;
                        try
                        {
                            bound = await BindViewAsync(database, shared, name, definition, bindTicket).ConfigureAwait(false);
                        }
                        catch (CamusDBException e)
                        {
                            throw new CamusDBException(
                                CamusDBErrorCodes.DependentObjectsExist,
                                $"View '{name}' does not read the new column '{replacement.Name}' of table '{table.Name}': {e.Message}. " +
                                "Drop or replace the view, then run the completion again", e);
                        }

                        // A copy keeps every other field of the definition, such as the owner and the check option.
                        ViewDefinition moved = definition.Copy();
                        bool changed = false;

                        if (direct.Contains(name))
                        {
                            NodeAst body = StoredBodyBinder.ResolveStoredForm(shared, SQLParserProcessor.Parse(definition.Sql), name);
                            string sql = ViewBodyRenderer.RenderSelect(StoredBodyBinder.BindStoredForm(shared, body));

                            if (!string.Equals(sql, definition.Sql, StringComparison.Ordinal))
                            {
                                moved.Sql = sql;
                                changed = true;
                            }

                            if (definition.DependsOnColumnIds?.Contains(oldId) == true)
                            {
                                moved.DependsOnColumnIds = definition.DependsOnColumnIds
                                    .Select(id => string.Equals(id, oldId, StringComparison.Ordinal) ? replacement.Id : id)
                                    .Distinct(StringComparer.Ordinal)
                                    .ToList();
                                changed = true;
                            }
                        }

                        if (definition.Columns is { } columns && columns.Count == bound.Count)
                        {
                            List<ViewColumnSchema> typed = new(columns.Count);
                            for (int i = 0; i < columns.Count; i++)
                            {
                                ViewColumnSchema column = columns[i];
                                if (column.Type == bound[i].Type)
                                {
                                    typed.Add(column);
                                    continue;
                                }

                                typed.Add(new ViewColumnSchema { Name = column.Name, Type = bound[i].Type, SourceColumnName = column.SourceColumnName });
                                changed = true;
                            }

                            moved.Columns = typed;
                        }

                        if (!changed)
                            continue;

                        await ProposeAsync(database, SchemaOp.ReplaceView, new SchemaViewPayload
                        {
                            ViewId = view.Id,
                            ViewName = name,
                            Definition = moved,
                            Comment = view.Comment,
                            ExpectedGeneration = view.Generation,
                        }).ConfigureAwait(false);
                    }
                }
            }
        }
        finally
        {
            if (bindTx is not null)
                await database.Transactions.RollbackIfNotCompletedAsync(bindTx).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Drops each index that a type change of the migration replaced with a copy: an index of
    /// <see cref="EditionMigration.RenamedIndexes"/> whose name is still the retired name. The completion calls it after
    /// the previous edition takes no more requests, and before the old columns go. A dropped index is not in the schema,
    /// so a second run drops nothing.
    /// </summary>
    private async Task DropRetiredIndexesAsync(DatabaseDescriptor database, EditionMigration migration)
    {
        foreach (EditionRenamedIndex renamed in migration.RenamedIndexes)
        {
            if (FindTableById(database.SharedSchema, renamed.TableId) is not { Name: { } tableName } table
                || table.Indexes?.Find(i => string.Equals(i.Id, renamed.IndexId, StringComparison.Ordinal)) is not { } index
                || !EditionNames.IsRetiredIndexName(index.Name))
                continue;

            await DropIndexAsync(database, tableName, index.Name).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Gives each index of <see cref="EditionMigration.RenamedIndexes"/> its name in the previous edition, and drops
    /// each copy that a type change built (an index whose previous name is <see cref="EditionNames.ReplacementIndexName"/>).
    /// The copies go first, so their names are free. The other indexes go to a moving name and then to their previous
    /// name, so two indexes that the migration swapped can take each other's names. Each step checks the current name,
    /// so a second run after a failure does only what is left.
    /// </summary>
    private async Task RestoreIndexesAsync(DatabaseDescriptor database, EditionMigration migration)
    {
        foreach (EditionRenamedIndex renamed in migration.RenamedIndexes)
        {
            if (EditionNames.IsReplacementIndexName(renamed.PreviousName)
                && FindIndex(database.SharedSchema, renamed) is ({ } tableName, { } index))
                await DropIndexAsync(database, tableName, index.Name).ConfigureAwait(false);
        }

        foreach (bool toMoving in (bool[])[true, false])
        {
            foreach (EditionRenamedIndex renamed in migration.RenamedIndexes)
            {
                if (EditionNames.IsReplacementIndexName(renamed.PreviousName)
                    || FindIndex(database.SharedSchema, renamed) is not ({ } tableName, { } index))
                    continue;

                string moving = EditionNames.MovingName(renamed.IndexId);
                string target = toMoving ? moving : renamed.PreviousName;

                if (string.Equals(index.Name, target, StringComparison.Ordinal)
                    || (toMoving && string.Equals(index.Name, renamed.PreviousName, StringComparison.Ordinal)))
                    continue;

                AlterIndexTicket rename = new(database.Name, tableName, index.Name, [], AlterIndexOperation.RenameIndex, newName: target);

                await schemaDdl.ExecuteDdlInTransaction(database,
                    tx => catalogs.RenameIndexInTableAsync(database, rename, tx),
                    tableNames: [tableName]).ConfigureAwait(false);
            }
        }
    }

    private static (string? TableName, TableIndexSchema? Index) FindIndex(Schema schema, EditionRenamedIndex renamed)
    {
        if (FindTableById(schema, renamed.TableId) is not { Name: { } tableName } table)
            return (null, null);

        return (tableName, table.Indexes?.Find(i => string.Equals(i.Id, renamed.IndexId, StringComparison.Ordinal)));
    }

    /// <summary>
    /// Drops the index <paramref name="indexName"/> of <paramref name="tableName"/> with the staged drop of
    /// <c>DROP INDEX IF EXISTS</c>: the index leaves the schema of every node, and its entries are purged in the
    /// background.
    ///
    /// <para><b>The schema leader drives the drop.</b> On a follower the drop is sent to the leader, as a
    /// <c>DROP INDEX</c> statement on a follower is (<see cref="SchemaDdlService.AlterIndex"/>). The staged drop
    /// records a coordinator job, and the job sweep of the leader resumes every recorded job on a table that the
    /// leader does not hold. A drop that a follower drove would be such a job: when it lasted longer than one sweep
    /// tick, for example while it waited for the acknowledgement of a node that just died, the sweep would drive it a
    /// second time, and the slower driver would fail on an index that the other removed. On the leader, the drop
    /// holds the table and the sweep leaves it alone. When the leadership moves during the drop, the next leader
    /// takes the job over and the call is answered from its outcome.</para>
    /// </summary>
    private async Task DropIndexAsync(DatabaseDescriptor database, string tableName, string indexName) =>
        await schemaDdl.AlterIndex(
            new AlterIndexTicket(database.Name, tableName, indexName, [], AlterIndexOperation.DropIndex, ifExists: true)).ConfigureAwait(false);

    private async Task DropTableAsync(DatabaseDescriptor database, TableSchema table)
    {
        TableDescriptor descriptor = await context.TableOpener.Open(database, table.Name!).ConfigureAwait(false);

        await schemaDdl.DropTableWithSequencesAsync(
            database, descriptor,
            new DropTableTicket(database.Name, table.Name!, ifExists: true, allowMaterializedView: true, expectedTableId: table.Id)).ConfigureAwait(false);
    }

    /// <summary>
    /// Drops what the migration created and the new edition still has, and reports each one to
    /// <paramref name="dropped"/>, in the order of <see cref="DropRelationsAsync"/>.
    /// </summary>
    private Task DropIntroducedAsync(DatabaseDescriptor database, EditionMigration migration, Action<string, string, string> dropped)
    {
        HashSet<string> introduced = new(migration.IntroducedIds, StringComparer.Ordinal);
        return DropRelationsAsync(database, (id, _) => introduced.Contains(id), dropped);
    }

    private static string DisplayName(string? name) =>
        EditionNames.IsHidden(name) ? $"{name} (dropped in the edition)" : name ?? "";

    /// <summary>
    /// The names that the warning of <c>ROLLBACK EDITION</c> gives the objects that it drops: the names of the new
    /// edition, which the application of that edition used. The new column of a type change is named as the new type
    /// of the column it replaces. The rollback moves each renamed relation and column, and the new column of a type
    /// change, to a hidden name before its drops, so the names are read from the shared schema before the first rename
    /// (<see cref="Capture"/>). A second run of a rollback that stopped after a rename finds hidden names. Such a name
    /// falls back to the name that the rollback gives the object back, from the migration data, so the warning never
    /// shows a hidden name.
    /// </summary>
    private sealed class RollbackLossNames
    {
        private readonly Dictionary<string, string> relations;

        private readonly Dictionary<(string TableId, string ColumnId), string> columns;

        private readonly EditionMigration migration;

        private RollbackLossNames(
            Dictionary<string, string> relations, Dictionary<(string TableId, string ColumnId), string> columns, EditionMigration migration)
        {
            this.relations = relations;
            this.columns = columns;
            this.migration = migration;
        }

        /// <summary>Reads the names of every relation and column of <paramref name="shared"/> that has no hidden name.</summary>
        internal static RollbackLossNames Capture(Schema shared, EditionMigration migration)
        {
            Dictionary<string, string> relations = new(StringComparer.Ordinal);
            Dictionary<(string TableId, string ColumnId), string> columns = [];

            foreach (TableSchema table in shared.Tables.Values)
            {
                if (table.Id is not { } tableId || table.Name is not { } tableName)
                    continue;

                if (!EditionNames.IsHidden(tableName))
                    relations[tableId] = tableName;

                if (table.Columns is null)
                    continue;

                foreach (TableColumnSchema column in table.Columns)
                {
                    if (!EditionNames.IsHidden(column.Name))
                        columns[(tableId, column.Id)] = column.Name;
                }
            }

            foreach (ViewSchema view in shared.Views.Values)
            {
                if (view.Id is { } id && view.Name is { } name && !EditionNames.IsHidden(name))
                    relations[id] = name;
            }

            foreach (SequenceSchema sequence in shared.Sequences.Values)
            {
                if (sequence.Id is { } id && sequence.Name is { } name && !EditionNames.IsHidden(name))
                    relations[id] = name;
            }

            return new RollbackLossNames(relations, columns, migration);
        }

        /// <summary>The name of relation <paramref name="id"/>, which had <paramref name="nameAtDrop"/> when it was dropped.</summary>
        internal string Relation(string id, string nameAtDrop)
        {
            if (relations.TryGetValue(id, out string? name))
                return name;

            if (!EditionNames.IsHidden(nameAtDrop))
                return nameAtDrop;

            foreach (EditionRenamedRelation renamed in migration.RenamedRelations)
            {
                if (string.Equals(renamed.Id, id, StringComparison.Ordinal))
                    return renamed.PreviousName;
            }

            return nameAtDrop;
        }

        /// <summary>The warning text of a dropped column: <c>column t.c</c>, or <c>the new type of column t.c</c>.</summary>
        internal string Column(TableSchema table, TableColumnSchema column)
        {
            string tableName = Relation(table.Id!, table.Name!);
            string? name = columns.TryGetValue((table.Id!, column.Id), out string? captured) ? captured : null;

            if (column.UsingExpression?.ReplacesColumnId is { } replaced)
                return $"the new type of column {tableName}.{name ?? PreviousColumnName(table.Id!, replaced) ?? column.Name}";

            return $"column {tableName}.{name ?? PreviousColumnName(table.Id!, column.Id) ?? column.Name}";
        }

        private string? PreviousColumnName(string tableId, string columnId)
        {
            foreach (EditionRenamedColumn renamed in migration.RenamedColumns)
            {
                if (string.Equals(renamed.TableId, tableId, StringComparison.Ordinal)
                    && string.Equals(renamed.ColumnId, columnId, StringComparison.Ordinal)
                    && !EditionNames.IsHidden(renamed.PreviousName))
                    return renamed.PreviousName;
            }

            return null;
        }
    }

    /// <summary>
    /// One pass of the rollback renames. With <paramref name="toMovingNames"/> each relation and column that the
    /// migration renamed or dropped goes to its temporary hidden name; without it, each one goes from that name
    /// to its previous name. An object that already has the target name is skipped, so a second run of the
    /// pass does nothing.
    /// </summary>
    private async Task RenameTouchedAsync(DatabaseDescriptor database, EditionMigration migration, bool toMovingNames)
    {
        // The new column of a type change holds the name of the column it replaces, and a CHECK reads that name.
        // The column goes to a hidden name before its drop, and the CHECK keeps the name (CheckConstraintColumnRules),
        // so the old column reads it again when the restore gives the name back.
        if (toMovingNames)
        {
            foreach (EditionIntroducedColumn added in migration.IntroducedColumns)
            {
                if (FindTableById(database.SharedSchema, added.TableId) is not { } table
                    || table.Columns?.Find(c => string.Equals(c.Id, added.ColumnId, StringComparison.Ordinal)) is not { } current
                    || current.UsingExpression?.ReplacesColumnId is null
                    || EditionNames.IsHidden(current.Name))
                    continue;

                AlterColumnTicket hide = new(
                    database.Name, table.Name!, new ColumnInfo(current.Name!, current.Type), AlterTableOperation.RenameColumn,
                    EditionNames.MovingName(current.Id));

                await schemaDdl.ExecuteDdlInTransaction(database,
                    tx => catalogs.AlterTable(database, hide, tx),
                    tableNames: [table.Name!]).ConfigureAwait(false);
            }
        }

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
    /// <summary>
    /// Builds, checks and proposes one delta of the lifecycle. <paramref name="ct"/> stops the waits for the locks and
    /// is checked one last time before the send; after the send the proposal runs to its end, so a cancel never
    /// leaves an outcome that nobody reads. <paramref name="leaderOnly"/> proposes to the local schema log and never
    /// forwards to the leader (<see cref="SchemaChangePublisher.ForwardWhenNotLeader"/>): a follower gets a refusal.
    /// </summary>
    private async Task ProposeAsync<T>(DatabaseDescriptor database, SchemaOp op, T payload, CancellationToken ct = default, bool leaderOnly = false)
    {
        await database.SchemaDdlSemaphore.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            SchemaChangeLogEntry entry;

            await database.Schema.AcquireLockAsync().ConfigureAwait(false);
            try
            {
                ct.ThrowIfCancellationRequested();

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

            await catalogs.ProposeChangeSetEntryAsync(database, entry, forwardWhenNotLeader: !leaderOnly).ConfigureAwait(false);
        }
        finally
        {
            database.SchemaDdlSemaphore.Release();
        }
    }

    /// <summary>
    /// In cluster mode, refuses with <see cref="CamusDBErrorCodes.NodeBuildTooOld"/> when a roster peer answers that
    /// its build cannot apply <see cref="SchemaOp.RefusePreviousEdition"/>. A peer that does not answer passes: the
    /// start of the edition required an answer from every peer (<see cref="RequirePeersKnowEditionsAsync"/>), and a
    /// peer with an older build that joins later stops at the first edition entry, before this one. The deadline
    /// watcher calls it once for each pass, so a silent peer costs one probe timeout for each pass, not one for each
    /// database.
    /// </summary>
    internal async Task RequirePeersKnowRefusalAsync()
    {
        if (!context.IsClusterMode || context.SharedNode is not { } node)
            return;

        await SchemaOpsPeerGate.RequirePeersKnowAsync(
            node,
            SchemaOp.RefusePreviousEdition,
            lacking => $"Nodes {lacking} run a build that cannot close a previous edition at its deadline").ConfigureAwait(false);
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
            SchemaOp.ForgetEditions,
            lacking => $"Nodes {lacking} run a build that does not know schema editions; upgrade them, then run BEGIN EDITION again",
            silent => $"Nodes {silent} did not answer the check of their build; a schema edition needs an answer from each node of the cluster. " +
                      "Bring the nodes back or remove them from the cluster, then run BEGIN EDITION again").ConfigureAwait(false);
    }

    private static HLCTimestamp Now(DatabaseDescriptor database) =>
        database.Kahuna.Raft.HybridLogicalClock.SendOrLocalEvent(database.Kahuna.Raft.GetLocalNodeId());
}
