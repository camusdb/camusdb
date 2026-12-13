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
                NodeType.DropSequence or NodeType.DropSequenceIfExists or
                NodeType.AlterTableAddColumn or NodeType.AlterTableDropColumn or NodeType.AlterTableAlterColumnType:
                return;

            // SET NOT NULL with USING replaces the column for the new edition. Without USING it would apply to
            // both editions, and the previous edition could not write a NULL any more.
            case NodeType.AlterTableSetNotNull when ast.extendedOne is not null:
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
    /// <para>The completion drops the old column with an ordinary drop, so the refusals of a drop apply now
    /// (<see cref="TableColumnDropper.Validate"/>): a column of an index, of a foreign key, of a CHECK or of a view,
    /// and a column that another <c>USING</c> expression reads. This release also refuses a primary key column, an
    /// identity column, a column with a sequence or a function default, the row-level TTL column, a storage setting
    /// that the new type cannot hold, a column that the block added, and a table that the block created. A constant
    /// default is kept when it converts to the new type. The new column comes last in the column order of the new
    /// edition.</para>
    /// </summary>
    internal async Task<bool> AlterColumnTypeInBlockAsync(DatabaseDescriptor database, AlterColumnTypeTicket ticket)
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

        RequireTypeChangeAllowed(database, descriptor, old, ticket, introducedColumns);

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
        IndexExpressionBinder.PrepareColumnUsing(
            descriptor.Name, downTarget, downSql,
            NewEditionColumns(descriptor.Schema, old, new IndexExpressionColumn(EditionNames.HiddenPlaceholderId, old.Name, ticket.Type, ticket.ArrayElementType, true)),
            static _ => null, ColumnUsingDirection.Down, newEdition);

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

        AlterColumnTicket hide = new(
            database.Name, table.Name!, new ColumnInfo(old.Name, old.Type), AlterTableOperation.RenameColumn,
            EditionNames.RetiredColumnName(old.Id));

        AlterColumnTicket takeName = new(
            database.Name, table.Name!, new ColumnInfo(replacementName, ticket.Type), AlterTableOperation.RenameColumn, old.Name);

        // The down expression and the two renames are deltas of the change set of the block, which publishes them
        // together with the new column.
        await schemaDdl.ExecuteDdlInTransaction(database,
            async tx =>
            {
                await catalogs.ReplicateSetColumnUsingAsync(database, table.Name!, old.Id, down).ConfigureAwait(false);
                await catalogs.AlterTable(database, hide, tx).ConfigureAwait(false);
                return await catalogs.AlterTable(database, takeName, tx).ConfigureAwait(false);
            },
            tableNames: [table.Name!]).ConfigureAwait(false);

        return true;
    }

    /// <summary>
    /// The refusals of <see cref="AlterColumnTypeInBlockAsync"/> that do not depend on the expressions. A refusal of
    /// the drop check keeps its code and gets a prefix that says why a type change drops a column.
    /// </summary>
    private static void RequireTypeChangeAllowed(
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

        try
        {
            TableColumnDropper.Validate(database, table, new AlterColumnTicket(
                database.Name, table.Name, new ColumnInfo(old.Name, old.Type), AlterTableOperation.DropColumn));

            ViewDependencyMaintainer.RequireNoDependentViewsOnColumn(database.Schema, table.Name, old.Name, old.Id, renaming: false);
        }
        catch (CamusDBException e)
        {
            throw new CamusDBException(e.Code,
                $"{ticket.Statement} on column '{old.Name}' adds a new column, and the completion of the edition drops the old one. {e.Message}");
        }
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

            // Before the expressions go: the seals are found by the UP expressions.
            await PendingUsingOutcome.DeleteSealsAsync(database).ConfigureAwait(false);
            await DropRetiredRelationsAsync(database).ConfigureAwait(false);

            // The previous edition takes no more requests, so no write computes a column that the new edition
            // reads. A hidden column keeps its expression until its drop: the new edition still writes it.
            await ClearColumnExpressionsAsync(database, static (_, column) => !EditionNames.IsRetiredColumnName(column.Name)).ConfigureAwait(false);
            await DropColumnsAsync(database, static (_, column) => EditionNames.IsRetiredColumnName(column.Name), dropped: null).ConfigureAwait(false);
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

        // Checked before the first step, while the edition is still Active and nothing changed, and again on a run
        // that finds the edition RollingBack, before its drops.
        if (record.State is EditionState.Active or EditionState.RollingBack && record.Migration is { } toDrop)
            RequireRollbackCanDrop(database.SharedSchema, record, toDrop);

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

            // Before the added columns go: the seals are found by the UP expressions.
            await PendingUsingOutcome.DeleteSealsAsync(database).ConfigureAwait(false);
            await RenameTouchedAsync(database, migration, toMovingNames: true).ConfigureAwait(false);

            await AtStepAsync("rollback:drop").ConfigureAwait(false);
            await DropIntroducedAsync(database, migration, dropped).ConfigureAwait(false);

            HashSet<(string, string)> added = [];
            foreach (EditionIntroducedColumn column in migration.IntroducedColumns)
                added.Add((column.TableId, column.ColumnId));

            // The new edition takes no more requests, so no write computes a column that the previous edition
            // reads. An added column keeps its expression until its drop: the previous edition still writes it.
            await ClearColumnExpressionsAsync(database, (table, column) => !added.Contains((table.Id!, column.Id))).ConfigureAwait(false);
            await DropColumnsAsync(database, (table, column) => added.Contains((table.Id!, column.Id)), dropped).ConfigureAwait(false);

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

    /// <summary>
    /// Drops each column that <paramref name="selects"/> picks, with the rules of an ordinary column drop, and
    /// names each one in <paramref name="dropped"/>. The completion drops the columns that the migration hid;
    /// the rollback drops the columns that the migration added. Each drop changes the schema only
    /// (<see cref="AlterTableTicket.KeepsStoredRows"/>), so K columns cost K schema changes and no row rewrite. A
    /// column that is gone already is skipped, so a second run drops the rest. Runs after the relation drops, so a view that the migration created and that
    /// reads an added column is gone first.
    /// </summary>
    private async Task DropColumnsAsync(DatabaseDescriptor database, Func<TableSchema, TableColumnSchema, bool> selects, List<string>? dropped)
    {
        List<(string Table, TableColumnSchema Column)> picked = [];

        foreach (TableSchema table in database.SharedSchema.Tables.Values.ToArray())
        {
            if (table.Id is null || table.Name is null || table.Columns is null)
                continue;

            foreach (TableColumnSchema column in table.Columns)
            {
                if (selects(table, column))
                    picked.Add((table.Name, column));
            }
        }

        foreach ((string tableName, TableColumnSchema column) in picked)
        {
            TableDescriptor descriptor = await context.TableOpener.Open(database, tableName).ConfigureAwait(false);

            // Changes the schema only: the rows keep the cell, and no reader decodes it by the dropped id.
            await schemaDdl.AlterColumnWithSequencesAsync(database, descriptor, new AlterTableTicket(
                database.Name, tableName, AlterTableOperation.DropColumn, new ColumnInfo(column.Name, column.Type))
            {
                KeepsStoredRows = true,
            }).ConfigureAwait(false);

            dropped?.Add($"column {tableName}.{column.Name}");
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
            SchemaOp.SetColumnUsing,
            lacking => $"Nodes {lacking} run a build that does not know schema editions; upgrade them, then run BEGIN EDITION again",
            silent => $"Nodes {silent} did not answer the check of their build; a schema edition needs an answer from each node of the cluster. " +
                      "Bring the nodes back or remove them from the cluster, then run BEGIN EDITION again").ConfigureAwait(false);
    }

    private static HLCTimestamp Now(DatabaseDescriptor database) =>
        database.Kahuna.Raft.HybridLogicalClock.SendOrLocalEvent(database.Kahuna.Raft.GetLocalNodeId());
}
