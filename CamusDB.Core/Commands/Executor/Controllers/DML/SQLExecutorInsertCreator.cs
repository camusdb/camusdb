
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.SQLParser;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsExecutor.Controllers.Functions;

namespace CamusDB.Core.CommandsExecutor.Controllers.DML;

internal sealed class SQLExecutorInsertCreator : SQLExecutorBaseCreator
{
    private readonly SequenceStatementBinder sequenceBinder;

    internal SQLExecutorInsertCreator(SequenceStatementBinder sequenceBinder)
    {
        ArgumentNullException.ThrowIfNull(sequenceBinder);

        this.sequenceBinder = sequenceBinder;
    }

    // Shared empty row context for evaluating VALUES expressions: INSERT literals/params/functions
    // never reference row columns, and EvalExpr treats the row as read-only, so one instance is
    // reused across every value cell instead of allocating an empty dictionary per cell.
    private static readonly Dictionary<string, ColumnValue> EmptyRow = new();

    internal async Task<InsertTicket> CreateInsertTicket(
        CommandExecutor commandExecutor,
        DatabaseDescriptor database,
        ExecuteSQLTicket ticket,
        NodeAst ast
    )
    {
        if (ast.leftAst is null)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, $"Missing table name");

        string tableName = ast.leftAst.yytext!;

        // If the fields are not provided, we consult them from the latest version of the schema.
        //
        // Resolve against the descriptor we were handed, not by name. Re-resolving through the
        // registry using database.Name reintroduces whatever name that cached descriptor was created
        // with — after a RENAME DATABASE that is the *old* name, which the registry no longer knows,
        // so every INSERT failed with "Database '<old>' does not exist" until the node restarted.
        // It also saves a redundant registry lookup and use-handle on the INSERT hot path.
        TableDescriptor table = await commandExecutor
            .OpenTableWithDescriptor(database, new(ticket.DatabaseName, tableName))
            .ConfigureAwait(false);

        List<string> fields = new();

        // With no column list the statement names every readable column, in table order. A column that is
        // not readable (staged by ADD COLUMN, or hidden by a schema edition) gets its default.
        if (ast.rightAst is null)
        {
            foreach (TableColumnSchema column in table.Schema.Columns!)
            {
                if (SchemaElementStateRules.IsReadable(column))
                    fields.Add(column.Name);
            }
        }
        else
        {
            GetIdentifierList(ast.rightAst, fields);

            // Reject a repeated column name in the explicit target list. A name resolves to its
            // column case-insensitively, and two columns of one table never differ only in case,
            // so (a, A) name one column twice and are refused like (a, a).
            HashSet<string> seen = new(fields.Count, StringComparer.OrdinalIgnoreCase);
            foreach (string field in fields)
            {
                if (!seen.Add(field))
                    throw AssignmentTargets.RepeatedInsertColumn(field, "INSERT column list");
            }
        }

        if (ast.extendedOne is null)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, $"Missing or empty values list");

        // Per-field schema metadata and the default-bearing columns the field list omits are resolved
        // once for the whole statement; the shaper is shared with the INSERT … SELECT path so both
        // forms coerce and default identically.
        // GENERATED ALWAYS means the column's values can only come from its sequence, so a
        // statement that names it — including the implicit all-columns form — is refused rather
        // than having its value silently replaced, unless it says OVERRIDING SYSTEM VALUE.
        // OVERRIDING USER VALUE instead discards what it supplies for every identity column.
        // A position where every row writes DEFAULT supplies no value, so it does not count as naming
        // the column: GENERATED ALWAYS AS IDENTITY accepts DEFAULT, as in PostgreSQL.
        (bool[] anyDefault, bool[] allDefault) = DefaultPositions(ast.extendedOne, fields.Count);

        List<string> suppliedFields = new(fields.Count);
        for (int i = 0; i < fields.Count; i++)
        {
            if (!allDefault[i])
                suppliedFields.Add(fields[i]);
        }

        IReadOnlySet<string>? ignoredColumns = SequenceDefaults.ApplyIdentityRules(
            database.Schema, table.Schema, suppliedFields, InsertOverridingClause.Of(ast));

        InsertRowShaper shaper = InsertRowShaper.Create(table.Schema, fields, ignoredColumns, anyDefault);

        // Every value this statement will draw from a sequence is reserved here, in one call per
        // sequence, before the first row is shaped: the row count is known from the VALUES list and
        // shaping is synchronous, so the alternative is one network round trip per row. Reserving
        // before the mutation starts also means a sequence failure cannot fail the transaction
        // late, after rows have been written.
        ExecuteSQLTicket bound = await sequenceBinder.BindAsync(
            database,
            ticket,
            ast,
            allowedRegion: ast.extendedOne,
            rowCount: CountValueRows(ast.extendedOne),
            defaultSequenceIds: shaper.DefaultSequenceIds,
            statementKind: "INSERT",
            ticket.CancellationToken).ConfigureAwait(false);

        // A clock default (DEFAULT now()) is not in the statement's AST, so the dispatcher attached no
        // times for it. Attached once here, before the first row is shaped, so every row takes one time.
        if (shaper.DefaultsReadStatementClock)
            bound = ClockScalarFunctions.AttachStatementClock(bound);

        // Single-pass: build each row dictionary directly from the AST, applying coercion
        // and defaults in the same traversal — no List<List<ColumnValue?>> intermediate.
        List<Dictionary<string, ColumnValue>> batchValues = new();
        FillBatchDicts(ast.extendedOne, bound.Parameters, shaper, batchValues);

        // Every row is shaped by now, so the values the statement actually drew are known — which
        // is not the same as the values it reserved when a VALUES expression skipped a branch.
        SequenceStatementBinder.RecordDrawnValues(bound.Parameters, ticket.TxnState);

        return new InsertTicket(
            txnState: ticket.TxnState,
            databaseName: ticket.DatabaseName,
            tableName: tableName,
            values: batchValues
        );
    }

    /// <summary>
    /// Builds the ticket for <c>INSERT INTO t [(c1, …)] SELECT …</c>.
    ///
    /// <para>No schema is consulted here, unlike <see cref="CreateInsertTicket"/>: the values come
    /// from a query rather than literals, so there is nothing to coerce yet, and even the target
    /// column list cannot be defaulted until the table is opened by the controller. That keeps
    /// ticket creation free of table access on this path.</para>
    /// </summary>
    internal InsertSelectTicket CreateInsertSelectTicket(ExecuteSQLTicket ticket, NodeAst ast)
    {
        if (ast.leftAst is null)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Missing table name");

        if (ast.extendedOne is null)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Missing source query");

        List<string>? targetColumns = null;

        if (ast.rightAst is not null)
        {
            targetColumns = new();
            GetIdentifierList(ast.rightAst, targetColumns);
        }

        return new InsertSelectTicket(
            txnState: ticket.TxnState,
            databaseName: ticket.DatabaseName,
            tableName: ast.leftAst.yytext!,
            targetColumns: targetColumns,
            sourceSelect: ast.extendedOne,
            parameters: ticket.Parameters,
            overriding: InsertOverridingClause.Of(ast)
        );
    }

    /// <summary>
    /// Walks the batch-list AST and for each VALUES row builds a
    /// <see cref="Dictionary{TKey,TValue}"/> directly — no intermediate
    /// <c>List&lt;List&lt;ColumnValue?&gt;&gt;</c> is allocated. Coercion to the declared column
    /// type and default substitution are applied in the same pass by
    /// <see cref="InsertRowShaper.ShapeRow"/>.
    ///
    /// <para>The walk uses an explicit stack rather than recursion. The grammar builds the batch
    /// list left-deep (<c>insert_batch_list : insert_batch_list ',' insert_values</c>), so a
    /// recursive walk reaches one frame per row and a large VALUES list overflows the stack of the
    /// thread serving the request — a process-ending failure that no <c>catch</c> can absorb.
    /// It is reachable well inside what the server admits: a statement is refused only once its
    /// mutations exceed <see cref="CamusDBOptions.MaxMutationsPerTransaction"/>, and that check
    /// runs later, in the write path, long after this walk has already built every row.</para>
    ///
    /// <para>Children are pushed right-then-left so they pop left-to-right. That keeps row order —
    /// and therefore the evaluation order of volatile values and function defaults, and the
    /// <c>Position</c> in an arity error — identical to the order the rows appear in the SQL
    /// text.</para>
    /// </summary>
    private static void FillBatchDicts(
        NodeAst batchListAst,
        Dictionary<string, ColumnValue>? parameters,
        InsertRowShaper shaper,
        List<Dictionary<string, ColumnValue>> batchValues)
    {
        Stack<NodeAst> pending = new();
        pending.Push(batchListAst);

        while (pending.Count > 0)
        {
            NodeAst node = pending.Pop();

            if (node.nodeType == NodeType.InsertBatchList)
            {
                if (node.rightAst is not null)
                    pending.Push(node.rightAst);
                if (node.leftAst is not null)
                    pending.Push(node.leftAst);
                continue;
            }

            AddRow(node, parameters, shaper, batchValues);
        }
    }

    /// <summary>
    /// Shapes one VALUES row and appends it to <paramref name="batchValues"/>. The per-row
    /// <c>ExprList</c> walk stays recursive: its depth is the number of columns in the row, which
    /// the table schema bounds, not the number of rows in the statement.
    /// </summary>
    private static void AddRow(
        NodeAst rowAst,
        Dictionary<string, ColumnValue>? parameters,
        InsertRowShaper shaper,
        List<Dictionary<string, ColumnValue>> batchValues)
    {
        // Flatten the ExprList tree into a fixed-size buffer, one slot per field.
        ColumnValue?[] slots = new ColumnValue?[shaper.FieldCount];
        int filled = 0;
        FillSlots(rowAst, parameters, slots, ref filled);

        if (filled != shaper.FieldCount)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"The number of fields is not equal to the number of values. Fields={shaper.FieldCount} != Values={filled} Position={batchValues.Count}"
            );

        batchValues.Add(shaper.ShapeRow(slots, parameters));
    }

    /// <summary>
    /// Counts the rows a VALUES list holds, so the statement can reserve exactly that many sequence
    /// values before it shapes any of them.
    /// </summary>
    /// <remarks>
    /// Iterative for the reason <see cref="FillBatchDicts"/> is: the batch list is left-deep, so a
    /// recursive count reaches one frame per row and a large VALUES list overflows the stack of the
    /// thread serving the request — a process-ending failure no catch can absorb.
    /// </remarks>
    private static int CountValueRows(NodeAst batchListAst)
    {
        int rows = 0;
        Stack<NodeAst> pending = new();
        pending.Push(batchListAst);

        while (pending.Count > 0)
        {
            NodeAst node = pending.Pop();

            if (node.nodeType == NodeType.InsertBatchList)
            {
                if (node.rightAst is not null)
                    pending.Push(node.rightAst);
                if (node.leftAst is not null)
                    pending.Push(node.leftAst);
                continue;
            }

            rows++;
        }

        return rows;
    }

    /// <summary>
    /// For each target position, whether some VALUES row writes <c>DEFAULT</c> there, and whether
    /// every row does. A row with the wrong number of values is skipped here; shaping reports it.
    /// </summary>
    /// <remarks>Iterative over the rows for the reason <see cref="CountValueRows"/> is.</remarks>
    private static (bool[] Any, bool[] All) DefaultPositions(NodeAst batchListAst, int fieldCount)
    {
        bool[] any = new bool[fieldCount];
        bool[] all = new bool[fieldCount];
        Array.Fill(all, true);

        List<bool> row = new(fieldCount);
        Stack<NodeAst> pending = new();
        pending.Push(batchListAst);

        while (pending.Count > 0)
        {
            NodeAst node = pending.Pop();

            if (node.nodeType == NodeType.InsertBatchList)
            {
                if (node.rightAst is not null)
                    pending.Push(node.rightAst);
                if (node.leftAst is not null)
                    pending.Push(node.leftAst);
                continue;
            }

            row.Clear();
            CollectDefaultFlags(node, row);

            for (int i = 0; i < fieldCount; i++)
            {
                bool isDefault = i < row.Count && row[i];
                any[i] |= isDefault;
                all[i] &= isDefault;
            }
        }

        return (any, all);
    }

    /// <summary>Appends, in value order, whether each value of one VALUES row is <c>DEFAULT</c>.</summary>
    private static void CollectDefaultFlags(NodeAst node, List<bool> into)
    {
        if (node.nodeType == NodeType.ExprList)
        {
            if (node.leftAst is not null)
                CollectDefaultFlags(node.leftAst, into);
            if (node.rightAst is not null)
                CollectDefaultFlags(node.rightAst, into);
            return;
        }

        into.Add(node.nodeType == NodeType.ExprDefault);
    }

    /// <summary>
    /// Traverses an ExprList tree in left-then-right order and writes each evaluated leaf value
    /// into <paramref name="slots"/>. A DEFAULT leaf writes <c>null</c> to signal "use schema default."
    /// </summary>
    private static void FillSlots(
        NodeAst node,
        Dictionary<string, ColumnValue>? parameters,
        ColumnValue?[] slots,
        ref int filled)
    {
        if (node.nodeType == NodeType.ExprList)
        {
            if (node.leftAst is not null)
                FillSlots(node.leftAst, parameters, slots, ref filled);
            if (node.rightAst is not null)
                FillSlots(node.rightAst, parameters, slots, ref filled);
            return;
        }

        if (filled >= slots.Length)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"Too many values in VALUES row (expected {slots.Length})"
            );

        if (node.nodeType == NodeType.ExprDefault)
        {
            // ExprDefault leaves a null slot; the caller substitutes the schema default.
            slots[filled++] = null;
            return;
        }

        // The statement checks run on the whole expression, so a branch that does not run still fails:
        // an unknown function, and a CASE, COALESCE, IFNULL or IF whose literal inputs have no common
        // type. A VALUES expression has no columns, so its literals are all the check can see.
        if (node.leftAst is not null || node.rightAst is not null)
        {
            Queries.ConditionalResultTypes.Check(node, lookup: null, recorder: null, allowAggregates: false);
            Queries.ConstantDivisionCheck.Check(node);
        }

        slots[filled++] = EvalExpr(node, EmptyRow, parameters);
    }
}