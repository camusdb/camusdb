
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;

namespace CamusDB.Core.CommandsExecutor.Controllers;

/// <summary>
/// Enforces all CHECK constraints on a fully-built row dictionary before the row is written.
/// Each constraint is evaluated via <see cref="CheckEvaluator"/> using SQL three-valued logic:
/// a check is violated only when it evaluates to <c>false</c>; <c>NULL</c>/unknown passes.
/// <para>
/// Called from <c>RowInserter.Validate</c> and <c>RowUpdater.FlushUpdateChunk</c> after defaults
/// have been applied and NOT NULL / length checks have passed, but before <c>RowEncoder.Encode</c>.
/// </para>
/// </summary>
internal static class CheckEnforcer
{
    /// <summary>
    /// Evaluates every CHECK constraint on <paramref name="table"/> against <paramref name="row"/>.
    /// Throws <see cref="CamusDBException"/> with <see cref="CamusDBErrorCodes.CheckConstraintViolation"/>
    /// if any constraint evaluates to <c>false</c>. The exception message names the violated constraint.
    /// <para>
    /// The conditions are evaluated against a row that holds every table column: a column the row
    /// does not carry (an INSERT that left it out and has no default) reads as NULL. Without that,
    /// a column inside a function call, arithmetic or CASE would raise "unknown column" instead of
    /// making the check unknown. A name that is not a table column still fails.
    /// </para>
    /// </summary>
    public static void EnforceOnRow(TableDescriptor table, IReadOnlyDictionary<string, ColumnValue> row)
    {
        bool hasChecks = table.Schema.CheckConstraints is { Count: > 0 };

        if (hasChecks || DML.ViewWriteContext.Current is not null)
            row = WithMissingColumnsAsNull(table, row);

        // A row written through a view with WITH CHECK OPTION must also be visible through that view.
        DML.ViewWriteContext.Current?.EnforceCheckOptions(table, row);

        if (!hasChecks)
            return;

        List<CheckConstraintSchema> checks = table.Schema.CheckConstraints!;

        foreach (CheckConstraintSchema check in checks)
        {
            if (check.ParsedCondition is null)
                continue; // defensive: malformed entry — skip rather than crash

            // A CASE, COALESCE or ARRAY[...] over columns takes its type from the column types, so a
            // NULL in one row does not change the type the condition computes with.
            Queries.OwnedExpressionTypes.TypeCheckCondition(check.ParsedCondition, table.Schema);

            bool? result = CheckEvaluator.Evaluate(check.ParsedCondition, row);

            if (result == false)
                throw new CamusDBException(
                    CamusDBErrorCodes.CheckConstraintViolation,
                    $"new row violates check constraint \"{check.Name}\"");
        }
    }

    /// <summary>
    /// Returns <paramref name="row"/> unchanged when it holds every column of the table, or a copy
    /// with each missing column set to <see cref="ColumnValue.Null"/>. The copy keeps the row's key
    /// comparer, so a CHECK names its columns the same way it would against the original row. The
    /// common case of a complete row allocates nothing.
    /// </summary>
    private static IReadOnlyDictionary<string, ColumnValue> WithMissingColumnsAsNull(
        TableDescriptor table,
        IReadOnlyDictionary<string, ColumnValue> row)
    {
        List<TableColumnSchema>? columns = table.Schema.Columns;

        if (columns is null)
            return row;

        Dictionary<string, ColumnValue>? filled = null;

        for (int i = 0; i < columns.Count; i++)
        {
            string name = columns[i].Name;

            if (row.ContainsKey(name))
                continue;

            if (filled is null)
            {
                IEqualityComparer<string> comparer = row is Dictionary<string, ColumnValue> dictionary
                    ? dictionary.Comparer
                    : StringComparer.Ordinal;

                filled = new Dictionary<string, ColumnValue>(columns.Count, comparer);

                foreach (KeyValuePair<string, ColumnValue> cell in row)
                    filled[cell.Key] = cell.Value;
            }

            filled[name] = ColumnValue.Null;
        }

        return filled ?? row;
    }
}
