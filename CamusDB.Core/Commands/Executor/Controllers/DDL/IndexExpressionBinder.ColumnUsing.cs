/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Controllers.Functions;
using CamusDB.Core.CommandsExecutor.Controllers.Queries;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.SQLParser;

namespace CamusDB.Core.CommandsExecutor.Controllers.DDL;

/// <summary>
/// The <c>USING</c> and <c>DOWN USING</c> expressions of a column during a schema edition migration
/// (<see cref="ColumnUsingExpression"/>). They follow the rules of an index expression: only literals, columns
/// of the same table, operators, CASE, CAST and the immutable built-in functions. A write computes the value
/// again each time the columns that it reads change, so the value must be the same for the same row.
/// </summary>
internal static partial class IndexExpressionBinder
{
    /// <summary>Where a stored expression goes, for the words and the code of a refusal.</summary>
    private readonly record struct ExpressionUse(string Noun, Func<string, CamusDBException> Refuse)
    {
        internal static readonly ExpressionUse Index = new("an index expression", static reason => Refused(null, reason));

        internal static ExpressionUse ColumnUsing(string columnName) =>
            new("a USING expression", reason => RefusedUsing(columnName, reason));
    }

    /// <summary>The error for a <c>USING</c> or <c>DOWN USING</c> expression that a column cannot hold.</summary>
    internal static CamusDBException RefusedUsing(string columnName, string reason) => new(
        CamusDBErrorCodes.InvalidInput,
        $"Invalid USING expression for column '{columnName}': {reason}");

    /// <summary>
    /// The SQL text a statement carries for the <c>USING</c> or <c>DOWN USING</c> expression of
    /// <paramref name="columnName"/>, rendered as <see cref="RenderForTicket"/> renders an index expression.
    /// Refuses a construct that the expression cannot hold before the table is open.
    /// </summary>
    internal static string RenderUsingForTicket(NodeAst expression, string columnName)
    {
        RequireIndexableShape(expression, column: null, ExpressionUse.ColumnUsing(columnName));

        Dictionary<NodeAst, NodeAst> quoted = new(ReferenceEqualityComparer.Instance);
        foreach (NodeAst identifier in ColumnReferences(expression))
            quoted[identifier] = Identifier(QuoteName(identifier.yytext!));

        return Renderer.Instance.Render(LowerFunctionNames(NodeAstWalk.Replace(expression, quoted)));
    }

    /// <summary>
    /// Checks the <c>USING</c> or <c>DOWN USING</c> expression of <paramref name="target"/> and returns its stored form.
    /// </summary>
    /// <param name="columns">The columns that the names of the expression resolve to: the columns of the table
    /// in the new edition, as the statement in the block sees them.</param>
    /// <param name="unreadable">Gives the reason why the writers that compute the expression cannot read a
    /// column, or null when they can. The target column itself is always refused.</param>
    internal static ColumnUsingExpression PrepareColumnUsing(
        string tableName,
        ColumnUsingTarget target,
        string expressionSql,
        IReadOnlyList<IndexExpressionColumn> columns,
        Func<IndexExpressionColumn, string?> unreadable,
        ColumnUsingDirection direction,
        string editionName)
    {
        ExpressionUse use = ExpressionUse.ColumnUsing(target.Name);
        NodeAst expression = SQLParserProcessor.ParseCondition(expressionSql);

        Dictionary<NodeAst, NodeAst> toTokens = new(ReferenceEqualityComparer.Instance);
        List<string> columnIds = [];

        RequireIndexableShape(expression, use: use, column: identifier =>
        {
            string bare = StripTableQualifier(identifier.yytext!, tableName)
                ?? throw use.Refuse($"column '{identifier.yytext}' is not a column of table '{tableName}'");

            IndexExpressionColumn column = FindByName(columns, bare)
                ?? throw use.Refuse($"column '{bare}' does not exist on table '{tableName}'");

            if (target.Id is not null && string.Equals(column.Id, target.Id, StringComparison.Ordinal))
                throw use.Refuse($"the expression cannot read column '{column.Name}' itself");

            if (unreadable(column) is { } reason)
                throw use.Refuse(reason);

            if (!columnIds.Contains(column.Id, StringComparer.Ordinal))
                columnIds.Add(column.Id);

            toTokens[identifier] = Identifier(StoredColumnRef.Format(column.Id));
        });

        ConditionalResultTypes.ColumnTypeLookup lookup = identifier =>
        {
            string? bare = StripTableQualifier(identifier, tableName);
            if (bare is null)
                return null;

            IndexExpressionColumn? column = FindByName(columns, bare);
            return column is { } c ? new ExpressionType(c.Type, c.ArrayElementType ?? ColumnType.Null) : null;
        };

        ConditionalResultTypes.Check(expression, lookup, recorder: null, allowAggregates: false);

        ExpressionType type = ConditionalResultTypes.TypeOf(expression, lookup, ConditionalResultTypes.CallTyping.BuiltIn)
            ?? throw use.Refuse($"the type of the expression is not known before a row is read; add a CAST to {target.Type}");

        if (!IsAssignable(type, target))
            throw use.Refuse($"an expression of type {Describe(type)} cannot be stored in a column of type {Describe(new ExpressionType(target.Type, target.ArrayElementType ?? ColumnType.Null))}; add a CAST");

        if (type.Type == ColumnType.Null && target.NotNull)
            throw use.Refuse("the expression is NULL, and the column is NOT NULL");

        NodeAst storedAst = LowerFunctionNames(NodeAstWalk.Replace(expression, toTokens));

        return new ColumnUsingExpression(Renderer.Instance.Render(storedAst), type.Type, [.. columnIds], direction, editionName, target.Name);
    }

    /// <summary>
    /// Binds a stored <c>USING</c> expression to the names of <paramref name="columns"/>, the columns of the table
    /// as one edition names them. Returns the tree to evaluate on a row of that edition and the names of the
    /// columns it reads. A token whose column is gone means the schema is corrupt: DROP COLUMN refuses a column
    /// that an expression reads.
    /// </summary>
    internal static (NodeAst Expression, string[] ReadColumns) BindColumnUsing(
        ColumnUsingExpression stored, IReadOnlyList<IndexExpressionColumn> columns, string? tableName)
    {
        BoundIndexExpression bound = Bind(new IndexKeyExpression(0, stored.Sql, stored.Type, stored.ColumnIds), columns, tableName);
        return (bound.Expression, bound.ReferencedColumns);
    }

    /// <summary>
    /// True when a value of <paramref name="type"/> can be written to <paramref name="target"/>: the same type, a
    /// NULL, or a type that a write converts without a CAST (<see cref="CastScalarFunctions.HasImplicitConversion"/>).
    /// An array needs the same element type, or an empty array of unknown elements.
    /// </summary>
    private static bool IsAssignable(ExpressionType type, ColumnUsingTarget target)
    {
        if (type.Type == ColumnType.Null)
            return true;

        if (target.Type == ColumnType.Array)
            return type.Type == ColumnType.Array
                && (type.ElementType == ColumnType.Null || type.ElementType == target.ArrayElementType);

        return type.Type == target.Type || CastScalarFunctions.HasImplicitConversion(type.Type, target.Type);
    }

    private static string Describe(ExpressionType type) =>
        type.Type == ColumnType.Array ? $"array({type.ElementType})" : type.Type.ToString();
}

/// <summary>
/// The column that a <c>USING</c> or <c>DOWN USING</c> expression writes. <see cref="Id"/> is null for a column that
/// the statement is about to add.
/// </summary>
internal readonly record struct ColumnUsingTarget(string? Id, string Name, ColumnType Type, ColumnType? ArrayElementType, bool NotNull);
