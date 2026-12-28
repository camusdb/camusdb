
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Text.Json;

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Controllers.Queries;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;

namespace CamusDB.Core.SQLParser;

/// <summary>
/// Compact JSON round-trip for a <see cref="NodeAst"/> tree, used to ship the expressions of a
/// query fragment (a filter, an aggregate, a group key, a join predicate) to the node that executes
/// it. The AST is a pure tree (no cycles, no back-references), so the encoding is a direct recursive
/// walk: <c>{"t": nodeType, "y": yytext?, "r": resultType?, "c": [child…]}</c> with the child array
/// trimmed of trailing nulls and omitted entirely for leaves.
///
/// <para><b>Names and types.</b> The peer has the row and the expression, and no binding of the
/// statement. <see cref="Serialize(NodeAst, QueryRowNameResolver?)"/> therefore writes what the
/// binding decided and the evaluator reads:</para>
/// <list type="bullet">
/// <item>A column name is written as the row key that
/// <see cref="QueryRowNameResolver.ResolveRowLookupKey"/> gives, the key a local evaluation reads. The
/// rows of one table have bare keys, so <c>r.num</c> and <c>readings.num</c> are written as
/// <c>num</c>.</item>
/// <item><c>"r"</c> is the type the binding recorded for a node that returns one of several inputs
/// (a CASE, a COALESCE), or for the elements of an <c>ARRAY[…]</c>. It comes from the column types, and
/// a row whose other inputs are NULL does not show it. Without it, <c>COALESCE(int_col, float_col) / 4</c>
/// is an integer division in a row where <c>float_col</c> is NULL. <see cref="Deserialize"/> stores it
/// for the evaluator (<see cref="OwnedExpressionTypes"/>).</item>
/// </list>
///
/// <para>Whether a given tree is <i>safe</i> to evaluate on a peer (no subqueries, no parameter
/// placeholders, no volatile functions) is a separate judgment made by the coordinator before
/// shipping (<see cref="FragmentFilterShippability"/>); the codec does not check it.</para>
/// </summary>
public static class NodeAstWireCodec
{
    /// <summary>Writes the structure of <paramref name="ast"/>, with each name as the statement has it.</summary>
    public static string Serialize(NodeAst ast) => Serialize(ast, binding: null);

    /// <summary>
    /// Writes <paramref name="ast"/> with the row keys and the result types of <paramref name="binding"/>,
    /// so that a node without the binding evaluates it to the same values. The types are found by node
    /// identity, so <paramref name="ast"/> must hold the nodes that the statement bound, not a copy of
    /// them. A statement with no binding (null) is written as it is.
    /// </summary>
    public static string Serialize(NodeAst ast, QueryRowNameResolver? binding)
    {
        HashSet<NodeAst>? columns = null;

        if (binding is not null)
        {
            columns = new HashSet<NodeAst>(ReferenceEqualityComparer.Instance);
            QueryExpressionWalker.CollectColumnReferenceNodes(ast, columns);
        }

        using MemoryStream stream = new();
        using (Utf8JsonWriter writer = new(stream))
            Write(writer, ast, binding, columns);

        return System.Text.Encoding.UTF8.GetString(stream.ToArray());
    }

    /// <summary>
    /// Reads a tree back. A result type that the tree carries is stored for its node, so the evaluator
    /// finds it for as long as the tree exists.
    /// </summary>
    public static NodeAst Deserialize(string json)
    {
        using JsonDocument doc = JsonDocument.Parse(json);
        return Read(doc.RootElement);
    }

    private static void Write(Utf8JsonWriter writer, NodeAst node, QueryRowNameResolver? binding, HashSet<NodeAst>? columns)
    {
        writer.WriteStartObject();
        writer.WriteNumber("t", (int)node.nodeType);

        if (node.yytext is not null)
            writer.WriteString("y", columns is not null && columns.Contains(node) ? binding!.ResolveRowLookupKey(node.yytext) : node.yytext);

        if (binding is not null && TryGetRecordedType(node, binding, out ExpressionType recorded))
            WriteType(writer, recorded);

        NodeAst?[] children =
        [
            node.leftAst, node.rightAst, node.extendedOne, node.extendedTwo,
            node.extendedThree, node.extendedFour, node.extendedFive,
            node.extendedSix, node.extendedSeven,
        ];

        int last = children.Length - 1;
        while (last >= 0 && children[last] is null)
            last--;

        if (last >= 0)
        {
            writer.WriteStartArray("c");

            for (int i = 0; i <= last; i++)
            {
                if (children[i] is { } child)
                    Write(writer, child, binding, columns);
                else
                    writer.WriteNullValue();
            }

            writer.WriteEndArray();
        }

        writer.WriteEndObject();
    }

    private static NodeAst Read(JsonElement element)
    {
        NodeType nodeType = (NodeType)element.GetProperty("t").GetInt32();

        string? yytext = element.TryGetProperty("y", out JsonElement y) ? y.GetString() : null;

        NodeAst?[] children = new NodeAst?[9];

        if (element.TryGetProperty("c", out JsonElement childArray))
        {
            int i = 0;

            foreach (JsonElement child in childArray.EnumerateArray())
            {
                if (i >= children.Length)
                    throw new CamusDBException(
                        CamusDBErrorCodes.InvalidInternalOperation,
                        "Serialized AST node has more children than NodeAst can hold");

                if (child.ValueKind != JsonValueKind.Null)
                    children[i] = Read(child);

                i++;
            }
        }

        NodeAst node = new(
            nodeType,
            children[0], children[1], children[2], children[3], children[4],
            children[5], children[6],
            yytext,
            children[7], children[8]);

        if (element.TryGetProperty("r", out JsonElement recorded))
            OwnedExpressionTypes.Store(node, ReadType(recorded));

        return node;
    }

    private static bool TryGetRecordedType(NodeAst node, QueryRowNameResolver binding, out ExpressionType type) =>
        node.nodeType == NodeType.ArrayLiteral
            ? binding.TryGetArrayElementType(node, out type)
            : binding.TryGetConditionalResultType(node, out type);

    /// <summary>
    /// Writes <c>"r": [type, elementType, literal]</c>. The last number is 1 for a type that only string
    /// literals gave, which still combines with a date (<see cref="ExpressionType.IsStringLiteral"/>).
    /// </summary>
    private static void WriteType(Utf8JsonWriter writer, ExpressionType type)
    {
        writer.WriteStartArray("r");
        writer.WriteNumberValue((int)type.Type);
        writer.WriteNumberValue((int)type.ElementType);
        writer.WriteNumberValue(type.IsStringLiteral ? 1 : 0);
        writer.WriteEndArray();
    }

    private static ExpressionType ReadType(JsonElement element) =>
        new((ColumnType)element[0].GetInt32(), (ColumnType)element[1].GetInt32())
        {
            IsStringLiteral = element[2].GetInt32() != 0,
        };
}
