/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.IO.Hashing;
using System.Runtime.InteropServices;
using CamusDB.Core.CommandsExecutor.Controllers.Queries;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.SQLParser;

namespace CamusDB.Core.Cache;

/// <summary>
/// A 128-bit hash of everything in one bound <c>SELECT</c> that decides its rows and is not in its shape:
/// the literals, the output names, <c>LIMIT</c> and <c>OFFSET</c>, and the semi and anti joins that the
/// bind took out of the <c>WHERE</c>. The shape id leaves the literals out on purpose, because the plan
/// cache and the statement statistics put such statements together. A result cache must keep them apart.
///
/// <para><b>Subqueries.</b> The bind replaces each uncorrelated subquery with its value, so the hash holds
/// the value and not the query. The entry has no dependency on the table of such a subquery: a write to
/// that table gives a new value, a new hash, and so a miss.</para>
///
/// <para><b>Types beside the tree.</b> The binding records the result type of a CASE, a COALESCE and an
/// <c>ARRAY[…]</c>, because a NULL input does not show it. The type of an empty subquery reaches the
/// statement only in this way, and it decides between an integer and a float division, so it is part of
/// the hash.</para>
///
/// <para><b>Unique encoding.</b> Each node is written before its children, with its type, a mask of the
/// child slots it uses, and its text with a length. Each list is written with its count. Two different
/// statements therefore never give the same bytes. The walk uses an explicit stack: an <c>IN</c> list is
/// as deep as it is long, and a recursive walk would end the process.</para>
/// </summary>
internal static class StatementValueHash
{
    // Bit 9 of the child mask, after the nine child slots of a node.
    private const int HasRecordedType = 1 << 9;

    /// <summary>Hashes the bound statement of <paramref name="ticket"/>.</summary>
    /// <exception cref="CamusDBException">The ticket carries no bound statement. A cache hint comes only from
    /// a <c>SELECT</c>, so this is a fault of the engine: a key without the statement would return the rows of
    /// another statement.</exception>
    internal static UInt128 Compute(QueryTicket ticket)
    {
        SelectQuery query = ticket.SelectQuery
            ?? throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                "A query with a cache hint has no bound statement to build its cache key from");

        XxHash128 hash = new();
        Stack<NodeAst> pending = new();
        QueryRowNameResolver? types = ticket.RowNameResolver;

        WriteInt(hash, query.IsDistinct ? 1 : 0);

        WriteInt(hash, query.Projections.Count);
        foreach (ProjectionItem item in query.Projections)
        {
            WriteTree(hash, pending, item.Expression, types);
            WriteText(hash, item.OutputName);
        }

        WriteTree(hash, pending, query.Where?.Expression, types);

        WriteInt(hash, query.GroupBy?.Count ?? 0);
        foreach (NodeAst key in query.GroupBy ?? [])
            WriteTree(hash, pending, key, types);

        WriteTree(hash, pending, query.Having?.Expression, types);

        WriteInt(hash, query.OrderBy?.Count ?? 0);
        foreach (OrderByItem item in query.OrderBy ?? [])
        {
            WriteTree(hash, pending, item.Expression, types);
            WriteInt(hash, (int)item.Direction);
            WriteInt(hash, item.OutputPosition ?? 0);
            WriteText(hash, item.RowKey);
        }

        WriteTree(hash, pending, query.Limit, types);
        WriteTree(hash, pending, query.Offset, types);

        WriteInt(hash, ticket.SemiJoinSpecs?.Count ?? 0);
        foreach (SemiJoinSpec spec in ticket.SemiJoinSpecs ?? [])
            WriteSemiJoin(hash, pending, spec);

        return hash.GetCurrentHashAsUInt128();
    }

    /// <summary>
    /// Writes what decides the answer of a semi or anti join. Its inner index is left out, because it
    /// changes only how the join finds the rows.
    /// </summary>
    private static void WriteSemiJoin(XxHash128 hash, Stack<NodeAst> pending, SemiJoinSpec spec)
    {
        WriteInt(hash, (int)spec.Mode);
        WriteText(hash, spec.InnerTable.Schema.Id);

        WriteInt(hash, spec.Keys.Count);
        foreach (SemiJoinKey key in spec.Keys)
        {
            WriteText(hash, key.Outer.Alias);
            WriteText(hash, key.Outer.Column);
            WriteText(hash, key.InnerColumn);
        }

        WriteTree(hash, pending, spec.InnerFilter, spec.InnerResolver);
        WriteTree(hash, pending, spec.Residual?.Condition, spec.Residual?.RowNames);
    }

    private static void WriteTree(XxHash128 hash, Stack<NodeAst> pending, NodeAst? root, QueryRowNameResolver? types)
    {
        if (root is null)
        {
            WriteInt(hash, -1);
            return;
        }

        if (types is { HasExpressionTypes: false })
            types = null;

        pending.Push(root);

        while (pending.TryPop(out NodeAst? node))
        {
            int mask = 0;

            Visit(node.leftAst, 0);
            Visit(node.rightAst, 1);
            Visit(node.extendedOne, 2);
            Visit(node.extendedTwo, 3);
            Visit(node.extendedThree, 4);
            Visit(node.extendedFour, 5);
            Visit(node.extendedFive, 6);
            Visit(node.extendedSix, 7);
            Visit(node.extendedSeven, 8);

            ExpressionType recorded = default;

            if (types is not null
                && (node.nodeType == NodeType.ArrayLiteral
                    ? types.TryGetArrayElementType(node, out recorded)
                    : types.TryGetConditionalResultType(node, out recorded)))
                mask |= HasRecordedType;

            WriteInt(hash, (int)node.nodeType);
            WriteInt(hash, mask);
            WriteText(hash, node.yytext);

            if ((mask & HasRecordedType) != 0)
            {
                WriteInt(hash, (int)recorded.Type);
                WriteInt(hash, (int)recorded.ElementType);
                WriteInt(hash, recorded.IsStringLiteral ? 1 : 0);
            }

            void Visit(NodeAst? child, int slot)
            {
                if (child is null)
                    return;

                mask |= 1 << slot;
                pending.Push(child);
            }
        }
    }

    // The bytes have the order of this machine. The hash never leaves the process, so no other machine reads it.
    private static void WriteInt(XxHash128 hash, int value) =>
        hash.Append(MemoryMarshal.AsBytes(new ReadOnlySpan<int>(in value)));

    private static void WriteText(XxHash128 hash, string? text)
    {
        WriteInt(hash, text?.Length ?? -1);

        if (text is not null)
            hash.Append(MemoryMarshal.AsBytes(text.AsSpan()));
    }
}
