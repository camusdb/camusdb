/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.IO.Hashing;
using System.Runtime.InteropServices;
using CamusDB.Core.SQLParser;

namespace CamusDB.Core.Cache;

/// <summary>
/// A 128-bit hash of the whole tree of one statement: each literal, name, clause and subquery. The shape id leaves
/// the literals out on purpose, because the plan cache and the statement statistics put such statements together. A
/// result cache must keep them apart.
///
/// <para><b>Hash the tree before the bind.</b> The bind replaces an uncorrelated subquery with its value, a correlated
/// one with a marker, and moves a semi join out of the <c>WHERE</c>. The tree with its views expanded still has all of
/// them. What the bind adds, such as the result type of a <c>CASE</c>, follows from the tree and the schema versions,
/// which the key holds too.</para>
///
/// <para><b>Unique encoding.</b> Each node is written before its children, with its type, a mask of the
/// child slots it uses, and its text with a length. Two different statements therefore never give the same bytes. The
/// walk uses an explicit stack: an <c>IN</c> list is as deep as it is long, and a recursive walk would end the
/// process.</para>
/// </summary>
internal static class StatementValueHash
{
    /// <summary>Hashes <paramref name="tree"/>.</summary>
    internal static UInt128 Compute(NodeAst tree)
    {
        XxHash128 hash = new();
        Stack<NodeAst> pending = new();
        pending.Push(tree);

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

            WriteInt(hash, (int)node.nodeType);
            WriteInt(hash, mask);
            WriteText(hash, node.yytext);

            void Visit(NodeAst? child, int slot)
            {
                if (child is null)
                    return;

                mask |= 1 << slot;
                pending.Push(child);
            }
        }

        return hash.GetCurrentHashAsUInt128();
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
