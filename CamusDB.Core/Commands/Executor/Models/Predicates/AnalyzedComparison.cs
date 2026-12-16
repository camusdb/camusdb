
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.SQLParser;

namespace CamusDB.Core.CommandsExecutor.Models.Predicates;

/// <summary>
/// A column-vs-constant comparison extracted from an ANDed WHERE conjunct.
///
/// <para><c>col IS NULL</c> is one too, with the operator <see cref="IsNullOperator"/> and a NULL
/// constant (<see cref="IsNullTest"/>): an ordered index holds its NULL keys together, so the test seeks
/// like an equality. It has an operator of its own because <c>col = NULL</c> is UNKNOWN and matches no
/// row, so a reader that handles <c>=</c> must not receive a NULL test by accident.</para>
/// </summary>
public sealed class AnalyzedComparison
{
    /// <summary>The <see cref="Operator"/> of <c>col IS NULL</c>. No user input spells it.</summary>
    public const string IsNullOperator = "is null";

    public string ColumnName { get; }

    public string Operator { get; }

    public ColumnValue Constant { get; }

    /// <summary>True for <c>col IS NULL</c>, whose <see cref="Constant"/> is NULL.</summary>
    public bool IsNullTest => Operator == IsNullOperator;

    /// <summary>Original AND conjunct this comparison came from.</summary>
    public NodeAst Conjunct { get; }

    public AnalyzedComparison(string columnName, string op, ColumnValue constant, NodeAst conjunct)
    {
        ColumnName = columnName;
        Operator = op;
        Constant = constant;
        Conjunct = conjunct;
    }
}
