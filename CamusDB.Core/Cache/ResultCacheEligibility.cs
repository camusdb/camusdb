/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.CommandsExecutor.Controllers.Functions;
using CamusDB.Core.SQLParser;

namespace CamusDB.Core.Cache;

/// <summary>
/// The part of the result-cache decision that needs the statement as the user wrote it, with its views
/// expanded.
///
/// <para>The bind runs each uncorrelated subquery and puts its value in the statement. After that, a
/// volatile call inside the subquery is gone and only its last value is left, and an
/// <c>AS OF SYSTEM TIME</c> clause is a snapshot like that of any other read. Both must therefore be found
/// before the bind.</para>
/// </summary>
internal static class ResultCacheEligibility
{
    /// <summary>
    /// The reason that no run of <paramref name="select"/> can use the result cache, or
    /// <see cref="QueryCacheBypassReason.None"/>. Call it before the bind, with the views expanded.
    /// </summary>
    internal static QueryCacheBypassReason BypassReasonOf(NodeAst select)
    {
        if (select.extendedSeven is not null)
            return QueryCacheBypassReason.AsOfSystemTime;

        return ScalarFunctionEvaluator.ContainsVolatileFunction(select)
            ? QueryCacheBypassReason.NonDeterministic
            : QueryCacheBypassReason.None;
    }
}
