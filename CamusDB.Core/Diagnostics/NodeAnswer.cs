/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.Diagnostics;

/// <summary>
/// What one cluster member answered to a question that has one value per node. Exactly one of
/// <paramref name="Value"/> and <paramref name="Error"/> is set. A member that did not answer keeps its
/// entry, so a reader sees a gap and never mistakes it for a zero.
/// </summary>
/// <param name="Node">
/// The member's Raft endpoint as the asking node knows it. It is never taken from the answer, so it
/// matches the membership roster.
/// </param>
/// <param name="Value">The answer, or null when the member did not give one.</param>
/// <param name="Error">Why there is no answer, or null.</param>
public sealed record NodeAnswer<T>(string Node, T? Value, string? Error) where T : class;
