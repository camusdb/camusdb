
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.Cache;

/// <summary>
/// The keys between two bounds that one read of an index asked the store for. A null bound is open. The bounds are the
/// ones of the store call, so a key that the read could return is inside them.
/// </summary>
internal readonly record struct KeyInterval(string? Start, bool StartInclusive, string? End, bool EndInclusive)
{
    /// <summary>The interval of a lookup of one key.</summary>
    internal static KeyInterval Of(string key) => new(key, true, key, true);
}
