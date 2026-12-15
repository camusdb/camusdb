/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.Statistics;

/// <summary>
/// Counts the distinct values of one column, or of one composite key prefix, in bounded memory.
/// The count is exact while it is at most <c>exactLimit</c>. Past that, the values move into a
/// <see cref="HyperLogLog"/> sketch and the count becomes an estimate.
///
/// <para>The limit applies to the distinct values and not to the rows. A column with few values, such
/// as a status, therefore keeps its exact count on a table of any size.</para>
///
/// <para>The sketch holds the hash of each value it saw, and a repeated value does not change it. So
/// the sketch that starts from the set has the state it would have after the whole stream.</para>
///
/// Not thread-safe: one counter is owned by a single collecting scan.
/// </summary>
internal sealed class DistinctCounter
{
    /// <summary>16,384 registers of one byte, for a standard error of 0.8 percent.</summary>
    private const int SketchPrecision = 14;

    private readonly int exactLimit;

    private HashSet<string>? exact = new(StringComparer.Ordinal);

    private HyperLogLog? sketch;

    private long added;

    /// <param name="exactLimit">The most distinct values to hold; 0 or less holds all of them.</param>
    public DistinctCounter(int exactLimit)
    {
        this.exactLimit = exactLimit;
    }

    /// <summary>Adds one value by its canonical string form.</summary>
    public void Add(string value)
    {
        added++;

        if (exact is null)
        {
            sketch!.Add(value);
            return;
        }

        exact.Add(value);

        if (exactLimit <= 0 || exact.Count <= exactLimit)
            return;

        sketch = new(SketchPrecision);
        foreach (string seen in exact)
            sketch.Add(seen);

        exact = null;
    }

    /// <summary>
    /// The distinct values seen. An estimate is kept between the two known bounds: more than the exact
    /// limit, and at most the number of values added.
    /// </summary>
    public long Count => exact?.Count ?? Math.Clamp(sketch!.Estimate(), exactLimit + 1L, added);
}
