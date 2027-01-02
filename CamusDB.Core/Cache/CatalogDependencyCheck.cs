
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Storage.Kv;

namespace CamusDB.Core.Cache;

/// <summary>
/// Compares a cache entry with the tables that the current statement opened. Every hit makes this check, strict or not.
///
/// <para><b>Tables.</b> A table must have the id, the schema version and the contents generation that the rows were read
/// with. The generation is compared because a refresh of a materialized view replaces the rows and changes neither the
/// id nor the version.</para>
///
/// <para><b>Indexes.</b> An entry that rests on the range of an index is evicted by a write to that index. A dropped
/// index receives no more writes, so a write would leave the entry in place, and a scan of the range finds nothing new.
/// No version records the drop: a change of the indexes leaves the schema version as it is. The index of the entry must
/// therefore be readable in the table that this statement opened. A drop takes the index through the states of
/// <see cref="SchemaElementState"/>, and each step waits for every node. An index that this node still reads received
/// every write that committed before the statement began. An index that is only written is not sufficient, because the
/// next step stops the writes on other nodes.</para>
///
/// <para><b>A late entry.</b> A schema change evicts the entries that exist. A statement that was already running stores
/// its entry after that, and only this check finds it.</para>
///
/// <para>The opened tables are the source, and never the catalog of the database, which another statement can change
/// while it is read.</para>
/// </summary>
internal static class CatalogDependencyCheck
{
    /// <summary>
    /// True when every table and index that <paramref name="deps"/> names is in <paramref name="tables"/> as the entry
    /// read it. A table that the statement did not open makes the entry invalid.
    /// </summary>
    internal static bool IsCurrent(QueryDependencySet deps, List<TableDescriptor> tables)
    {
        foreach ((string tableId, int schemaVersion, long contentsGeneration) in deps.SchemaDeps)
        {
            if (!HoldsVersion(tables, tableId, schemaVersion, contentsGeneration))
                return false;
        }

        foreach (string range in deps.RangeDeps)
        {
            if (!HoldsRange(tables, range))
                return false;
        }

        return true;
    }

    private static bool HoldsVersion(List<TableDescriptor> tables, string tableId, int schemaVersion, long contentsGeneration)
    {
        foreach (TableDescriptor table in tables)
        {
            if (table.Id == tableId)
                return table.Schema.Version == schemaVersion && table.Schema.ContentsGeneration == contentsGeneration;
        }

        return false;
    }

    private static bool HoldsRange(List<TableDescriptor> tables, string range)
    {
        KvKeyBuilder.SplitKeySpace(range, out ReadOnlySpan<char> group, out ReadOnlySpan<char> indexId);

        foreach (TableDescriptor table in tables)
        {
            if (!group.SequenceEqual(table.Store.PlacementGroup))
                continue;

            if (indexId.IsEmpty)
                return true;

            foreach (TableIndexSchema index in table.AllIndexes.Values)
            {
                if (indexId.SequenceEqual(index.KvId))
                    return SchemaElementStateRules.IsReadableIndex(table.Schema, index);
            }

            return false;
        }

        return false;
    }
}
