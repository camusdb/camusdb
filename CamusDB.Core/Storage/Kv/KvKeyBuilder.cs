/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Concurrent;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Util.ObjectIds;

namespace CamusDB.Core.Storage.Kv;

/// <summary>
/// Composes every KV key one table occupies, and holds the per-index metadata the composition needs.
///
/// <para>Key layout. Every key of one table starts with the <c>{dbId}:{tableId}</c> segment, so
/// databases are isolated in the shared keyspace. The <c>'|'</c> that follows it is Kahuna's
/// placement-group separator, and the last <c>'/'</c> is Kahuna's key-space separator:</para>
///
/// <code>
///   Primary rows:      {dbId}:{tableId}|r/{rowIdHex24}                         -> serialized row bytes
///   Unique index:      {dbId}:{tableId}|i:{indexId}/{encodedKey}               -> rowIdHex24 (UTF-8)
///   Non-unique index:  {dbId}:{tableId}|i:{indexId}/{encodedKey}{rowIdHex24}   -> rowIdHex24 (UTF-8)
///   Large value:       {dbId}:{tableId}|v/{rowIdHex24}{ordinalHex4}             -> stored cell bytes
/// </code>
///
/// <para>A large value is one variable cell a row stores out of line (see
/// <see cref="RowStorageForms"/>). Its key appends the cell's variable ordinal to the row id as
/// exactly four lowercase hex digits with no separator, so, like a non-unique index key, it holds a
/// single <c>'/'</c> and every large value of a table shares the key space
/// <c>{dbId}:{tableId}|v</c> and the table's placement group.</para>
///
/// <para>Kahuna scans, locks and range-registers a <b>key space</b>: the prefix before the last
/// <c>'/'</c> (<c>{dbId}:{tableId}|r</c>, <c>{dbId}:{tableId}|i:{indexId}</c>). Under hash routing
/// it places a key space by its <b>placement group</b>: the prefix before the first <c>'|'</c>, which
/// is <c>{dbId}:{tableId}</c> for every key space of one table. The rows and every index of a table
/// therefore land on the same partition, so a transaction that reads an index entry and writes the
/// row it points to stays on one partition and can take Kahuna's one-phase commit path. Without the
/// group separator each key space would hash independently, and almost every indexed point read on a
/// multi-partition cluster would land off the row's partition.</para>
///
/// <para>The rowId is appended to a non-unique key without a separator, so the last <c>'/'</c> of a
/// full key is always the one after <c>{indexId}</c>. The bucket prefix a scan uses and the key a
/// point write uses must resolve to the same key space, and that equality is what the missing
/// separator preserves. Do not add a slash to a key or a bucket prefix, and do not move the
/// <c>'|'</c>, without re-deriving both sides of it — see <see cref="KvTableStore"/> for the full
/// routing argument. Changing this layout is an on-disk format change; see
/// <c>docs/logical-dump-and-reimport.md</c>.</para>
///
/// <para>One instance addresses one <c>(database, table)</c> pair. A branch database's lineage holds
/// one builder per ancestor level, because an ancestor owns its own key namespace and a probe of an
/// inherited row must be composed there rather than in the branch.</para>
///
/// <para><b>Threading:</b> <see cref="RegisterIndexName"/> and <see cref="RegisterIndexDirections"/>
/// are called by the table-open path before any DML can reference the index, and never afterwards,
/// so the two metadata dictionaries are single-writer-then-read-only and need no synchronization.
/// The bucket-prefix cache is written on the read path and is concurrent.</para>
/// </summary>
internal sealed class KvKeyBuilder
{
    /// <summary>
    /// Kahuna's placement-group separator. The prefix before the first <c>'|'</c> of a key space is
    /// hashed for placement, so every key space of one table names the group <c>{dbId}:{tableId}</c>.
    /// </summary>
    internal const char GroupSeparator = '|';

    /// <summary><c>|r</c> — the suffix that turns a table prefix into its row key space.</summary>
    internal const string RowSpaceSuffix = "|r";

    /// <summary><c>|i:</c> — the infix between a table prefix and an index id in an index key space.</summary>
    internal const string IndexSpaceInfix = "|i:";

    /// <summary>
    /// <c>|tx</c> — the suffix that turns a placement group into the key space of the transaction
    /// session anchors composed by <see cref="SessionAnchorKeyOf"/>. It shares the group's
    /// partition and is never written to the store.
    /// </summary>
    internal const string SessionSpaceSuffix = "|tx";

    /// <summary><c>|v</c> — the suffix that turns a table prefix into its large-value key space.</summary>
    internal const string LargeValueSpaceSuffix = "|v";

    /// <summary>Width of the variable-ordinal suffix of a large-value key: four lowercase hex digits.</summary>
    internal const int LargeValueOrdinalHexLength = 4;

    // Caches "{dbId}:{tableId}|i:{indexId}" per index so the bucket prefix is interpolated once
    // instead of on every lock/scan. The index-id set is small and bounded by the table's schema.
    private readonly ConcurrentDictionary<string, string> indexBucketPrefixCache = new();

    // Maps each index KvId to its human-readable name for user-facing error messages.
    // Populated by TableOpener at open time; the KvId is the stable immutable id used in KV keys.
    private readonly Dictionary<string, string> indexIdToDisplayName = [];

    // Per-index KvId -> column sort directions. Only indexes with at least one descending column
    // are present; an absent entry means all-ascending (the encoder's fast path).
    private readonly Dictionary<string, OrderType[]> indexDirections = [];

    /// <summary>Immutable id of the database this builder addresses; the first key segment.</summary>
    internal string DbId { get; }

    /// <summary>
    /// User-facing database name, carried purely for diagnostics. It is never part of a KV key, so an
    /// empty value only degrades an error message.
    /// </summary>
    internal string DbName { get; }

    /// <summary>Immutable storage id of the table; the second key segment.</summary>
    internal string TableId { get; }

    /// <summary>User-facing table name, carried purely for diagnostics. Never part of a KV key.</summary>
    internal string TableName { get; }

    /// <summary>
    /// <c>{dbId}:{tableId}</c> — the segment every row and index key of this table starts with, and
    /// the placement group Kahuna hashes for every key space of this table.
    /// </summary>
    internal string TableKeyPrefix { get; }

    /// <summary>The table's SQL name for messages, or its key prefix when the builder has no name.</summary>
    internal string DisplayTableName => string.IsNullOrEmpty(TableName) ? TableKeyPrefix : TableName;

    /// <summary><c>{dbId}:{tableId}|r</c> — the bucket prefix (no trailing slash) for row scans and row range locks.</summary>
    internal string RowBucketPrefix { get; }

    /// <summary><c>{dbId}:{tableId}|r/</c> — prepended to a row-id hex to form a full row key.</summary>
    internal string RowKeyPrefix { get; }

    /// <summary><c>{dbId}:{tableId}|i:</c> — prepended to an index id to form an index key space.</summary>
    internal string IndexSpacePrefix { get; }

    /// <summary><c>{dbId}:{tableId}|v</c> — the bucket prefix (no trailing slash) of the table's large values.</summary>
    internal string LargeValueBucketPrefix { get; }

    /// <summary><c>{dbId}:{tableId}|v/</c> — prepended to a row-id hex and an ordinal to form a large-value key.</summary>
    internal string LargeValueKeyPrefix { get; }

    internal KvKeyBuilder(string dbId, string dbName, string tableId, string tableName)
    {
        DbId = dbId;
        DbName = dbName;
        TableId = tableId;
        TableName = tableName;
        TableKeyPrefix = $"{dbId}:{tableId}";
        RowBucketPrefix = RowSpaceOf(dbId, tableId);
        RowKeyPrefix = RowBucketPrefix + "/";
        IndexSpacePrefix = TableKeyPrefix + IndexSpaceInfix;
        LargeValueBucketPrefix = LargeValueSpaceOf(dbId, tableId);
        LargeValueKeyPrefix = LargeValueBucketPrefix + "/";
    }

    /// <summary>
    /// <c>{dbId}:{tableId}|</c> — the prefix that every row, large value and index key of a table starts with,
    /// from its row key space. The separator at the end keeps a table id from matching a longer one, and it makes
    /// the prefix resolve to one placement group.
    /// </summary>
    internal static string TableGroupPrefixOf(string rowKeySpace) => rowKeySpace[..(rowKeySpace.IndexOf(GroupSeparator) + 1)];

    /// <summary>
    /// <c>{dbId}:{tableId}|r</c> — the row key space of a table, for callers that address a table
    /// without opening it (the whole-database purge, orphan reclaim, tests). Identical to
    /// <see cref="RowBucketPrefix"/> on an instance for the same pair.
    /// </summary>
    internal static string RowSpaceOf(string dbId, string tableId) => string.Concat(dbId, ":", tableId, RowSpaceSuffix);

    /// <summary>The row key space of the table that <paramref name="bucket"/> belongs to. A row key space gives itself.</summary>
    /// <param name="bucket">A key space with a group separator, such as <c>{dbId}:{tableId}|i:{indexId}</c>.</param>
    internal static string RowSpaceOfBucket(string bucket) => bucket.EndsWith(RowSpaceSuffix, StringComparison.Ordinal)
        ? bucket
        : string.Concat(bucket.AsSpan(0, bucket.IndexOf(GroupSeparator)), RowSpaceSuffix);

    /// <summary>
    /// <c>{dbId}:{tableId}|i:{indexId}</c> — the key space of one index, for callers that address a
    /// table without opening it. Identical to <see cref="BuildIndexBucketPrefix"/> on an instance for
    /// the same pair.
    /// </summary>
    internal static string IndexSpaceOf(string dbId, string tableId, string indexId)
        => string.Concat(dbId, ":", tableId, IndexSpaceInfix, indexId);

    /// <summary>
    /// <c>{dbId}:{tableId}|v</c> — the large-value key space of a table, for callers that address a
    /// table without opening it (the keyspace purges). Identical to <see cref="LargeValueBucketPrefix"/>
    /// on an instance for the same pair.
    /// </summary>
    internal static string LargeValueSpaceOf(string dbId, string tableId) => string.Concat(dbId, ":", tableId, LargeValueSpaceSuffix);

    /// <summary>True for the key of a cell that is stored outside its row (<c>{dbId}:{tableId}|v/…</c>).</summary>
    internal static bool IsLargeValueKey(string key)
    {
        int separator = key.IndexOf(GroupSeparator);
        return separator >= 0 && key.AsSpan(separator).StartsWith(LargeValueSpaceSuffix + "/", StringComparison.Ordinal);
    }

    /// <summary>True when <paramref name="key"/> is a key of <paramref name="keySpace"/>, such as the key of a row and <c>{dbId}:{tableId}|r</c>.</summary>
    internal static bool IsInKeySpace(string key, string keySpace) =>
        key.Length > keySpace.Length && key[keySpace.Length] == '/' && key.StartsWith(keySpace, StringComparison.Ordinal);

    /// <summary>
    /// Splits a key space of a table into the placement group of the table and the id of the index. The id is empty for
    /// the rows and for the large values, and both parts are empty for a key space of another form.
    /// </summary>
    internal static void SplitKeySpace(string keySpace, out ReadOnlySpan<char> placementGroup, out ReadOnlySpan<char> indexId)
    {
        ReadOnlySpan<char> group = keySpace.AsSpan(0, Math.Max(keySpace.IndexOf(GroupSeparator), 0));
        ReadOnlySpan<char> segment = keySpace.AsSpan(group.Length);

        placementGroup = group;
        indexId = segment.StartsWith(IndexSpaceInfix, StringComparison.Ordinal) ? segment[IndexSpaceInfix.Length..] : [];
    }

    /// <summary>
    /// <c>{placementGroup}|tx/{sessionId}</c> — the Kahuna coordinator key that anchors a
    /// transaction's session to the partition of <paramref name="placementGroup"/>.
    ///
    /// <para>Kahuna places a transaction's coordinator session by hashing the coordinator key with
    /// the same placement rule as data keys: the key space is the prefix before the last <c>'/'</c>
    /// (<c>{group}|tx</c>) and the placement group is the prefix before the first <c>'|'</c>
    /// (<c>{group}</c>). A key composed here therefore lands on the same partition as every row and
    /// index key space of the table whose group it names, so the node that leads the table's data
    /// also owns the session: every operation registration and the commit itself stay local when
    /// the transaction executes on that leader. A plain GUID has no separators, is its own group, and
    /// hashes to a random partition — which is why the session anchor exists.</para>
    ///
    /// <para>The key is never stored as a KV entry and is never scanned; Kahuna treats it as an
    /// opaque routing string. <paramref name="sessionId"/> must be unique per transaction (the
    /// transaction's GUID), because the group prefix is shared by every transaction on the table.</para>
    /// </summary>
    internal static string SessionAnchorKeyOf(string placementGroup, string sessionId)
        => string.Concat(placementGroup, SessionSpaceSuffix, "/", sessionId);

    /// <summary>
    /// Registers the human-readable display name for an index KvId so that duplicate-key errors show
    /// the mutable index name (e.g., <c>robots.name_idx</c>) rather than the immutable KvId stored in
    /// KV keys.
    /// </summary>
    internal void RegisterIndexName(string indexId, string displayName) => indexIdToDisplayName[indexId] = displayName;

    /// <summary>
    /// Registers the per-column sort directions for an index KvId so that key encoding and index scans
    /// invert the ordinal order of descending columns. A null or all-ascending vector is not stored —
    /// <see cref="DirectionsOf"/> then returns null and the encoder takes its ascending fast path,
    /// keeping every existing index byte-identical.
    /// </summary>
    internal void RegisterIndexDirections(string indexId, OrderType[]? directions)
    {
        bool anyDescending = false;
        if (directions is not null)
            foreach (OrderType direction in directions)
                if (direction == OrderType.Descending) { anyDescending = true; break; }

        if (anyDescending)
            indexDirections[indexId] = directions!;
        else
            indexDirections.Remove(indexId);
    }

    /// <summary>Per-index sort directions, or null when the index is entirely ascending.</summary>
    internal OrderType[]? DirectionsOf(string indexId)
        => indexDirections.TryGetValue(indexId, out OrderType[]? directions) ? directions : null;

    /// <summary>
    /// The index's user-facing name, or the immutable KvId when no name was registered. Used by
    /// diagnostics that must name an index a user declared rather than an opaque id.
    /// </summary>
    internal string DisplayNameOf(string indexId)
        => indexIdToDisplayName.TryGetValue(indexId, out string? name) ? name : indexId;

    // Composes "{dbId}:{tableId}|r/{rowIdHex24}" directly into the new string's buffer — one
    // allocation, no separate rowId.ToString() temporary. The length is small and bounded
    // (compact db/table ids + 24 hex), so this is allocation-minimal on the per-row hot path.
    internal string BuildRowKey(ObjectIdValue rowId)
        => string.Create(RowKeyPrefix.Length + KvStoreConstants.RowIdHexLength, (RowKeyPrefix, rowId), static (span, state) =>
        {
            state.RowKeyPrefix.CopyTo(span);
            ObjectId.WriteHex(span[state.RowKeyPrefix.Length..], state.rowId.a, state.rowId.b, state.rowId.c);
        });

    /// <summary>
    /// <c>{dbId}:{tableId}|v/{rowIdHex24}{ordinalHex4}</c> — the key of one out-of-line cell. The row id
    /// and the ordinal are both fixed width, so the key needs no separator between them and keeps the
    /// single <c>'/'</c> that makes <c>{dbId}:{tableId}|v</c> its key space.
    /// </summary>
    internal string BuildLargeValueKey(ObjectIdValue rowId, int variableOrdinal)
    {
        if ((uint)variableOrdinal > RowStorageForms.MaxOutOfLineOrdinal)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInternalOperation, $"Variable ordinal {variableOrdinal} cannot address an out-of-line value");

        return string.Create(
            LargeValueKeyPrefix.Length + KvStoreConstants.RowIdHexLength + LargeValueOrdinalHexLength,
            (LargeValueKeyPrefix, rowId, variableOrdinal),
            static (span, state) =>
            {
                state.LargeValueKeyPrefix.CopyTo(span);
                int at = state.LargeValueKeyPrefix.Length;
                ObjectId.WriteHex(span[at..], state.rowId.a, state.rowId.b, state.rowId.c);
                at += KvStoreConstants.RowIdHexLength;
                state.variableOrdinal.TryFormat(span[at..], out _, "x4", System.Globalization.CultureInfo.InvariantCulture);
            });
    }

    // Returns "{dbId}:{tableId}|i:{indexId}" — the bucket prefix (no trailing slash) used for
    // LocateAndScanRange. It is the key space of every key "{dbId}:{tableId}|i:{indexId}/{...}", so
    // a scan and a point write resolve to the same partition. Cached per index id (see field).
    internal string BuildIndexBucketPrefix(string indexId)
        => indexBucketPrefixCache.TryGetValue(indexId, out string? cached)
            ? cached
            : indexBucketPrefixCache.GetOrAdd(indexId, static (id, prefix) => prefix + id, IndexSpacePrefix);

    // Composes "{bucket}/{encodedKey}" straight into the final string's buffer — one allocation, no
    // intermediate KeyEncoder.Encode(...) string interpolated into a second string. `bucket` is the
    // cached "{dbId}:{tableId}|i:{indexId}" prefix (== "{IndexSpacePrefix}{indexId}").
    internal string BuildUniqueIndexKey(string indexId, CompositeColumnValue key)
    {
        string bucket = BuildIndexBucketPrefix(indexId);
        OrderType[]? directions = DirectionsOf(indexId);
        int encodedLen = KeyEncoder.Measure(key, directions);
        return string.Create(bucket.Length + 1 + encodedLen, (bucket, key, directions), static (span, state) =>
        {
            state.bucket.CopyTo(span);
            span[state.bucket.Length] = '/';
            int pos = state.bucket.Length + 1;
            KeyEncoder.Write(span, ref pos, state.key, state.directions);
        });
    }

    /// <summary>
    /// <c>{bucket}/{encodedKey}</c>, or <c>{bucket}/{encodedKey}{sentinel}</c> with
    /// <paramref name="withSentinel"/>: one bound of an index range scan, composed straight into its
    /// final string. An index probe runs this twice per outer row, so the encoded key is never a
    /// string of its own that a concatenation then copies. The sentinel pushes a bound past every
    /// stored key that extends the encoded value (a row-id suffix, the remaining columns under a
    /// prefix bound); <c>KvIndexAccessor.ScanIndex</c> says when a bound needs it.
    /// </summary>
    internal string BuildIndexScanBound(string indexId, CompositeColumnValue key, bool withSentinel)
    {
        string bucket = BuildIndexBucketPrefix(indexId);
        OrderType[]? directions = DirectionsOf(indexId);
        int encodedLen = KeyEncoder.Measure(key, directions);
        int length = bucket.Length + 1 + encodedLen + (withSentinel ? 1 : 0);
        return string.Create(length, (bucket, key, directions, withSentinel), static (span, state) =>
        {
            state.bucket.CopyTo(span);
            span[state.bucket.Length] = '/';
            int pos = state.bucket.Length + 1;
            KeyEncoder.Write(span, ref pos, state.key, state.directions);
            if (state.withSentinel)
                span[pos] = KvStoreConstants.IndexKeySentinel;
        });
    }

    // Read-path variant: returns false when the key cannot be encoded (an invalid Id value that no
    // stored row can equal), so a point lookup treats it as a miss instead of throwing. Validation is
    // allocation-free and the key is composed by BuildUniqueIndexKey in a single string.Create — no
    // intermediate encoded-key string interpolated into a second string on the per-lookup hot path.
    internal bool TryBuildUniqueIndexKey(string indexId, CompositeColumnValue key, out string kvKey)
    {
        if (!KeyEncoder.CanEncode(key))
        {
            kvKey = string.Empty;
            return false;
        }

        kvKey = BuildUniqueIndexKey(indexId, key);
        return true;
    }

    // Non-unique: rowIdHex appended directly (no separator) so the last slash in the full
    // key is always the one after {indexId}, keeping the routing hash stable. Composed straight into
    // the final buffer — one allocation, no encoded-key string and no rowId.ToString() temporary.
    internal string BuildNonUniqueIndexKey(string indexId, CompositeColumnValue key, ObjectIdValue rowId)
    {
        string bucket = BuildIndexBucketPrefix(indexId);
        OrderType[]? directions = DirectionsOf(indexId);
        int encodedLen = KeyEncoder.Measure(key, directions);
        return string.Create(bucket.Length + 1 + encodedLen + KvStoreConstants.RowIdHexLength, (bucket, key, directions, rowId), static (span, state) =>
        {
            state.bucket.CopyTo(span);
            span[state.bucket.Length] = '/';
            int pos = state.bucket.Length + 1;
            KeyEncoder.Write(span, ref pos, state.key, state.directions);
            ObjectId.WriteHex(span[pos..], state.rowId.a, state.rowId.b, state.rowId.c);
        });
    }

    // Formats a human-readable "table.index" key name for duplicate-key errors.
    // Resolves the immutable KvId to the mutable display name via the table-open-time registry.
    internal string DuplicateKeyLabel(string indexId)
    {
        string display = DisplayNameOf(indexId);
        return string.IsNullOrEmpty(TableName) ? display : $"{TableName}.{display}";
    }

    // Extracts the index name from a full KV key ("{dbId}:{tableId}|i:{indexId}/{...}").
    // Falls back to the raw key on unexpected formats.
    internal string IndexNameFromKvKey(string kvKey)
    {
        if (!kvKey.StartsWith(IndexSpacePrefix, StringComparison.Ordinal))
            return kvKey;
        string tail = kvKey[IndexSpacePrefix.Length..];
        int slash = tail.IndexOf('/');
        string indexId = slash >= 0 ? tail[..slash] : tail;
        return DuplicateKeyLabel(indexId);
    }
}
