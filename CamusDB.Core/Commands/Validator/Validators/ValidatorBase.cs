
/**
 * This file is part of CamusDB  
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Controllers.Functions;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Storage.Kv;

namespace CamusDB.Core.CommandsValidator.Validators;

internal abstract class ValidatorBase
{
    /// <summary>
    /// Configuration of the engine whose commands this validates. Limits such as the identifier
    /// length and per-table column ceiling are operator-settable, so a validator must enforce the
    /// limits of the engine it belongs to rather than a process-wide value.
    /// </summary>
    protected readonly CamusDBOptions Options;

    protected ValidatorBase(CamusDBOptions options) => Options = options;

    /// <summary>
    /// Validates a user-facing identifier (database, table, column, or index name):
    /// must be non-empty, within <see cref="CamusDB.Core.CamusDBOptions.MaxIdentifierLength"/>,
    /// and composed only of alphanumeric characters and underscores.
    /// </summary>
    protected void ValidateIdentifier(string name, string kind)
    {
        if (string.IsNullOrWhiteSpace(name))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, $"{kind} name is required");

        int maxLen = Options.MaxIdentifierLength;
        if (maxLen > 0 && name.Length > maxLen)
            throw new CamusDBException(
                CamusDBErrorCodes.SchemaLimitExceeded,
                $"{kind} name '{name}' is too long ({name.Length} > {maxLen})");

        if (!HasValidCharacters(name))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, $"{kind} name has invalid characters");
    }

    /// <summary>
    /// Refuses an index key that names one column more than once, in any letter case. A repeated column
    /// writes a second copy of the same value into every index entry and adds no order and no uniqueness,
    /// so the statement most likely has a wrong column name. Shared by the inline keys of CREATE TABLE and
    /// by CREATE INDEX, ALTER TABLE ADD INDEX and ADD PRIMARY KEY, from SQL or from the HTTP API.
    /// <para>
    /// An expression key part is skipped, because its text is bound to the table later. The check runs on
    /// the statement only: an index that an earlier version stored with a repeated column stays readable,
    /// writable and droppable.
    /// </para>
    /// </summary>
    protected static void ValidateNoRepeatedKeyColumn(ColumnIndexInfo[] columns, string? indexName, bool primaryKey)
    {
        if (columns.Length < 2)
            return;

        HashSet<string> seen = new(columns.Length, StringComparer.OrdinalIgnoreCase);

        foreach (ColumnIndexInfo column in columns)
        {
            if (column.IsExpression || seen.Add(column.Name))
                continue;

            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                primaryKey
                    ? $"Primary key names column '{column.Name}' more than once"
                    : $"Index '{indexName}' names column '{column.Name}' more than once");
        }
    }

    /// <summary>
    /// Checks one declared foreign key: its shape, then whether CamusDB supports each clause. Shared by
    /// every ticket that can carry one — CREATE TABLE and ALTER TABLE ADD FOREIGN KEY, from SQL or from
    /// the HTTP API — so a clause is refused the same way wherever it was written.
    /// </summary>
    /// <remarks>
    /// Only the statement itself is checked here. Whether the parent exists, whether its columns carry a
    /// unique index and whether the types match depend on the schema, and are checked when the DDL
    /// resolves the constraint and again when the schema change is applied.
    /// </remarks>
    protected static void ValidateForeignKey(ForeignKeyInfo foreignKey)
    {
        if (string.IsNullOrWhiteSpace(foreignKey.Name) || !HasValidCharacters(foreignKey.Name))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, $"Foreign key name '{foreignKey.Name}' is not valid");

        if (foreignKey.Columns.Length == 0)
            throw new CamusDBException(CamusDBErrorCodes.InvalidForeignKeyDefinition, $"Foreign key '{foreignKey.Name}' names no referencing column");

        if (string.IsNullOrWhiteSpace(foreignKey.ReferencedTable))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, $"Foreign key '{foreignKey.Name}' names no referenced table");

        // A table name cannot hold a dot, so a dot means a qualified name: a table in another
        // database, or in the parent of a branch. A reference stays inside one database.
        if (foreignKey.ReferencedTable.Contains('.'))
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidForeignKeyDefinition,
                $"Foreign key '{foreignKey.Name}' references '{foreignKey.ReferencedTable}': a foreign key can reference a table in its own database only");

        if (foreignKey.ReferencedColumns.Length > 0 && foreignKey.ReferencedColumns.Length != foreignKey.Columns.Length)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidForeignKeyDefinition,
                $"Foreign key '{foreignKey.Name}' names {foreignKey.Columns.Length} referencing column(s) but {foreignKey.ReferencedColumns.Length} referenced column(s)");

        foreignKey.RequireSupported();
    }

    /// <summary>
    /// Enforces <see cref="CamusDB.Core.CamusDBConstants.MaxCommentLength"/> on one comment.
    ///
    /// <para>Shared rather than inlined because comments arrive through several unrelated tickets —
    /// <c>COMMENT ON</c>, inline <c>CREATE TABLE</c> (table, column, and index positions), and
    /// <c>ALTER TABLE … ADD COLUMN</c> — and they all end up in the same replicated schema-log entry
    /// and KV checkpoint. A bound enforced on only one of those entry points does not bound anything;
    /// every comment-bearing field on every comment-bearing ticket must call this.</para>
    ///
    /// <para><paramref name="comment"/> may be null (no comment, or a removal); only a present value
    /// is measured. <paramref name="subject"/> names the object, such as <c>Table 'users'</c>, and
    /// starts the error message.</para>
    ///
    /// <para>Internal so the <c>COMMENT ON</c> paths that build no ticket (view, sequence) use the same
    /// bound and the same message.</para>
    /// </summary>
    internal static void ValidateCommentLength(string? comment, string subject)
    {
        if (comment is null)
            return;

        int maxLen = CamusDB.Core.CamusDBConstants.MaxCommentLength;
        if (comment.Length > maxLen)
            throw new CamusDBException(
                CamusDBErrorCodes.CommentTooLong,
                $"{subject} comment is {comment.Length} characters, exceeding the maximum of {maxLen}");
    }

    /// <summary>
    /// Rejects a declared <c>MaxLength</c> that is not a positive number on a String or Bytes column.
    ///
    /// <para>The SQL grammar path already refuses <c>string(0)</c> / <c>bytes(0)</c> while it builds the
    /// ticket, but the HTTP/gRPC path copies <c>MaxLength</c> straight into <see cref="ColumnInfo"/>.
    /// Without this check a non-positive size reaches the replicated schema, where it makes every
    /// non-empty value too long, and <c>SHOW CREATE TABLE</c> renders it as <c>BYTES(0)</c> — DDL that
    /// the parser then refuses, so a dump of the table cannot be restored. Checking the ticket covers
    /// both entry points.</para>
    ///
    /// <para><c>MaxLength</c> on any other type is ignored by enforcement and by rendering, so it is
    /// not checked here.</para>
    /// </summary>
    protected static void ValidateColumnMaxLength(ColumnInfo column, string subject)
    {
        if (column.MaxLength is not int maxLength)
            return;

        if (column.Type is not (ColumnType.String or ColumnType.Bytes))
            return;

        if (maxLength <= 0)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"{subject} has an invalid maximum length {maxLength}: it must be a positive integer");
    }

    /// <summary>
    /// Rejects a declared integer width that the schema cannot hold, or one on a column that holds no
    /// integers. The SQL grammar and the HTTP type names give only the valid widths, but the ticket is
    /// also built from a forwarded request, and a bad width in the replicated schema would make every
    /// write to the column fail or render as DDL that the parser refuses.
    /// </summary>
    protected static void ValidateColumnIntegerBits(ColumnInfo column, string subject)
    {
        if (column.IntegerBits is not int bits)
            return;

        bool holdsIntegers = column.Type == ColumnType.Integer64
            || (column.Type == ColumnType.Array && column.ArrayElementType == ColumnType.Integer64);

        if (!holdsIntegers || !IntegerWidth.IsValid(bits))
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"{subject} has an invalid integer width {bits}: it must be 16 or 32, on an integer column");
    }


    /// <summary>
    /// Refuses an array column whose element type the row codec cannot store, or that has none. Each
    /// write of a non-NULL value to such a column would fail, so the column is refused when it is
    /// declared. The SQL path refuses <c>array(numeric)</c> and <c>array(jsonb)</c> while it parses the
    /// type. The HTTP and gRPC paths fill <see cref="ColumnInfo.ArrayElementType"/> from the request with
    /// any <see cref="ColumnType"/>, and this check is the one that covers them. The list of storable
    /// element types is <see cref="CompiledRowCodec.IsStorableArrayElementType"/>.
    /// </summary>
    protected static void ValidateColumnArrayElementType(ColumnInfo column, string subject)
    {
        if (column.Type != ColumnType.Array)
            return;

        switch (column.ArrayElementType)
        {
            case null or ColumnType.Null:
                throw new CamusDBException(CamusDBErrorCodes.InvalidInput, $"{subject} is an array and has no element type");

            case ColumnType.Array:
                throw new CamusDBException(CamusDBErrorCodes.InvalidInput,
                    $"{subject} is a nested array; an array element must be a scalar type");

            case { } element when !CompiledRowCodec.IsStorableArrayElementType(element):
                throw new CamusDBException(CamusDBErrorCodes.FeatureNotSupported,
                    $"{subject} has element type {element}; array({element.ToString().ToLowerInvariant()}) is not supported");
        }
    }

    /// <summary>
    /// Validates a column's constant <c>DEFAULT</c> against the column it belongs to: the value must
    /// be convertible to the column's type, and a String/Bytes default must respect the same length
    /// bound a row value would.
    ///
    /// <para>The type rule is the rule of an <c>INSERT</c>. The insert path converts a default with
    /// <see cref="CastScalarFunctions.CoerceToColumnType(ColumnValue, TableColumnSchema)"/> and
    /// <see cref="Storage.Kv.RowSlotAdapter"/> refuses any value whose type is still not the column
    /// type. The conversion passes a value through when no implicit conversion applies, so this
    /// method compares the type after the conversion. Without that comparison an <c>INT64</c> column
    /// accepted <c>DEFAULT ('abc')</c> and every <c>INSERT</c> that used the default failed. An array
    /// default converts element by element to the column's element type, as an inserted array
    /// does.</para>
    ///
    /// <para>This runs at the <em>ticket</em> layer on purpose. The SQL path coerces the default while
    /// building the ticket, but the HTTP/gRPC path copies <c>DefaultValue</c> straight into
    /// <see cref="ColumnInfo"/>, so nothing checked its type or size before it was persisted into the
    /// table schema, replicated through the schema log, and written into every checkpoint. A bound
    /// enforced only on the SQL path bounds nothing; validating the ticket covers both entry
    /// points.</para>
    ///
    /// <para>The length bound deliberately matches <c>RowInserter.EnforceLengthBound</c> — a default
    /// that a plain <c>INSERT</c> of the same value would reject must not become storable by being
    /// declared as a default instead. The same applies to a declared integer width.</para>
    /// </summary>
    protected static void ValidateColumnDefault(ColumnInfo column, string subject)
    {
        ColumnValue? defaultValue = column.Default;

        if (defaultValue is null || defaultValue.Type == ColumnType.Null)
            return;

        ColumnValue coerced;

        try
        {
            coerced = CastScalarFunctions.CoerceToColumnType(defaultValue, column.Type, column.ArrayElementType);
        }
        catch (CamusDBException)
        {
            throw DefaultNotConvertible(column, defaultValue, subject);
        }

        if (coerced.Type != column.Type)
            throw DefaultNotConvertible(column, defaultValue, subject);

        if (column.IntegerBits is int bits && IntegerWidth.IsValid(bits))
            IntegerWidth.EnforceOnColumn(bits, coerced, column.Name);

        if (column.Type == ColumnType.String)
        {
            int max = column.MaxLength ?? CamusDBConstants.DefaultStringMaxLength;
            int length = TextCodePoints.LengthForLimit(coerced.StrValue ?? "", max);

            if (length > max)
                throw new CamusDBException(
                    CamusDBErrorCodes.ValueTooLong,
                    $"{subject} has a DEFAULT that is too long (max {max}, got {length})");
        }
        else if (column.Type == ColumnType.Bytes)
        {
            int max = column.MaxLength ?? CamusDBConstants.DefaultBytesMaxLength;
            int length = (coerced.BytesValue ?? []).Length;

            if (length > max)
                throw new CamusDBException(
                    CamusDBErrorCodes.ValueTooLong,
                    $"{subject} has a DEFAULT that is too long (max {max}, got {length})");
        }
    }

    /// <summary>
    /// The error for a default that the column type cannot hold. An array type is named with its
    /// element type, as in the error of an <c>INSERT</c>, because two array types differ only there.
    /// </summary>
    private static CamusDBException DefaultNotConvertible(ColumnInfo column, ColumnValue defaultValue, string subject)
    {
        string from = defaultValue.Type == ColumnType.Array ? $"ARRAY<{defaultValue.ArrayElementType}>" : defaultValue.Type.ToString();
        string to = column.Type == ColumnType.Array ? $"ARRAY<{column.ArrayElementType}>" : column.Type.ToString();

        return new CamusDBException(
            CamusDBErrorCodes.InvalidInput,
            $"{subject} has a DEFAULT of type {from}, which cannot be converted to the column type {to}");
    }

    protected static bool HasValidCharacters(string name)
    {
        for (int i = 0; i < name.Length; i++)
        {
            char ch = name[i];

            if (ch >= 'a' && ch <= 'z')
                continue;

            if (ch >= 'A' && ch <= 'Z')
                continue;

            if (ch >= '0' && ch <= '9')
                continue;

            if (ch == '_')
                continue;

            return false;
        }

        return true;
    }

    protected static bool IsReservedName(string name)
    {
        return name == "_id";
    }

    /// <summary>
    /// Refuses a relation name that would shadow the reference a stored view body uses to name a
    /// relation by its immutable id.
    /// </summary>
    /// <remarks>
    /// Relation names only — tables, views and materialized views share one namespace with those
    /// references. Users, databases, columns and indexes are deliberately left alone: none of them
    /// can be named in a FROM clause, so none of them can shadow anything.
    /// </remarks>
    protected static void ValidateNotReservedRelationName(string name, string kind)
    {
        if (!Catalogs.Models.StoredRelationRef.IsReservedRelationName(name))
            return;

        throw new CamusDBException(
            CamusDBErrorCodes.InvalidInput,
            $"{kind} name '{name}' starts with '{Catalogs.Models.StoredRelationRef.Prefix}', which is " +
            "reserved: stored view definitions use it to refer to a relation by its immutable id");
    }

    /// <summary>
    /// Refuses a column name that would shadow the reference a stored view body uses to name a
    /// column by its immutable id. The column-position counterpart of
    /// <see cref="ValidateNotReservedRelationName"/>.
    /// </summary>
    protected static void ValidateNotReservedColumnName(string name, string kind)
    {
        if (!Catalogs.Models.StoredColumnRef.IsReservedColumnName(name))
            return;

        throw new CamusDBException(
            CamusDBErrorCodes.InvalidInput,
            $"{kind} name '{name}' starts with '{Catalogs.Models.StoredColumnRef.Prefix}', which is " +
            "reserved: stored view definitions use it to refer to a column by its immutable id");
    }
}

