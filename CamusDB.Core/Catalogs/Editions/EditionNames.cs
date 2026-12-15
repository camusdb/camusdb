/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.Catalogs.Editions;

/// <summary>
/// The name rules of a schema edition, and the parse of the <c>database@edition</c> form with which a
/// request selects one.
///
/// <para>An edition name has the character rules of a database name: ASCII letters, digits and
/// underscore, at most <see cref="CamusDBOptions.MaxIdentifierLength"/> characters. A database name can
/// therefore never hold <see cref="Separator"/>, and a request name splits at its one <c>@</c> with no
/// doubt about which part is which. Names compare without regard to letter case, as relation names do.</para>
/// </summary>
internal static class EditionNames
{
    /// <summary>The character between the database name and the edition name of a request.</summary>
    internal const char Separator = '@';

    /// <summary>The comparer for edition names.</summary>
    internal static StringComparer Comparer => StringComparer.OrdinalIgnoreCase;

    /// <summary>
    /// The name of the implicit edition that every database starts with. It is reserved as an edition
    /// name, so a request can always select the schema as it was before the first migration.
    /// </summary>
    internal const string BaselineName = "base";

    /// <summary>
    /// The first character of the hidden catalog names that the edition lifecycle gives to a relation or a
    /// column. No SQL identifier can hold it, quoted or not, so no statement can name such an object.
    /// </summary>
    internal const char HiddenMark = '#';

    private const string RetiredPrefix = "#retired_";

    private const string MovingPrefix = "#moving_";

    private const string IntroducedPrefix = "#new_t";

    private const string NewEditionPrefix = "#next_";

    private const string RetiredColumnPrefix = "#retired_c";

    private const string IntroducedColumnPrefix = "#new_c";

    private const string ReplacementColumnPrefix = "#type_c";

    private const string RetiredIndexPrefix = "#retired_i";

    private const string ReplacementIndexPrefix = "#type_i";

    /// <summary>
    /// The catalog name of a relation that a migration dropped, or that a rollback is about to drop. The
    /// relation keeps its storage under this name until the completion or the rollback drops it. Unique,
    /// because it holds the immutable id; the letter keeps a sequence id apart from a relation id.
    /// </summary>
    internal static string RetiredName(EditionRelationKind kind, string id) => RetiredPrefix + KindLetter(kind) + id;

    /// <summary>
    /// A name that a rollback gives to a relation or a column before it gives back the previous name, so two
    /// objects that a migration swapped can take each other's names.
    /// </summary>
    internal static string MovingName(string id) => MovingPrefix + id;

    /// <summary>
    /// The name under which the view of a previous edition holds a table that the migration created. The
    /// previous edition cannot name the table, but a lookup by id finds it; see
    /// <see cref="EditionView"/>. The name exists in the view only, never in the shared schema.
    /// </summary>
    internal static string IntroducedName(string id) => IntroducedPrefix + id;

    /// <summary>
    /// The name under which the catalog of a request with no edition holds the new edition's object of a relation when
    /// the new edition's own name finds the object of the previous edition. No statement can name it. The body of a
    /// view of the new edition resolves to it; see <see cref="EditionView"/>. The name exists in the view only, never
    /// in the shared schema.
    /// </summary>
    internal static string NewEditionName(EditionRelationKind kind, string id) => NewEditionPrefix + KindLetter(kind) + id;

    /// <summary>
    /// The catalog name of a column that a migration dropped from a table that the previous edition also uses.
    /// The column keeps its values under this name until the completion drops it or the rollback renames it
    /// back. Unique in the table, because it holds the immutable column id.
    /// </summary>
    internal static string RetiredColumnName(string columnId) => RetiredColumnPrefix + columnId;

    /// <summary>True for a column name that <see cref="RetiredColumnName"/> made.</summary>
    internal static bool IsRetiredColumnName(string? name) => name is not null && name.StartsWith(RetiredColumnPrefix, StringComparison.Ordinal);

    /// <summary>
    /// The name under which the view of a previous edition holds a column that the migration added to a table
    /// of both editions. The name exists in the view only, never in the shared schema.
    /// </summary>
    internal static string IntroducedColumnName(string columnId) => IntroducedColumnPrefix + columnId;

    /// <summary>
    /// The name of the column that <c>ALTER COLUMN … TYPE</c> adds in an edition block, from the add until the
    /// block renames it to the name of the column it replaces. Unique in the table, because it holds the
    /// immutable id of the replaced column, and a column has one type change in a block.
    /// </summary>
    internal static string ReplacementColumnName(string replacedColumnId) => ReplacementColumnPrefix + replacedColumnId;

    /// <summary>
    /// The name of an index that <c>ALTER COLUMN … TYPE</c> in an edition block replaced with a copy over the new
    /// column. The previous edition still reads the index under its previous name until the completion drops it or
    /// the rollback renames it back. Unique in the table, because it holds the immutable index id.
    /// </summary>
    internal static string RetiredIndexName(string indexId) => RetiredIndexPrefix + indexId;

    /// <summary>True for an index name that <see cref="RetiredIndexName"/> made.</summary>
    internal static bool IsRetiredIndexName(string? name) => name is not null && name.StartsWith(RetiredIndexPrefix, StringComparison.Ordinal);

    /// <summary>
    /// The name of the copy of an index that <c>ALTER COLUMN … TYPE</c> builds in an edition block, from its build
    /// until the block renames it to the name of the index it replaces. Unique in the table, because it holds the
    /// immutable id of the replaced index. The rollback drops an index whose name in the previous edition is this
    /// name.
    /// </summary>
    internal static string ReplacementIndexName(string replacedIndexId) => ReplacementIndexPrefix + replacedIndexId;

    /// <summary>True for an index name that <see cref="ReplacementIndexName"/> made.</summary>
    internal static bool IsReplacementIndexName(string? name) => name is not null && name.StartsWith(ReplacementIndexPrefix, StringComparison.Ordinal);

    /// <summary>
    /// A column id that no column has, for a check that binds an expression to a column before the column exists.
    /// The hidden mark keeps it apart from every allocated id.
    /// </summary>
    internal const string HiddenPlaceholderId = "#pending";

    /// <summary>True for a name that <see cref="RetiredName"/> made.</summary>
    internal static bool IsRetiredName(string? name) => name is not null && name.StartsWith(RetiredPrefix, StringComparison.Ordinal);

    /// <summary>True for any hidden name of the edition lifecycle.</summary>
    internal static bool IsHidden(string? name) => name is { Length: > 0 } && name[0] == HiddenMark;

    private static char KindLetter(EditionRelationKind kind) => kind switch
    {
        EditionRelationKind.View => 'v',
        EditionRelationKind.Sequence => 's',
        _ => 't',
    };

    /// <summary>
    /// Refuses an edition name that is empty, too long, or holds a character other than an ASCII letter,
    /// a digit or an underscore.
    /// </summary>
    internal static void Validate(string? name, int maxLength)
    {
        if (string.IsNullOrEmpty(name))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "An edition name is required");

        if (maxLength > 0 && name.Length > maxLength)
            throw new CamusDBException(
                CamusDBErrorCodes.SchemaLimitExceeded,
                $"Edition name '{name}' is too long ({name.Length} > {maxLength})");

        if (!HasValidCharacters(name))
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"Edition name '{name}' has invalid characters: use ASCII letters, digits and underscore");
    }

    /// <summary>
    /// Splits a request database name into the base database name and the edition name. A name with no
    /// <see cref="Separator"/> gives the name itself and a null edition, with no allocation. A name with a
    /// separator must have a non-empty base name, exactly one separator, and a valid edition name;
    /// otherwise the request is refused with <see cref="CamusDBErrorCodes.InvalidInput"/>.
    /// </summary>
    /// <remarks>The base name is not validated here: the database lookup that follows refuses an unknown name.</remarks>
    internal static (string Database, string? Edition) Split(string requestName, int maxLength)
    {
        int at = requestName.IndexOf(Separator);
        if (at < 0)
            return (requestName, null);

        if (at == 0)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"'{requestName}' names no database before '{Separator}'; use <database>{Separator}<edition>");

        if (requestName.IndexOf(Separator, at + 1) >= 0)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"'{requestName}' holds more than one '{Separator}'; use <database>{Separator}<edition>");

        string edition = requestName[(at + 1)..];
        if (edition.Length == 0)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"'{requestName}' names no edition after '{Separator}'; use <database>{Separator}<edition>");

        Validate(edition, maxLength);
        return (requestName[..at], edition);
    }

    private static bool HasValidCharacters(string name)
    {
        foreach (char ch in name)
        {
            if (ch is (>= 'a' and <= 'z') or (>= 'A' and <= 'Z') or (>= '0' and <= '9') or '_')
                continue;

            return false;
        }

        return true;
    }
}
