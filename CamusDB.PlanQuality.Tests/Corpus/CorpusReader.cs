/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Globalization;
using System.Text;

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;

namespace CamusDB.PlanQuality.Tests.Corpus;

/// <summary>One query of a corpus: a stable id, its tags, and the SQL text.</summary>
/// <param name="Id">The key of the query in the baseline. Renaming a query is a removal plus an addition.</param>
/// <param name="Tags">The shape tags. The report groups regressions by them; they do not change how the query runs.</param>
/// <param name="Sql">The statement, without a trailing semicolon.</param>
/// <param name="Source">The file and line of the query, for error messages.</param>
/// <param name="Parameters">The values of the placeholders in <paramref name="Sql"/>, or null when it has none.</param>
internal sealed record CorpusQuery(
    string Id, IReadOnlyList<string> Tags, string Sql, string Source, Dictionary<string, ColumnValue>? Parameters = null);

/// <summary>
/// Reads a corpus from <c>.sql</c> files. A file holds any number of queries, and each one starts
/// with a header:
/// <code>
/// -- query: join-star-orders-5
/// -- tags: join, join:star, tables:5
/// SELECT ...;
/// </code>
/// A query with placeholders gives their values on one or more lines of the form
/// <c>-- params: @status = 'pending', @day = 200</c>. A quoted value is a string without a comma, a whole
/// number is an <c>int64</c>, and a number with a decimal point is a <c>float64</c>.
/// Other lines that start with <c>--</c> are comments. An id must be unique in the corpus, and a
/// query must have at least one tag, so the report can group it. Files are read in ordinal name
/// order, so the corpus has the same order on every machine.
/// </summary>
internal static class CorpusReader
{
    private const string QueryHeader = "-- query:";

    private const string TagsHeader = "-- tags:";

    private const string ParametersHeader = "-- params:";

    public static List<CorpusQuery> ReadDirectory(string directory)
    {
        if (!Directory.Exists(directory))
            throw new DirectoryNotFoundException($"corpus directory not found: {directory}");

        List<CorpusQuery> queries = new();
        foreach (string file in Directory.GetFiles(directory, "*.sql").OrderBy(f => f, StringComparer.Ordinal))
            queries.AddRange(Parse(File.ReadAllText(file), Path.GetFileName(file)));

        HashSet<string> ids = new(StringComparer.Ordinal);
        foreach (CorpusQuery query in queries)
        {
            if (!ids.Add(query.Id))
                throw new InvalidDataException($"duplicate query id '{query.Id}' at {query.Source}");
        }

        return queries;
    }

    public static List<CorpusQuery> Parse(string text, string fileName)
    {
        List<CorpusQuery> queries = new();
        string[] lines = text.Replace("\r\n", "\n", StringComparison.Ordinal).Split('\n');

        string? id = null;
        List<string> tags = new();
        Dictionary<string, ColumnValue> parameters = new(StringComparer.Ordinal);
        StringBuilder sql = new();
        int startLine = 0;

        void Flush()
        {
            if (id is null)
            {
                if (sql.ToString().Trim().Length > 0)
                    throw new InvalidDataException($"{fileName}: SQL before the first '{QueryHeader}' header");
                return;
            }

            string statement = sql.ToString().Trim().TrimEnd(';').Trim();
            string source = $"{fileName}:{startLine}";

            if (statement.Length == 0)
                throw new InvalidDataException($"query '{id}' at {source} has no SQL");
            if (tags.Count == 0)
                throw new InvalidDataException($"query '{id}' at {source} has no '{TagsHeader}' line");

            queries.Add(new CorpusQuery(id, tags.ToArray(), statement, source, parameters.Count > 0 ? parameters : null));
        }

        for (int i = 0; i < lines.Length; i++)
        {
            string trimmed = lines[i].Trim();

            if (trimmed.StartsWith(QueryHeader, StringComparison.Ordinal))
            {
                Flush();
                id = trimmed[QueryHeader.Length..].Trim();
                if (id.Length == 0)
                    throw new InvalidDataException($"{fileName}:{i + 1}: empty query id");
                tags = new();
                parameters = new(StringComparer.Ordinal);
                sql.Clear();
                startLine = i + 1;
                continue;
            }

            if (trimmed.StartsWith(TagsHeader, StringComparison.Ordinal))
            {
                foreach (string tag in trimmed[TagsHeader.Length..].Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
                    tags.Add(tag);
                continue;
            }

            if (trimmed.StartsWith(ParametersHeader, StringComparison.Ordinal))
            {
                foreach (string parameter in trimmed[ParametersHeader.Length..].Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
                {
                    int equals = parameter.IndexOf('=', StringComparison.Ordinal);
                    string name = equals > 0 ? parameter[..equals].Trim() : "";
                    if (!name.StartsWith('@') || ParseValue(parameter[(equals + 1)..].Trim()) is not { } value || !parameters.TryAdd(name, value))
                        throw new InvalidDataException($"{fileName}:{i + 1}: malformed parameter '{parameter}'");
                }
                continue;
            }

            if (trimmed.StartsWith("--", StringComparison.Ordinal))
                continue;

            sql.Append(lines[i]).Append('\n');
        }

        Flush();
        return queries;
    }

    private static ColumnValue? ParseValue(string text)
    {
        if (text.Length >= 2 && text[0] == '\'' && text[^1] == '\'')
            return new ColumnValue(ColumnType.String, text[1..^1]);

        if (long.TryParse(text, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out long whole))
            return new ColumnValue(ColumnType.Integer64, whole);

        return double.TryParse(text, NumberStyles.Float, CultureInfo.InvariantCulture, out double number)
            ? new ColumnValue(ColumnType.Float64, number)
            : null;
    }
}
