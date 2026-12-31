
/**
 * This file is part of CamusDB  
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Kommander.Time;

namespace CamusDB.App.Models;

public sealed class ExecuteNonSQLQueryResponse
{
    public string Status { get; set; }

    public int Rows { get; set; }

    public string? Code { get; set; }

    public string? Message { get; set; }

    /// <summary>
    /// Set when the statement succeeded but the caller should look twice — today, a time-travel copy
    /// that read no rows, which may mean the snapshot is older than the source's current contents. Null
    /// otherwise. Carried in the response because a client cannot see the server's log.
    /// </summary>
    public string? Warning { get; set; }

    public HLCTimestamp? CausalToken { get; set; }

    /// <summary>
    /// Total server-side processing time for this request in milliseconds — measured from the
    /// moment the controller began handling it (request-body parse, SQL parse, execution, and
    /// commit) until the response was built. Excludes network transit and client time, so a large
    /// gap between this and the client's observed latency isolates network/connection overhead.
    /// </summary>
    public double? ServerTimeMs { get; set; }

    /// <summary>
    /// Advisory routing metadata. Present only when the request negotiated it
    /// (<c>routingAcceptVersion = 1</c>) and the statement produced advice; omitted from the JSON
    /// otherwise so pre-routing clients see their exact response shape.
    /// </summary>
    [System.Text.Json.Serialization.JsonIgnore(Condition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull)]
    public SqlRoutingMetadataDto? Routing { get; set; }

    /// <summary>
    /// The output columns of an INSERT, UPDATE or DELETE with a RETURNING list, in RETURNING-list order. Omitted from the
    /// JSON for a statement without RETURNING and for a request that set
    /// <c>discardReturningRows</c>, so a client that never uses RETURNING sees its exact response
    /// shape. Present with an empty <see cref="ReturningRows"/> when the statement wrote no rows.
    /// </summary>
    [System.Text.Json.Serialization.JsonIgnore(Condition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull)]
    public List<ColumnSchemaDto>? Columns { get; set; }

    /// <summary>
    /// The RETURNING rows, positional against <see cref="Columns"/> — the same encoding
    /// <see cref="ExecuteSQLQueryResponse.Rows"/> uses, so one decoder reads both. Present exactly
    /// when <see cref="Columns"/> is. <see cref="Rows"/> (the affected-row count) equals its count.
    /// </summary>
    [System.Text.Json.Serialization.JsonIgnore(Condition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull)]
    public PositionalRowSet? ReturningRows { get; set; }

    public ExecuteNonSQLQueryResponse(string status, int rows)
    {
        Status = status;
        Rows = rows;
    }

    public ExecuteNonSQLQueryResponse(string status, string code, string message)
    {
        Status = status;
        Code = code;
        Message = message;
    }
}
