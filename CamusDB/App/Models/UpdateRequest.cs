
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.CommandsExecutor.Models;
using Kommander.Time;

namespace CamusDB.App.Models;

public sealed class UpdateRequest
{
    public long TxnIdPT { get; set; }

    public uint TxnIdCounter { get; set; }

    public string? DatabaseName { get; set; }

    public string? TableName { get; set; }

    [System.Text.Json.Serialization.JsonConverter(typeof(ColumnValueMapConverter))]
    public Dictionary<string, ColumnValue>? Values { get; set; }

    public List<QueryRequestFilter?>? Filters { get; set; }

    public HLCTimestamp? CausalToken { get; set; }
}
