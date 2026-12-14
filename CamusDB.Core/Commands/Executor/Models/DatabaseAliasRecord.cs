
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Kommander.Time;

namespace CamusDB.Core.CommandsExecutor.Models;

/// <summary>
/// A former name of a database that still resolves to it. <c>RENAME DATABASE … WITH (ALIAS = true)</c> writes
/// one in the same KV transaction that moves the name entry, so a client that still sends the old name keeps
/// working on every node while the application moves to the new name.
///
/// <para>Stored under <c>_system/dbregistry/alias:{lower-cased alias}</c>, in the registry bucket next to the
/// name entries, so the registry scan and the leader check of the registry partition cover it. The record
/// names the database by its id, so a later rename of the database does not break the alias.</para>
///
/// <para>The alias resolves while its key exists. Only a KV transaction removes the key:
/// <c>ALTER DATABASE … DROP ALIAS</c>, <c>DROP DATABASE</c> of the database, a rename back to the alias, or the
/// leader of the registry partition after <see cref="Deadline"/>. No node stops to resolve it from its own
/// clock. While the key exists, no other database can take the name.</para>
/// </summary>
public sealed class DatabaseAliasRecord
{
    /// <summary>The former name, in the case the rename found it.</summary>
    public string Alias { get; set; } = "";

    /// <summary>The id of the database that the alias resolves to. Never changes.</summary>
    public string DatabaseId { get; set; } = "";

    /// <summary>
    /// The name that the rename gave the database. For display only: a later rename changes the name of the
    /// database and not this field, so a reader takes the current name from the registry entry of
    /// <see cref="DatabaseId"/>.
    /// </summary>
    public string RenamedTo { get; set; } = "";

    /// <summary>The cluster time of the rename that wrote the alias.</summary>
    public HLCTimestamp CreatedAt { get; set; }

    /// <summary>
    /// The cluster time after which the leader of the registry partition removes the alias, or
    /// <see cref="HLCTimestamp.Zero"/> for an alias with no deadline.
    /// </summary>
    public HLCTimestamp Deadline { get; set; }
}
