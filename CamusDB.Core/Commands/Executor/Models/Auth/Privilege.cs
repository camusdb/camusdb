/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.CommandsExecutor.Models;

/// <summary>
/// A set of privileges a grant confers, as an independent bitmask. Stored on a <see cref="GrantRecord"/>
/// and unioned/subtracted by <c>GRANT</c>/<c>REVOKE</c>.
///
/// <para><see cref="All"/> is the OR of the object-privilege bits known <b>at compile time</b>,
/// deliberately frozen: a grant of <c>ALL PRIVILEGES</c> is expanded to this mask at grant time and
/// stored, so adding a new privilege bit later never silently widens an existing grant. A server-wide
/// superuser is modeled as a separate explicit user attribute (enforcement phase), not as an
/// <see cref="All"/> grant. The server-level <see cref="Monitor"/> bit and the routine privilege
/// <see cref="Execute"/> sit outside <see cref="All"/>.</para>
/// </summary>
[Flags]
public enum Privilege
{
    None = 0,

    /// <summary><c>SELECT</c> — read rows.</summary>
    Select = 1 << 0,

    /// <summary><c>INSERT</c> — add rows.</summary>
    Insert = 1 << 1,

    /// <summary><c>UPDATE</c> — modify rows.</summary>
    Update = 1 << 2,

    /// <summary><c>DELETE</c> — remove rows.</summary>
    Delete = 1 << 3,

    /// <summary><c>CREATE TABLE</c> — create tables in the scoped database.</summary>
    CreateTable = 1 << 4,

    /// <summary><c>DROP</c> — drop tables in scope.</summary>
    Drop = 1 << 5,

    /// <summary><c>ALTER</c> — alter table schema in scope.</summary>
    Alter = 1 << 6,

    /// <summary><c>INDEX</c> — create/drop indexes in scope.</summary>
    Index = 1 << 7,

    /// <summary>
    /// <c>CREATE</c> — create the objects of the scoped database that are not relations. Today that
    /// is <c>CREATE FUNCTION</c> (an inline SQL function). Tables, views and sequences need
    /// <see cref="CreateTable"/>.
    /// </summary>
    Create = 1 << 8,


    /// <summary>
    /// The union of every object privilege above. Frozen at compile time — see the type remarks for
    /// why this must not become a "future-inclusive" sentinel.
    /// </summary>
    All = Select | Insert | Update | Delete | CreateTable | Drop | Alter | Index | Create,

    /// <summary>
    /// <c>MONITOR</c> — read the node's own resource state (disk, CPU, memory) through
    /// <c>GetNodeStats</c> and <c>GET /v1/admin/stats</c>, so a monitoring account does not have to be
    /// a superuser.
    ///
    /// <para><b>A server-level privilege, not an object privilege.</b> It is valid on <c>*.*</c> only
    /// (the grant validator refuses it on a database or a table), it is deliberately outside
    /// <see cref="All"/> — <c>ALL PRIVILEGES</c> is also valid on <c>db.*</c>, where MONITOR means
    /// nothing — and it confers no data access and no catalog visibility: a MONITOR-only grant must
    /// not make every database and table listable. <see cref="Principal"/> masks it out of its
    /// visibility tests for that reason.</para>
    /// </summary>
    Monitor = 1 << 9,

    /// <summary>
    /// <c>EXECUTE</c> — call an inline function, an inline procedure, or a member of an installed extension.
    ///
    /// <para><b>A privilege on a routine, not on a relation.</b> It is valid only on
    /// <c>EXTENSION</c>, <c>FUNCTION</c> and <c>PROCEDURE</c>, and it is the only privilege that is valid
    /// there. The grant validator refuses every other pair.</para>
    ///
    /// <para><b>Deliberately outside <see cref="All"/>.</b> The SQL of an inline procedure runs with the
    /// rights of its owner, so <c>EXECUTE</c> lends those rights to the caller. A stored
    /// <c>ALL PRIVILEGES</c> grant on a database, and a <c>GRANT ALL PRIVILEGES</c> in a script or a dump
    /// written before this privilege existed, must not start to give that away.</para>
    /// </summary>
    Execute = 1 << 10,
}
