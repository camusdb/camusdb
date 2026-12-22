/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Data.Common;

namespace CamusDB.Workload.Client;

/// <summary>
/// The connection one operation runs on, held for exactly that operation.
///
/// <para>A CamusDB connection is thread-safe and multiplexed: every worker shares a few of them, the
/// lease borrows one by rotation and disposing it does nothing. A PostgreSQL connection runs one
/// statement at a time, so the lease is a pooled connection opened for this operation and returned to
/// the pool on dispose. A transaction must stay on one connection, which is why the lease spans the
/// whole operation rather than each statement.</para>
///
/// <para>A struct, so the CamusDB path allocates nothing for it. The default value holds no
/// connection, and disposing it is a no-op; an operation whose lease failed can dispose it on its
/// error path without a check.</para>
/// </summary>
public readonly struct DbLease : IAsyncDisposable
{
    private readonly bool _owned;

    internal DbLease(DbConnection connection, bool owned)
    {
        Connection = connection;
        _owned = owned;
    }

    public DbConnection Connection { get; }

    public ValueTask DisposeAsync() => _owned && Connection is not null ? Connection.DisposeAsync() : default;
}
