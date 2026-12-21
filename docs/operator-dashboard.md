# Operator dashboard

Open a node's HTTP port in a browser and CamusDB serves an operator dashboard. It shows, without a
shell, whether this node is healthy and how much load it carries. It shows the data on the node,
what the engine has done since it started, and the statements and transactions that run now.

The dashboard reads, with two exceptions: from the Activity view an operator can cancel a running
query and kill an open transaction. Both run the same statements a SQL client runs, `CANCEL QUERY`
and `KILL TRANSACTION`, and both are confirmed in the page first. Nothing else on the page changes
the node.

## Layout

The page has a top bar, a sidebar of views, and the open view.

- **Top bar.** The node's endpoint, its Raft role and its status (Ready, Not serving, Starting or
  Replication stalled), so every view names the node it describes. Ready follows the
  [health probe](cluster-health.md#what-ready-covers). On the right are the theme
  control and, with authentication on, the signed-in user and Sign out.
- **Sidebar.** One entry per view. The toggle at the left of the top bar collapses it to icons; the
  browser remembers the choice. Below 900 px wide the sidebar is a panel that the same toggle opens
  and Esc closes.
- **The open view.** Its address is in the URL (`#/activity/transactions`, `#/metrics`, …), so Back
  and Forward move between views and a link opens the same view.

| View | Content | Refresh |
| --- | --- | --- |
| Overview | The node band (endpoint, role, readiness, cluster mode, authentication, version, uptime, data directory, and the load strip), then tiles for open transactions, running statements, cluster status, node resources (disk, CPU, memory) and the newest slow queries | 5 s (activity, node resources), 15 s (slow queries) |
| Activity | Open transactions and running statements, with cancel and kill, and the open client connections | 5 s on this node; on demand for the cluster |
| Slow queries | The newest statements over the slow-query threshold | 15 s |
| Top statements | The statements that used the most time in total, with calls, mean time, rows read, errors, and marks for full scans, spills and plan changes | 15 s |
| Metrics | A curated slice of the node's instruments, with rates | 5 s |
| Cluster | Two tabs: the committed membership roster with the disk, CPU and memory of each member, and the Raft partitions with their leader, load and follower lag | 10 s, the open tab only; disk, CPU and memory when the Members tab opens and on Refresh |
| Databases | The registry, and the relations of the selected database | 30 s; relations on selection |
| Indexes | Reads and writes of each index of one selected database, on this node or on every node, with a mark on an index that only takes writes | on selection and on Refresh |
| Backups | The backups this node lists | 60 s |
| Settings | The resolved settings, and the live cluster-settings overlay | once |

The top bar refreshes every `dashboard_refresh_seconds` (2 s by default) whatever view is open.

### One node or the cluster

A view shows the node that serves the page unless this table says otherwise.

| What | Covers the cluster |
| --- | --- |
| Activity: Transactions, Statements, Connections | With the Cluster scope |
| Indexes | With the Cluster scope |
| Cluster, Members tab: disk, CPU and memory | Always: each member answers for itself |
| Cluster, Members tab: the roster | Always: it is the committed membership |
| Databases | Always for the registry. The Memory column is this node's. |
| Cluster, Partitions tab | Every partition is listed, but the follower lag is known only for the ones this node leads |
| Overview, Slow queries, Top statements, Metrics | No. Open the dashboard on each node. |

A read that asks the other nodes runs on demand, and never on a timer.

### Parts of a list view

Every view with a list has the same parts, in this order.

1. **Header.** The view's title and its controls (on Activity and Indexes, the This node / Cluster switch).
2. **Summary line.** The count of rows, when they were read ("Captured 3 s ago"), and a search box.
   When a refresh fails, the time turns amber ("Not refreshing · last reading 40 s ago") and the
   rows stay as they were. The search filters the rows already loaded and sends no request.
3. **Tabs**, where a view has more than one list.
4. **Table.** Select a column header to sort by it; select it again to reverse the order. Values
   that refresh are monospaced. An empty value is a dash.
5. **Detail drawer.** Select a row to open its details beside the table (over the view on a narrow
   screen). The drawer has previous and next buttons, which follow the current sort and search,
   and a close button. The row's id goes into the URL, so a reload or a shared link reopens the
   same drawer. The drawer follows its row across refreshes. When the row is gone, the drawer says
   it has ended and keeps the last values it showed.

### Keyboard

| Key | Action |
| --- | --- |
| ↓ or `j` | Select the next row |
| ↑ or `k` | Select the previous row |
| Enter | Open the selected row's drawer |
| Esc | Close a confirm block (keep), then the drawer, then the sidebar panel |
| `/` | Move to the search box |

Each table can also be reached with Tab. The drawer is a labelled region, and its buttons have
labels a screen reader announces.

### Polling

Only the open view polls, plus the top bar. Leaving a view stops its timers. The Indexes view has no
timer, and no timer asks the peers for anything. A browser tab in the
background polls nothing. A view the session may not read (a 403) shows one line and stops asking,
and the other views keep working.

## Activity

The Activity view lists what this node, or the whole cluster, runs now, and which clients are
connected. It reads `SHOW [CLUSTER] TRANSACTIONS`, `SHOW [CLUSTER] QUERIES` and
`SHOW [CLUSTER] CONNECTIONS` through the engine, so the rows, their privilege filter and the masking
of credentials in SQL text are the statements' own. See
[Running queries, connections and transactions](query-activity.md) for every column.

### Transactions

One row per open explicit transaction, idle ones included. Autocommit statements are not
transactions you can kill; they are on the Statements tab.

The table shows the id, the node (cluster scope only), the state, how long the transaction has been
idle and open, its modified keys, whether it holds a DDL lock, the user and the database. It sorts
by idle time, longest first: an old idle transaction that holds writes is the usual cause of blocked
work.

Two marks name the rows that hold other work up. Each is a word on the row and an amber edge, never
color alone.

- **Idle with writes.** An idle transaction that wrote holds the row locks of those writes. Other
  writers to those rows wait or fail until it ends.
- **DDL lock.** The transaction ran a schema change with `transactional_ddl_enabled` on and holds its
  database's DDL lock. Other schema changes in that database wait.

The drawer shows every column, the running statement (a link to its row on the Statements tab) and
the full last statement.

### Statements

One row per running statement: the query id, the node (cluster scope only), the phase, the elapsed
time, the rows returned so far, the kind, the user, the database and the SQL. It sorts by elapsed
time, longest first. The dashboard's own refreshes are not listed.

The drawer shows every column, the statement's transaction (a link to its row on the Transactions
tab when it is an open explicit transaction), its connection (a link to the Connections tab) and the
full SQL.

With `query_activity_enabled` off the tab says the list is switched off. Open transactions and
connections are still listed.

### Connections

One row per open connection to the HTTP, HTTPS and gRPC client ports: the client address, the node
(cluster scope only), the idle time, the active statements, the age, the user of the last statement,
the requests, the protocol and the open streams. Connections that run statements come first, then
the longest idle. An application that leaves connections open shows as many rows with one address and
long idle times.

- **This page.** The mark names the connection that carried the last reading of the list. A browser can
  hold several connections to the node, and the others have no mark. The statement that reads the
  list is not counted as active.
- **Node-to-node connections.** Other nodes call this node on the same HTTP port. Those rows are
  hidden, and they are not in the tab's count. The button under the table says how many there are and
  shows them, with a Kind column.
- **200 rows.** The list holds at most 200 rows, clients before node-to-node connections. A line under
  the table says how many are missing. The counts cover all connections.

The drawer shows every column and the connection's running statements, each with a link to its row on
the Statements tab.

With `query_activity_enabled` off the connections are still listed, but their running statements are
not known. The Active statements column shows a dash, and Idle includes the time a statement runs.

The list is read only while its tab is open, and the tab shows its count only then.

One gRPC client with one channel is one row, however many statements it runs at once. The tab has no
action: closing a connection does not end a transaction in CamusDB. To end one, use the Transactions
tab. Connections to the Raft port are not listed.

### This node and Cluster

**This node** reads the node's own lists, makes no call to a peer, and refreshes every 5 seconds.

**Cluster** asks every peer for the transactions and the statements on each refresh, and for the
connections only while the Connections tab is open. The lists are read one after the other, and each
read takes one slot of `cluster_activity_max_concurrent_fan_outs`. Several open tabs on a timer could
take the slots that an operator's own `SHOW CLUSTER …` needs, so cluster scope refreshes on demand:
when you select it, after a cancel or a kill, and when you press Refresh. The connections are also
read when you first open their tab in this scope. The header shows when it was fetched. If the
node refuses a refresh because too many cluster lists run at once (`CADB0558`), the rows stay and
are marked stale.

A peer that did not answer is one row that names it and its error, at the top of the list. Its
drawer shows the error only.

### Cancel and kill

The actions are in the drawer, least disruptive first.

| Action | Offered on | What it does |
| --- | --- | --- |
| Cancel query | A statement that is a read whose parse has ended | Runs `CANCEL QUERY`. The read stops at its next row and its client gets `CADB0554`. Its transaction stays open. |
| Kill its transaction | A statement whose transaction is an open explicit transaction | Runs `KILL TRANSACTION` on that transaction. |
| Kill transaction | A transaction, unless a commit or rollback already owns it, or it is already being killed | Runs `KILL TRANSACTION`. The transaction is rolled back, its locks are freed, and its client's next statement fails with `CADB0565`. |

A write or a schema change cannot be cancelled; the drawer says so in place of the button. To stop
one, kill its transaction. There is no action to close a connection yet.

Each action opens a confirm block at the top of the drawer. It names what ends: the user, the
database, how long the transaction has been open and idle, the modified keys that are rolled back,
and the DDL lock it releases. **Kill transaction** or **Cancel query** sends it; **Keep** or Esc
closes the block and sends nothing. While the request runs, both buttons are disabled.

The result is one line in the drawer, and the lists refresh at once.

| Result | Meaning |
| --- | --- |
| Killed | The transaction was rolled back and its locks are free. |
| `CADB0568` | Killed: it runs no further statement and cannot commit. A statement of it still runs, or the rollback is in progress; the locks are freed when it ends. |
| `CADB0569` | Killed, but the rollback failed. The locks are freed when the transaction's session expires. |
| `CADB0501` | It committed first, or a commit owns it now. The kill did not end it. |
| `CADB0566` | No open transaction has this id: it has ended, or it is not yours to see. |
| `CADB0567` | The node that owns the transaction did not answer. It may still be open; try again. |
| Cancel requested | The read stops at its next row. |
| `CADB0551` | No running statement has this id: it has ended, or it is not yours to see. |
| `CADB0552` | The statement cannot be cancelled: it is a write or a schema change, or its parse has not ended. |
| `CADB0553` | The node that runs the statement did not answer. Try again. |

The node writes one log line at Information for each cancel and kill sent from the dashboard: the
action, the id, the user, the client address and the result. The line never carries SQL text. A kill
also writes the audit line every `KILL TRANSACTION` writes.

### Who sees what

The same rules as the statements. With authentication off, or as a superuser, the view lists every
user's rows and can act on any of them, and the summary line reads "Open transactions". An account
with [`MONITOR`](sql-authentication.md#4-granting-privileges) also sees every user's rows and the summary line "Open transactions". It
reads the SQL text of another user with each literal shown as `?`, and it can act on its own rows
only. Any other user sees and acts on their own rows only, and the summary line reads "Your open
transactions". For such a user, a cancel or kill of another user's id answers as an unknown id does.

### Action routes and request forgery

The two actions are `POST /v1/dashboard/queries/cancel` (body `{"queryId": "…"}`) and
`POST /v1/dashboard/transactions/kill` (body `{"transactionId": "…"}`). They are the only dashboard
routes that change state, and they accept the session cookie, which a browser sends by itself. So
the node refuses any request to them that another site's page could send.

- The method must be `POST` (otherwise 405).
- The body must be `application/json` (otherwise 415). An HTML form cannot send that type, and a
  page on another site cannot send it without a CORS preflight, which the node never answers.
- The request must come from the dashboard's own origin (otherwise 403). The `Origin` header must
  name this node's host and port; without `Origin`, `Sec-Fetch-Site` must be `same-origin`. A request
  with neither is refused. The host and port are compared, not the scheme, so a proxy that ends TLS
  works when it passes the `Host` header through.
- With authentication off, the `Host` header must be `localhost` or a loopback address (otherwise
  403), as on every dashboard route. This stops a page that reaches the node through DNS rebinding.

The rules apply to every request on these routes, with a cookie or a bearer token. A script that
ends a transaction runs `KILL TRANSACTION` over the SQL endpoints instead.

The sign-in route, `POST /v1/dashboard/login`, follows the same rules. It needs no cookie, but it sets
one. Without the rules, a form on another site could sign the operator's browser in to an account that
site controls, and the operator's cancels and kills would then be recorded under that account.

A reverse proxy that rewrites the `Host` header makes these routes answer 403, because the browser's
`Origin` still names the proxy's host. Pass the `Host` header through unchanged.

The id is bound as a parameter (`CANCEL QUERY @id`, `KILL TRANSACTION @id`) and is never part of the
SQL text. A missing id, or one longer than 64 characters, answers 400. Any other id that names no
statement or transaction answers `CADB0551` or `CADB0566`, as it does over SQL.

## Reading the node resources

The Overview has one tile per disk volume, one for CPU and one for memory. They are the values of
[node stats](node-stats.md) for this node, refreshed every 5 seconds. A separate Raft log volume has a tile
of its own.

- **Disk** shows the available space, the used share, the size of the engine's files and the write
  watermark. **Writes are blocked** means that the data volume is below the watermark and that the node
  refuses writes with `CADB0536`. **Low** means that less than four times the watermark is left.
  **Nearly full** means that 90% of the volume is used.
- **CPU** is the share of all processors that this process used, normally over the last minute. The load
  averages below it are the host's.
- **Memory** is the working set of the process against the memory of the host or the container, and the
  managed heap against its limit.
- **A dash** is a value that the node could not read. The reason is under it.

For the same values of every member, open the [Members tab](#reading-the-members-tab).

## Reading the Memory column

The Databases view shows whether each database is loaded on this node. **Loaded** means the database
is open now. **Not loaded** means it is not. That is an ordinary state. It covers two cases that the
page cannot tell apart. In the first case, nobody has opened the database since the node started.
In the second case, idle eviction reclaimed it, which is the eviction policy doing its job. Neither
case is coloured as a warning.

Selecting a database reads its relations into the drawer. This is the one read on the page with an
effect: reading relations opens a descriptor, and a not-loaded database becomes loaded. For that
reason, the read happens on a selection and not on a timer. On a schedule, it would load every
database an operator can see and keep them in memory while the browser tab is open, and idle
eviction would reclaim none of them.

## Signing in

**With authentication enabled**, a browser at `/` is redirected to `/SignIn`. The form exchanges the
password for the same short-lived token `/login` issues, and stores it in a cookie named
`__Host-camus_session`. The cookie has three attributes that limit how a browser handles it.

- `HttpOnly`, which means that page scripts cannot read it.
- `SameSite=Strict`, which means that a page on another site cannot cause it to be sent.
- `Secure`, which is always set.

The cookie expires when the token does.
Sign out revokes the token and clears the cookie.

The `__Host-` prefix makes the browser enforce three properties that the server would otherwise only
assert.

- The cookie must be `Secure`.
- The cookie must have `Path=/`.
- The cookie must name no `Domain`. This also stops another host on the same registrable domain from
  writing a cookie that this one would read.

**The dashboard therefore needs HTTPS, or loopback.** `Secure` is always set, whether or not
this particular connection was TLS. Behind a proxy that terminates TLS, the inbound hop is
plaintext even though the browser connected over HTTPS, and reading the flag off that hop dropped it
in exactly the deployment that needed it. Setting it always also removes any need to trust an
`X-Forwarded-Proto` header, which the server cannot verify. Browsers treat loopback as a secure
context. This means that local development is unaffected. A plaintext connection to a remote address
cannot store the cookie, and sign-in there will not work.

`SameSite=Strict` does not cover every case. A page on another port of the same host name is the
same site, and the browser sends the cookie with its requests. The read routes return nothing such a
page can read, and the action routes refuse its requests by the rules in
[Action routes and request forgery](#action-routes-and-request-forgery).

### Browser security headers

Every response from the node carries `X-Content-Type-Options: nosniff`, the dashboard's script and
stylesheet included. Every dashboard response, its pages and its `/v1/dashboard/` endpoints, carries
`Cache-Control: no-store`. Those answers hold other users' SQL text, client addresses and the node's
configuration, and a stored page could be shown again by the browser's back button after sign-out.

The dashboard's pages and the error page also carry a `Content-Security-Policy` and
`X-Frame-Options: DENY`. The JSON endpoints deliberately do not. A policy has no effect on a response
that no browser treats as a document. Sending one there would also invite a future policy written for
the dashboard to be inherited by an endpoint nobody re-read.

The policy allows inline script only through a per-request nonce. Two pages need one inline script
each: the stamp of the theme and the sidebar state, which has to run before the first paint, and the
sign-in handler. If you add a script or a stylesheet to a dashboard page, serve it from `wwwroot`. The
browser will block an inlined one. The page sets no `style` attribute, from markup or from script.

The cookie authenticates the dashboard's pages and its `/v1/dashboard/` endpoints, and no other route.
The other routes, such as `/execute-sql-non-query` and `/start-transaction`, require the bearer token
in an `Authorization` header. This puts a write route out of reach of a cross-site request. A browser
attaches a cookie by itself, but it does not attach a header by itself.

The backup list at `/v1/backups` is one of those other routes. With authentication on, the Backups
view cannot read it with the dashboard's session and says so; list backups with the backup API.

**With authentication disabled** there is no principal to check any view against. This means that the
dashboard is served to loopback connections only. A browser on another machine gets 403 and a message naming
the setting to turn on. To reach the dashboard from another machine, enable authentication.

The request must also be addressed to `localhost` or a loopback address, such as
`http://localhost:5095/` or `http://127.0.0.1:5095/`. A page on another site, open in a browser on
the node's machine, can point its own host name at 127.0.0.1 (DNS rebinding). Its requests then
reach the node from loopback, and the browser lets that page read the answers: the configuration,
the metrics, and other users' SQL text. The host name it sent is the only thing that tells it apart,
so the pages and every dashboard endpoint answer 403 to any other host name. A name you added to
`/etc/hosts` for 127.0.0.1 is refused for the same reason; use `localhost`.

The rest of the node holds the same line with authentication off, as described in
[Requests from a browser](sql-authentication.md#requests-from-a-browser). A read from this machine,
such as `/v1/admin/stats` or `/v1/cluster/membership`, must also be addressed to `localhost` or a
loopback address, and a write that another site's page sends is refused. A browser on another machine
must address the node by its IP address or as `localhost`.

## Reading the Slow queries view

The view is empty on a node that has had no slow statements **and** on a node that is not recording
at all. The view says which case applies. With [the slow query log](slow-query-log.md) switched off,
it shows one line telling you to turn it on. An empty table would otherwise read as a healthy node.

Two flags carry most of the value. **Full scan** means the plan read the complete relation and did not
seek an index. **Spilled** means a sort, grouping, distinct or join outgrew its memory budget and
wrote to disk. Together with rows read against rows returned, they usually explain a slow statement
from one run.

Statement text is cut to 300 characters. The drawer shows that text in full, and `SHOW SLOW QUERIES`
has all of it. The view also says when older entries have been overwritten. This means that a short
list is not mistaken for a complete history.

Polling this view does not disturb what it shows. `SHOW SLOW QUERIES` is not itself recorded. The
Activity view's `SHOW QUERIES`, `SHOW TRANSACTIONS` and `SHOW CONNECTIONS` are recorded only when they
cross the threshold, as any statement is.

## Reading the Top statements view

The slow query log shows single statements over a threshold. This view shows the statements that use
the most time in total, which can be statements that are fast each time. It reads
[`SHOW STATEMENT STATS`](statement-stats.md), so statements that differ only in their literals are one
row.

- **Recording is off by default.** The view then says so. `SET CLUSTER SETTING
  statement_stats_enabled = true` starts recording with the next statement. When recording is turned
  off again, the totals stay and the view says that recording has stopped.
- **Every value is a total since the statement was first seen on this node.** The share compares a row
  with all the statements the node holds, including the ones that are not shown.
- **The view shows 200 rows**, the ones with the highest total time, and counts the rest.
- **A full table replaces old statements with new ones.** When every statement it holds is in use, a
  new one is not counted, and the view shows how many executions were not counted.
  The number comes from [`SHOW ENGINE STATS`](engine-stats.md), so it is absent when
  `engine_metrics_enabled` is off.

Polling this view does not change it, because the `SHOW` statements are not recorded.

## Reading the Indexes view

Select a database to list its indexes with what was counted for each. **This node** reads
[`SHOW INDEX USAGE`](index-usage.md), the counts of the node that serves the page. **Cluster** reads
[`SHOW CLUSTER INDEX USAGE`](index-usage.md#cluster-form) and adds up the counts of every node.

- **The view reads on demand.** The read opens the database on this node, as reading its relations
  does. It happens when you select a database, when you open a link that names one
  (`#/indexes/shop`), when you change the scope, and when you press Refresh. The header shows the time of
  the last read. Cluster scope opens the database on this node only.
- **The order** is the indexes with the "no reads" mark first, then the rest, each by writes. The view
  shows 200 rows and counts the rest.
- **The "no reads since" mark** is on an index that took writes and served no statement read and no
  constraint read since the time it names. A unique index and the primary key never have the mark,
  because they enforce a constraint. An index whose name starts with `~` never has it, because it
  belongs to the engine.
- **In This node scope the counts are this node's.** An index with the mark can be in use through another
  node. Select Cluster before you drop it.
- **In Cluster scope the mark needs every node.** It is there only when every member of the cluster
  answered, every one counts, and none of them read the index. The drawer lists what each node counted.
  The time in the mark is the latest of the nodes' starting times, so every node counted from then on.
- **A node that did not answer** is named under the table, with its error. The counts of the other nodes
  stay, no index has the mark, and "Without reads" is unknown.
- **Check that the time in the mark covers the whole workload**, including monthly jobs. A restart sets
  the counts of a node to 0. A node that left the cluster took its counts with it.
- **With `index_usage_enabled` off**, the earlier counts stay, the view says that counting is off and on
  which node, and no index has the mark. After counting is turned on again, the reads made in between are
  missing from the counts, and the mark does not show that.

## Reading the Members tab

The Members tab of the Cluster view lists the committed roster. The roster refreshes every 10 seconds and
comes from this node.

Available disk, CPU and memory come from each member itself, the values of
[node stats](node-stats.md). This node asks every member for them when the tab opens and when you press
Refresh resources. The time of that read is in the header, because the values can be older than the
roster beside them.

- **The Resources column** has the state of the disks: **writes blocked** when the data volume is below
  its free-space watermark (`CADB0536`), **low** when less than four times the watermark is left,
  **nearly full** when 90% of a volume is used, and **ok** otherwise. The drawer has the disks, the
  engine files, the CPU, the memory, the uptime and the version of the member.
- **A member that did not answer** says so in that column, and its drawer has the error. Its values are a
  dash. The roster can still list it as a voter, because a node that is down stays a member.
- **A dash beside a member that answered** is a value that its node could not read. The drawer has the
  reason.
- **CPU** is the share of all processors of that member that its process used, normally over the last
  minute ([how it is measured](node-stats.md#cpu)).
- **Node** is the member's raft node id. A dash means the member has not reported it. The node that
  creates the roster of a new cluster knows only its own id and lists the other members of
  `--initial-cluster` by endpoint. A member reports its id when it joins later, so in a cluster whose
  members started together only the first node has an id, on every node's dashboard.

## Reading the Partitions tab

The Partitions tab of the Cluster view lists the Raft partitions as this node sees them. It reads
[`SHOW PARTITIONS`](show-partitions.md), whose page describes every value.

- **The order** is the partitions with stalled followers first, then the largest follower lag. The tab
  shows 200 rows and counts the rest.
- **Follower lag is known only to a partition's leader.** The summary line says how many partitions this
  node leads. For the others the lag is a dash, and the drawer says that the leader reports it. Open the
  tab on every node to see the lag of the whole cluster.
- **The lag leaves out a follower that has not answered the current leader.** When a node stops, the
  partitions that it led get a new leader, and that leader does not count the stopped node. The lag of
  those partitions stays low while the node is down. The partitions that the node only followed show
  the growing lag.
- **The tab has no limit for a lag that is too large.** A lag of 1 is usual, also on an idle cluster. A
  lag that grows between refreshes is a follower that falls behind.
- **A dimmed 0** in write rate, WAL queue or commit wait is on a partition that another node leads. The
  value comes from the leader's load report, and 0 means idle or no report. Load reports are off by
  default, so these columns are 0 on every node but the leader until they are turned on
  ([how to turn them on](show-partitions.md#leader-columns)).
- **An unknown leader** means that this node does not know it, as during an election.

Marks in the State column: **follower stalled**, **awaiting placement**, **splitting** and **draining**.

## What a non-superuser sees

Six views need a superuser. Five of them need one because the statements behind them do.
[`MONITOR`](sql-authentication.md#4-granting-privileges) opens five of them, because it opens their
statements.

| View | Statement | Opens with `MONITOR` |
| --- | --- | --- |
| **Metrics** | `SHOW ENGINE STATS` | Yes |
| **Settings** | `SHOW VARIABLES` and `SHOW CLUSTER SETTINGS` | No: `SHOW CLUSTER SETTINGS` needs a superuser |
| **Slow queries** | `SHOW SLOW QUERIES` | Yes, with the literals of other users shown as `?` |
| **Top statements** | `SHOW STATEMENT STATS` | Yes, with the literals of other users shown as `?` |
| **Indexes** | `SHOW [CLUSTER] INDEX USAGE` | Yes, in both scopes |
| **Cluster** | The roster, `SHOW PARTITIONS`, and the node stats of every member | Yes |

Those outputs describe the node's security posture, limits and workload volume. A per-database grant
cannot scope this down. Also, the slow-query and top-statement rows carry the literal SQL text of statements other
users ran. This text can contain values from tables the reader is not granted access to. The sixth
view, **Cluster**, names each peer endpoint. This is the same kind of topology that `SHOW ENGINE STATS`
is gated for. Its Members tab reads `/v1/dashboard/cluster`, which accepts a superuser or `MONITOR`, and
its Partitions tab runs `SHOW PARTITIONS`, which has the same rule. The cluster admin route
`/v1/cluster/membership` returns the same roster and still needs a superuser.

The **node resources** tiles on the Overview need a superuser or the `MONITOR` privilege
(`GRANT MONITOR ON *.* TO <user>`), the rule of [node-stats.md](node-stats.md). Other users see one line
in place of the tiles. The same values of the other members are on the Members tab, under the same rule.

Any other authenticated user sees those six views replaced by one line of explanation. The Indexes view
shows its line after a database is selected. The Activity view lists their own transactions, statements
and connections only, and the Databases view lists the databases that user may already reach. A branch
names its parent only when that user may also reach the parent.

The top band follows the rule of the node resources. A superuser or a `MONITOR` account sees the node's
endpoint, role, version, uptime, data directory, hosted partitions and load counters. Any other user sees
their own name and the node's readiness state, which `/v1/cluster/health` gives to any caller. An account
with `MONITOR` sees the views that it opens, every row of the Activity view, and every database. It
cancels and kills only its own statements and transactions.

## Settings

| Setting | Default | Change takes effect | Agreement |
| --- | --- | --- | --- |
| `dashboard_enabled` | `true` | restart | per node |
| `dashboard_refresh_seconds` | `2` | live | per node |

```yml
dashboard_enabled: true
dashboard_refresh_seconds: 2
```

`dashboard_enabled: false` removes the surface entirely. The pages and the endpoints, the two action
routes included, all answer 404, as if they did not exist.

`dashboard_refresh_seconds` sets the top bar's refresh. It is read per request and handed to the page.
This means that a new value reaches an already-open tab on its next poll. The node clamps it to
between 1 and 300 seconds. The views keep their own intervals, in the table under
[Layout](#layout).

Both settings appear in `SHOW VARIABLES` and on the Settings view, like the other settings. See
[runtime and cluster settings](runtime-cluster-settings.md) for the wider settings surface.

## Limits worth knowing

**Almost every number is node-local.** The load counters describe this process. The metrics come
from this process's instruments. Readiness and the stalled-partition warning describe this node's
view. [One node or the cluster](#one-node-or-the-cluster) lists what covers the cluster. For the rest,
open the dashboard on each node.

**The statement and index counts start at zero on a restart.** They are in memory. The Top statements and
Indexes views show the time from which each row has been counted.

**The Activity view does not show which transaction blocks which statement.** An idle transaction
with writes is the usual cause, and the mark on its row says so, but the view cannot name the
statements waiting on it.

**Cancel stops reads only.** A running write or schema change cannot be cancelled; kill its
transaction. A read that is blocked writing rows to a slow client stops when it reads its next row.

**There is no action to close a connection.** Closing a connection does not end a transaction in
CamusDB in any case.

**Counters accumulate from process start and never reset.** The page turns them into rates by
subtracting two readings. This means that a rate appears one refresh after the Metrics view opens.
After a restart, the rates start again from zero.

**The Metrics view is empty when `engine_metrics_enabled` is false.** The view says so in place of
an empty table. Turning it back on needs a restart.

**The Slow queries view is empty when `slow_query_log_enabled` is false**, and it says so for the
same reason. Turning it on needs a restart. The log is a bounded sample in memory, and it does
not survive a restart. For information about sizing it, see [the slow query log](slow-query-log.md).

**CamusDB's own instruments record only when diagnostics are on.** With `diagnostics.enabled` false,
the engine's request, execute, commit and cache instruments exist but do not record. They do not
appear in the view. The Raft and storage counters appear either way.

**This is not a monitoring system.** It shows the present, plus one interval of change. It does not store
history or raise alerts. For alerting, history and fleet-wide views, use the OpenTelemetry or
Prometheus export instead.

## Appearance

The dashboard follows the palette, typography and component treatments of the documentation site.
The two read as one product. It respects the browser's light or dark preference, and the control in
the top bar overrides it for that browser.

The page carries no decorative animation. On a surface that refreshes at a two-second interval,
movement would hide the one change that matters. The sidebar panel on a narrow screen slides in,
and not even that with reduced motion on.
