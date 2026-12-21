/*
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 *
 * ─────────────────────────────────────────────────────────────────────────────
 * The dashboard: a hash router over ten views. Each has its own poll loop,
 * except Indexes, which reads on a selection only.
 * Plain JavaScript, no framework, no bundler.
 *
 * Rules that shape everything below:
 *
 *   1. Only the open view polls, plus the top bar's node summary. Leaving a
 *      view stops its timers. Every open tab multiplies what one poll costs.
 *   2. A hidden tab polls nothing. A dashboard left open on a second monitor
 *      overnight must not keep asking a production node for numbers nobody is
 *      reading.
 *   3. Each view owns its failure. One view that cannot load never blanks the
 *      page or stops the top bar. A failed poll keeps the last rows and marks
 *      them stale; a 403 replaces the view with one line and stops asking,
 *      because a privilege does not change between polls.
 *   4. Rates are computed here, not on the server. The engine's counters
 *      accumulate from process start and the server holds no previous sample,
 *      so only the browser can subtract two readings.
 *   5. Cancel and kill are the only writes. They are same-origin JSON POSTs,
 *      confirmed in the drawer first, and the lists refresh at once after.
 *   6. Nothing is stored but the theme and the sidebar state. The session lives
 *      in an HttpOnly cookie that script cannot read.
 *   7. Text from the node is set with textContent, never innerHTML: statement
 *      text is whatever a client sent.
 * ─────────────────────────────────────────────────────────────────────────────
 */

(function () {
  'use strict';

  var MAX_BACKOFF_MS = 30000;
  var ACTIVITY_INTERVAL_MS = 5000;

  // The node samples its CPU and memory every 5 s, so a faster poll shows nothing new.
  var NODE_STATS_INTERVAL_MS = 5000;

  // Disk limits, the same as the web console's node panel. The write watermark is
  // small (64 MiB by default), so both warn before writes are refused.
  var LOW_SPACE_FACTOR = 4;
  var DISK_USED_WARN_SHARE = 0.9;

  // ── Preferences ──────────────────────────────────────────────────────────
  // A private window can throw on storage access. A preference that does not
  // persist is a far smaller problem than a dashboard that fails to load.

  function readPref(key) {
    try { return localStorage.getItem(key); } catch (e) { return null; }
  }

  function writePref(key, value) {
    try { localStorage.setItem(key, value); } catch (e) { /* ignore */ }
  }

  // ── Theme ────────────────────────────────────────────────────────────────
  // Stamps data-theme on the root element, the same mechanism the documentation
  // site uses. The initial stamp happens in an inline script in the layout so
  // the page never paints the wrong theme first; this only wires the toggle.

  function currentTheme() {
    var stamped = document.documentElement.getAttribute('data-theme');
    if (stamped) return stamped;
    return window.matchMedia('(prefers-color-scheme: dark)').matches ? 'dark' : 'light';
  }

  function wireTheme() {
    var button = document.getElementById('theme-toggle');
    if (!button) return;

    function label() {
      button.textContent = currentTheme() === 'dark' ? 'Light theme' : 'Dark theme';
    }

    label();
    button.addEventListener('click', function () {
      var next = currentTheme() === 'dark' ? 'light' : 'dark';
      document.documentElement.setAttribute('data-theme', next);
      writePref('camus-theme', next);
      label();
    });
  }

  // ── Fetch ────────────────────────────────────────────────────────────────

  function isDashboardUrl(url) { return url.indexOf('/v1/dashboard/') === 0; }

  function readResponse(url, response) {
    // A 401 from a dashboard route means the session expired or was revoked,
    // and nothing on the page works until a new one exists. A 401 from any
    // other route (the backup list) means that route does not accept the
    // dashboard's cookie, which signing in again would not change.
    if (response.status === 401 && isDashboardUrl(url)) {
      window.location.href = '/SignIn';
      return Promise.reject({ handled: true });
    }

    return response.json()
      .catch(function () { return {}; })
      .then(function (body) {
        if (!response.ok) {
          return Promise.reject({
            status: response.status,
            code: body.code,
            message: body.message || ('Request failed with status ' + response.status),
          });
        }
        return body;
      });
  }

  function getJson(url) {
    return fetch(url, {
      credentials: 'same-origin',
      headers: { 'Accept': 'application/json' },
    }).then(function (response) { return readResponse(url, response); });
  }

  /**
   * The action routes take a same-origin JSON POST and nothing else. The
   * browser adds Origin and Sec-Fetch-Site by itself; the JSON content type is
   * what makes a cross-site copy of this request need a CORS preflight, which
   * the node never answers.
   */
  function postJson(url, body) {
    return fetch(url, {
      method: 'POST',
      credentials: 'same-origin',
      headers: { 'Accept': 'application/json', 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
    }).then(function (response) { return readResponse(url, response); });
  }

  // ── Pollers ──────────────────────────────────────────────────────────────

  var pollers = [];

  /**
   * One endpoint on a timer, running only while its view is open.
   *
   * `intervalMs` 0 loads once per page and never again: configuration does not
   * change under a running node. A response that arrives after the poller was
   * stopped or restarted is dropped, so a slow answer from a view the operator
   * already left never repaints it.
   */
  function Poller(options) {
    this.url = options.url;
    this.intervalMs = options.intervalMs;
    this.onData = options.onData;
    this.onFail = options.onFail;
    this.timer = null;
    this.backoffMs = 0;
    this.active = false;
    this.stopped = false;
    this.loaded = false;
    this.generation = 0;
    this.inFlight = false;
    pollers.push(this);
  }

  Poller.prototype.start = function () {
    if (this.active) return;
    this.active = true;
    if (this.stopped || (this.intervalMs === 0 && this.loaded)) return;
    this.poll();
  };

  Poller.prototype.stop = function () {
    this.active = false;
    this.generation++;
    this.inFlight = false;
    clearTimeout(this.timer);
    this.timer = null;
  };

  /** Polls now, as after a cancel or kill, without waiting for the timer. */
  Poller.prototype.refresh = function () {
    if (!this.active || this.stopped) return;
    clearTimeout(this.timer);
    this.generation++;
    this.inFlight = false;
    this.poll();
  };

  Poller.prototype.poll = function () {
    var self = this;
    if (!self.active || self.stopped || self.inFlight) return;

    var generation = self.generation;
    var url = typeof self.url === 'function' ? self.url() : self.url;
    self.inFlight = true;

    getJson(url).then(function (body) {
      if (generation !== self.generation) return;
      self.inFlight = false;
      self.backoffMs = 0;
      self.loaded = true;
      try {
        self.onData(body);
      } catch (e) {
        self.onFail({ message: 'The node answered, but the answer did not fit the page.' });
        if (window.console) window.console.error(e);
      }
      if (self.intervalMs > 0) self.schedule(self.intervalMs);
    }).catch(function (failure) {
      if (generation !== self.generation) return;
      self.inFlight = false;
      if (failure && failure.handled) return;

      // A privilege does not change between polls, and a route that refuses
      // this session's credential will refuse it again. Stop asking.
      if (failure && (failure.status === 403 || failure.status === 401)) self.stopped = true;

      self.onFail(failure || { message: 'The node did not answer.' });
      if (self.stopped || self.intervalMs === 0) return;

      self.backoffMs = self.backoffMs ? Math.min(self.backoffMs * 2, MAX_BACKOFF_MS) : self.intervalMs;
      self.schedule(self.backoffMs);
    });
  };

  Poller.prototype.schedule = function (delayMs) {
    clearTimeout(this.timer);
    if (!this.active || this.stopped || document.hidden) return;   // resumed by the visibility handler
    this.timer = setTimeout(this.poll.bind(this), delayMs);
  };

  // ── Rate tracking ────────────────────────────────────────────────────────

  /**
   * Turns cumulative counters into rates.
   *
   * Keyed by metric plus tag set, because one instrument splits into many
   * series. A counter can only grow, so a value that went down means the
   * process restarted: the stored sample is dropped rather than producing a
   * large negative rate from an unrelated baseline.
   */
  function RateTracker() { this.previous = {}; }

  RateTracker.prototype.rate = function (key, value, monotonicMs) {
    var last = this.previous[key];
    this.previous[key] = { value: value, at: monotonicMs };

    if (!last) return null;                       // first sample: no rate exists yet
    if (value < last.value) return null;          // counter went backwards: restarted
    var elapsed = (monotonicMs - last.at) / 1000;
    if (elapsed <= 0) return null;
    return (value - last.value) / elapsed;
  };

  // ── Rendering helpers ────────────────────────────────────────────────────

  function element(tag, className, text) {
    var node = document.createElement(tag);
    if (className) node.className = className;
    if (text !== undefined && text !== null) node.textContent = String(text);
    return node;
  }

  function box(title, detail) {
    var wrap = element('div', 'notice-box');
    wrap.appendChild(element('span', 'dot dot-warn'));
    var body = element('span');
    body.appendChild(element('strong', null, title));
    if (detail) body.appendChild(document.createTextNode(detail));
    wrap.appendChild(body);
    return wrap;
  }

  function stateSpan(kind, word) {
    var wrap = element('span', 'state');
    wrap.appendChild(element('span', 'dot dot-' + kind));
    // The word is not decoration. It is what makes the state readable to
    // someone who cannot distinguish the dot colors.
    wrap.appendChild(document.createTextNode(word));
    return wrap;
  }

  function mark(text) { return element('span', 'mark mark-warn', text); }

  function bytes(value) {
    if (value === null || value === undefined) return '—';
    var units = ['B', 'KB', 'MB', 'GB', 'TB'];
    var index = 0;
    var size = value;
    while (size >= 1024 && index < units.length - 1) { size /= 1024; index++; }
    return (index === 0 ? size : size.toFixed(1)) + ' ' + units[index];
  }

  function uptime(totalSeconds) {
    var days = Math.floor(totalSeconds / 86400);
    var hours = Math.floor((totalSeconds % 86400) / 3600);
    var minutes = Math.floor((totalSeconds % 3600) / 60);
    var clock = String(hours).padStart(2, '0') + ':' + String(minutes).padStart(2, '0');
    return days > 0 ? days + 'd ' + clock : clock;
  }

  function number(value, digits) {
    if (value === null || value === undefined) return '—';
    return value.toLocaleString(undefined, {
      minimumFractionDigits: digits || 0,
      maximumFractionDigits: digits || 0,
    });
  }

  /** A duration a reader can compare at a glance: ms below a second, then s, min, h. */
  function span(ms) {
    if (ms === null || ms === undefined) return '—';
    if (ms < 1000) return Math.round(ms) + ' ms';
    var s = ms / 1000;
    if (s < 10) return s.toFixed(1) + ' s';
    if (s < 60) return Math.round(s) + ' s';
    var m = Math.floor(s / 60);
    if (m < 60) return m + ' min ' + Math.floor(s % 60) + ' s';
    return Math.floor(m / 60) + ' h ' + (m % 60) + ' min';
  }

  /**
   * A duration where the difference between 0.2 ms and 0.4 ms matters, as in the
   * mean of a statement that runs thousands of times. `span` rounds to whole ms.
   */
  function fineSpan(ms) {
    if (ms === null || ms === undefined) return '—';
    if (ms < 10) return ms.toFixed(2) + ' ms';
    if (ms < 100) return ms.toFixed(1) + ' ms';
    return span(ms);
  }

  /** Wall-clock time from an ISO-8601 UTC stamp, in the reader's zone. */
  function clockOf(isoUtc) {
    if (!isoUtc) return '—';
    var when = new Date(isoUtc);
    return isNaN(when.getTime()) ? isoUtc : when.toLocaleTimeString();
  }

  function dateTimeOf(isoUtc) {
    if (!isoUtc) return '—';
    var when = new Date(isoUtc);
    return isNaN(when.getTime()) ? isoUtc : when.toLocaleString();
  }

  function orDash(value) { return value === null || value === undefined || value === '' ? '—' : String(value); }

  // A member's raft node id. The roster of a new cluster lists the other initial members with the id
  // 0 until each reports its own by joining, which a member started with the others never does, so 0
  // means "not reported".
  function nodeIdOf(row) { return row.nodeId > 0 ? row.nodeId : null; }

  function yesNo(value) { return value ? 'yes' : 'no'; }

  /**
   * The part of an activity id that tells rows apart. The first ten characters
   * name the node and process and are the same on every row of one node; the
   * Node column carries that. The full id is the cell's title.
   */
  function shortId(id, prefix) {
    if (!id) return '—';
    var dash = id.indexOf('-');
    var tail = dash >= 0 ? id.slice(dash + 1) : id;
    if (tail.length > 12) tail = tail.charAt(0) + '…' + tail.slice(-8);
    return (prefix || '') + tail;
  }

  function sqlBlock(text, truncated) {
    var pre = element('pre', 'sql-block', text || '');
    if (truncated) pre.appendChild(element('span', 'dim', ' … (cut)'));
    return pre;
  }

  /** A bordered key / value list. Values are text, or a node for a state, mark or link. */
  function kv(pairs) {
    var list = element('dl', 'kv');
    pairs.forEach(function (pair) {
      if (!pair) return;
      var row = element('div');
      row.appendChild(element('dt', null, pair[0]));
      var value = element('dd');
      if (pair[1] && pair[1].nodeType) value.appendChild(pair[1]);
      else value.textContent = orDash(pair[1]);
      row.appendChild(value);
      list.appendChild(row);
    });
    return list;
  }

  function linkButton(text, onClick) {
    var button = element('button', 'link-btn', text);
    button.type = 'button';
    button.addEventListener('click', onClick);
    return button;
  }

  function td(className, text, title) {
    var cell = element('td', className, text);
    if (title) cell.title = title;
    return cell;
  }

  // ── Captured / stale marker ──────────────────────────────────────────────
  // Every list says when its rows were read. A failed poll keeps the rows and
  // turns this marker amber, so stale numbers never pass for live ones.

  function setCaptured(target, at, stale) {
    if (!target) return;
    if (at) target.dataset.at = String(at);
    target.dataset.stale = stale ? '1' : '';
    paintCaptured(target);
  }

  function paintCaptured(target) {
    var at = Number(target.dataset.at || 0);
    var stale = target.dataset.stale === '1';
    target.classList.toggle('stale', stale);
    if (!at) {
      target.textContent = stale ? 'Not refreshing' : '';
      return;
    }
    var seconds = Math.max(0, Math.round((Date.now() - at) / 1000));
    var age = seconds < 2 ? 'just now' : seconds + ' s ago';
    target.textContent = stale ? 'Not refreshing · last reading ' + age : 'Captured ' + age;
  }

  setInterval(function () {
    if (document.hidden) return;
    var marks = document.querySelectorAll('.view:not([hidden]) [data-at]');
    for (var i = 0; i < marks.length; i++) paintCaptured(marks[i]);
  }, 1000);

  // ── Refusal of a whole view ──────────────────────────────────────────────

  /** Replaces a view's body with one line, for a 403 or a refused credential. */
  function refuseView(body, title, detail) {
    if (!body) return;
    var line = body.querySelector(':scope > .view-refusal');
    if (!line) {
      line = element('div', 'view-refusal');
      body.insertBefore(line, body.firstChild);
    }
    line.innerHTML = '';
    line.appendChild(box(title, detail ? ' ' + detail : ''));
    body.classList.add('refused');
  }

  // ── List view: table, search, sort, selection, drawer ────────────────────

  function compareValues(a, b) {
    var aNull = a === null || a === undefined || a === '';
    var bNull = b === null || b === undefined || b === '';
    if (aNull || bNull) return aNull === bNull ? 0 : (aNull ? -1 : 1);
    if (typeof a === 'number' && typeof b === 'number') return a - b;
    if (typeof a === 'boolean') return (a ? 1 : 0) - (b ? 1 : 0);
    return String(a).localeCompare(String(b));
  }

  /**
   * One sortable, searchable table with a detail drawer for the selected row.
   *
   * The drawer follows its row id across polls. When the id is gone it says
   * the row has ended and drops its actions, but keeps the last values it
   * showed, and the outcome line of an action stays visible.
   *
   * Actions are confirmed in the drawer, never in a modal: the confirm block
   * states what ends and what is rolled back, with a danger button and Keep.
   * Esc keeps. While the request runs, both buttons are disabled.
   */
  function ListView(options) {
    this.noun = options.noun;
    this.host = options.table;
    this.split = options.table.closest('.split');
    this.drawerEl = options.drawer;
    this.columns = options.columns;
    this.rowId = options.rowId;
    this.searchText = options.searchText;
    this.rowFilter = options.rowFilter || null;      // hides rows; a link to a hidden row still opens it
    this.sortKey = options.sort ? options.sort.key : null;
    this.sortDir = options.sort ? options.sort.dir : 'asc';
    this.isErrorRow = options.isErrorRow || function () { return false; };
    this.errorText = options.errorText || function () { return ''; };
    this.rowClass = options.rowClass || null;
    this.titleOf = options.titleOf || null;
    this.renderBody = options.renderBody;
    this.bodyKey = options.bodyKey || function (row) { return JSON.stringify(row); };
    this.actions = options.actions || null;
    this.onRoute = options.onRoute || null;
    this.emptyTitle = options.emptyTitle;
    this.emptyText = options.emptyText;
    this.goneText = options.goneText ||
      'This ' + options.noun + ' is no longer listed: it has ended. The values below are the last ones read.';

    this.rows = [];
    this.visible = [];
    this.query = '';
    this.hasData = false;
    this.message = null;
    this.selectedId = null;
    this.open = false;
    this.lastRow = null;
    this.capturedAt = null;
    this.stale = false;
    this.action = null;

    this.bodySig = null;
    this.actionSig = null;
    this.noticeSig = null;

    this.buildDrawer();
  }

  ListView.prototype.column = function (key) {
    for (var i = 0; i < this.columns.length; i++) if (this.columns[i].key === key) return this.columns[i];
    return null;
  };

  ListView.prototype.shownColumns = function () {
    return this.columns.filter(function (column) { return !column.visible || column.visible(); });
  };

  ListView.prototype.find = function (id) {
    for (var i = 0; i < this.rows.length; i++) if (this.rowId(this.rows[i]) === id) return this.rows[i];
    return null;
  };

  /** New rows from a poll. `stale` keeps them but marks them as an old reading. */
  ListView.prototype.setRows = function (rows, capturedAt) {
    this.rows = rows || [];
    this.hasData = true;
    this.message = null;
    this.capturedAt = capturedAt || Date.now();
    this.stale = false;
    this.render();
  };

  ListView.prototype.markStale = function () {
    this.stale = true;
    this.paintDrawerHead();
  };

  /** Replaces the table with one message box, e.g. a disabled collector. */
  ListView.prototype.setMessage = function (node) {
    this.message = node;
    this.hasData = true;
    this.rows = [];
    this.render();
  };

  ListView.prototype.setQuery = function (query) {
    this.query = query || '';
    this.render();
  };

  ListView.prototype.render = function () {
    var self = this;
    var query = this.query.trim().toLowerCase();
    var listed = this.rowFilter ? this.rows.filter(this.rowFilter) : this.rows;
    var filtered = query
      ? listed.filter(function (row) { return self.searchText(row).toLowerCase().indexOf(query) >= 0; })
      : listed.slice();

    var column = this.sortKey ? this.column(this.sortKey) : null;
    if (column) {
      var direction = this.sortDir === 'desc' ? -1 : 1;
      // Stable: rows that compare equal keep the server's order.
      filtered = filtered
        .map(function (row, index) { return { row: row, index: index }; })
        .sort(function (a, b) {
          var errorFirst = (self.isErrorRow(b.row) ? 1 : 0) - (self.isErrorRow(a.row) ? 1 : 0);
          if (errorFirst !== 0) return errorFirst;
          var compared = compareValues(column.value(a.row), column.value(b.row));
          return compared !== 0 ? compared * direction : a.index - b.index;
        })
        .map(function (entry) { return entry.row; });
    }
    this.visible = filtered;

    this.host.innerHTML = '';

    if (this.message) {
      this.host.appendChild(this.message);
    } else if (!this.hasData) {
      this.host.appendChild(element('p', 'loading', 'Reading…'));
    } else if (listed.length === 0) {
      this.host.appendChild(box(this.emptyTitle, this.emptyText ? ' ' + this.emptyText : ''));
    } else if (filtered.length === 0) {
      this.host.appendChild(box('No row matches the search', ' Clear the search to see all ' + listed.length + '.'));
    } else {
      this.host.appendChild(this.buildTable(filtered));
    }

    this.paintDrawer();
  };

  ListView.prototype.buildTable = function (rows) {
    var self = this;
    var columns = this.shownColumns();
    var table = element('table', 'list');
    var head = element('thead');
    var headRow = element('tr');

    columns.forEach(function (column) {
      var th = element('th', column.align === 'right' ? 'r' : null);
      th.scope = 'col';
      var sorted = self.sortKey === column.key;
      th.setAttribute('aria-sort', sorted ? (self.sortDir === 'desc' ? 'descending' : 'ascending') : 'none');

      var button = element('button', 'sort-btn', column.label);
      button.type = 'button';
      button.appendChild(element('span', 'sort-arrow', sorted ? (self.sortDir === 'desc' ? '▾' : '▴') : ''));
      button.addEventListener('click', function () {
        if (self.sortKey === column.key) {
          self.sortDir = self.sortDir === 'desc' ? 'asc' : 'desc';
        } else {
          self.sortKey = column.key;
          self.sortDir = column.firstDir || 'asc';
        }
        self.render();
      });
      th.appendChild(button);
      headRow.appendChild(th);
    });
    head.appendChild(headRow);
    table.appendChild(head);

    var body = element('tbody');
    rows.forEach(function (row) {
      var id = self.rowId(row);
      var tr = element('tr', 'selectable');
      tr.dataset.id = id;
      tr.setAttribute('aria-selected', id === self.selectedId ? 'true' : 'false');
      if (id === self.selectedId) tr.classList.add('selected');

      if (self.isErrorRow(row)) {
        tr.classList.add('error-row');
        var cell = element('td');
        cell.colSpan = columns.length;
        cell.appendChild(stateSpan('bad', self.errorText(row)));
        tr.appendChild(cell);
      } else {
        if (self.rowClass) {
          var extra = self.rowClass(row);
          if (extra) tr.classList.add(extra);
        }
        columns.forEach(function (column) { tr.appendChild(column.cell(row)); });
      }

      tr.addEventListener('click', function () { self.select(id, true); });
      body.appendChild(tr);
    });
    table.appendChild(body);
    return table;
  };

  ListView.prototype.paintSelection = function (reveal) {
    var rows = this.host.querySelectorAll('tbody tr');
    for (var i = 0; i < rows.length; i++) {
      var selected = rows[i].dataset.id === this.selectedId;
      rows[i].classList.toggle('selected', selected);
      rows[i].setAttribute('aria-selected', selected ? 'true' : 'false');
      if (selected && reveal) this.reveal(rows[i]);
    }
  };

  /**
   * Scrolls the table frame vertically so a row moved to by the keyboard is in
   * view below the sticky header. Never sideways: a narrowed table would lose
   * its first columns, and scrollIntoView scrolls both ways.
   */
  ListView.prototype.reveal = function (row) {
    var frame = this.host.getBoundingClientRect();
    var box = row.getBoundingClientRect();
    var head = this.host.querySelector('thead');
    var top = frame.top + (head ? head.offsetHeight : 0);
    if (box.top < top) this.host.scrollTop -= top - box.top;
    else if (box.bottom > frame.bottom) this.host.scrollTop += box.bottom - frame.bottom;
  };

  /** Selects a row; `open` also opens the drawer. The hash follows unless `fromRoute`. */
  ListView.prototype.select = function (id, open, fromRoute, reveal) {
    if (id !== this.selectedId) {
      this.action = null;
      this.lastRow = null;
    }
    this.selectedId = id;
    if (open) this.open = true;
    this.paintSelection(reveal);
    this.paintDrawer();
    if (!fromRoute && this.onRoute) this.onRoute(this.open ? id : null);
  };

  ListView.prototype.move = function (delta) {
    if (this.visible.length === 0) return;
    var index = -1;
    for (var i = 0; i < this.visible.length; i++) {
      if (this.rowId(this.visible[i]) === this.selectedId) { index = i; break; }
    }
    var next = index < 0 ? (delta > 0 ? 0 : this.visible.length - 1) : Math.min(this.visible.length - 1, Math.max(0, index + delta));
    this.select(this.rowId(this.visible[next]), this.open, false, true);
  };

  ListView.prototype.openSelected = function () {
    if (this.selectedId === null && this.visible.length > 0) this.selectedId = this.rowId(this.visible[0]);
    if (this.selectedId !== null) this.select(this.selectedId, true);
  };

  ListView.prototype.closeDrawer = function (fromRoute) {
    if (!this.open) return;
    this.open = false;
    this.action = null;
    this.paintDrawer();
    if (!fromRoute && this.onRoute) this.onRoute(null);
    this.host.focus({ preventScroll: true });
  };

  /** The route named a row (or none): open its drawer, or close. */
  ListView.prototype.applyRouteId = function (id) {
    if (id) this.select(id, true, true);
    else if (this.open) this.closeDrawer(true);
  };

  ListView.prototype.buildDrawer = function () {
    var self = this;
    var drawer = this.drawerEl;
    drawer.innerHTML = '';

    var head = element('div', 'drawer-head');
    this.prevButton = element('button', 'btn-icon', '↑');
    this.prevButton.type = 'button';
    this.prevButton.setAttribute('aria-label', 'Previous ' + this.noun);
    this.prevButton.addEventListener('click', function () { self.move(-1); });
    this.nextButton = element('button', 'btn-icon', '↓');
    this.nextButton.type = 'button';
    this.nextButton.setAttribute('aria-label', 'Next ' + this.noun);
    this.nextButton.addEventListener('click', function () { self.move(1); });
    this.positionEl = element('span', 'drawer-pos dim');
    var close = element('button', 'btn-icon drawer-close', '✕');
    close.type = 'button';
    close.setAttribute('aria-label', 'Close details');
    close.addEventListener('click', function () { self.closeDrawer(); });
    head.appendChild(this.prevButton);
    head.appendChild(this.nextButton);
    head.appendChild(this.positionEl);
    head.appendChild(close);

    var title = element('div', 'drawer-title');
    var titleText = element('div', 'drawer-title-text');
    this.titleEl = element('h2', 'key');
    this.capturedEl = element('span', 'captured');
    titleText.appendChild(this.titleEl);
    titleText.appendChild(this.capturedEl);
    this.actionsEl = element('div', 'drawer-actions');
    title.appendChild(titleText);
    title.appendChild(this.actionsEl);

    this.noticeEl = element('div', 'drawer-notice');
    this.noticeEl.setAttribute('aria-live', 'polite');
    this.bodyEl = element('div', 'drawer-body');

    drawer.appendChild(head);
    drawer.appendChild(title);
    drawer.appendChild(this.noticeEl);
    drawer.appendChild(this.bodyEl);
  };

  ListView.prototype.current = function () {
    var row = this.find(this.selectedId);
    var ended = this.hasData && !this.message && !row;
    if (row) this.lastRow = row;
    return { row: row || this.lastRow, ended: ended };
  };

  ListView.prototype.paintDrawerHead = function () {
    if (!this.open) return;
    setCaptured(this.capturedEl, this.capturedAt, this.stale);
  };

  ListView.prototype.paintDrawer = function () {
    var showing = this.open && this.selectedId !== null;
    this.drawerEl.hidden = !showing;
    if (this.split) this.split.classList.toggle('has-drawer', showing);
    if (!showing) {
      this.bodySig = this.actionSig = this.noticeSig = null;
      return;
    }

    var state = this.current();
    var row = state.row;

    this.titleEl.textContent = row && this.titleOf ? this.titleOf(row) : this.selectedId;
    this.titleEl.title = this.selectedId;
    this.paintDrawerHead();

    var index = -1;
    for (var i = 0; i < this.visible.length; i++) {
      if (this.rowId(this.visible[i]) === this.selectedId) { index = i; break; }
    }
    this.positionEl.textContent = index >= 0 ? (index + 1) + ' of ' + this.visible.length : '';
    this.prevButton.disabled = this.visible.length === 0 || index === 0;
    this.nextButton.disabled = this.visible.length === 0 || index === this.visible.length - 1;

    var bodySig = (row ? this.bodyKey(row) : '') + '|' + state.ended + '|' + this.hasData;
    if (bodySig !== this.bodySig) {
      this.bodySig = bodySig;
      this.bodyEl.innerHTML = '';
      this.drawerEl.classList.toggle('ended', state.ended);
      if (row) this.renderBody(row, this.bodyEl);
      else if (!this.hasData) this.bodyEl.appendChild(element('p', 'loading', 'Reading…'));
    }

    this.paintActions(row, state.ended);
    this.paintNotice(state.ended);
  };

  ListView.prototype.actionDefs = function (row, ended) {
    if (!row || ended || !this.actions || this.isErrorRow(row)) return [];
    return this.actions(row) || [];
  };

  ListView.prototype.paintActions = function (row, ended) {
    var self = this;
    // A confirm or a request in progress owns the buttons until it ends.
    if (this.action && (this.action.confirming || this.action.busy)) return;

    var defs = this.actionDefs(row, ended);
    var sig = this.selectedId + '|' + defs.map(function (def) {
      return def.key + ':' + def.available + ':' + (def.reason || '');
    }).join('|');
    if (sig === this.actionSig) return;
    this.actionSig = sig;

    this.actionsEl.innerHTML = '';
    defs.forEach(function (def) {
      if (def.available) {
        var button = element('button', 'btn-danger', def.label);
        button.type = 'button';
        button.dataset.key = def.key;
        button.addEventListener('click', function () { self.beginConfirm(def.key); });
        self.actionsEl.appendChild(button);
      } else if (def.reason) {
        self.actionsEl.appendChild(element('span', 'action-reason dim', def.reason));
      }
    });
  };

  ListView.prototype.beginConfirm = function (key) {
    this.action = { key: key, confirming: true, busy: false, outcome: null };
    this.noticeSig = null;
    // The confirm block holds the only live action button until it closes.
    var buttons = this.actionsEl.querySelectorAll('button');
    for (var i = 0; i < buttons.length; i++) buttons[i].disabled = true;
    this.paintDrawer();
    var keep = this.noticeEl.querySelector('.confirm-keep');
    if (keep) keep.focus();
  };

  /** Esc, or the Keep button: the confirm closes and nothing is sent. */
  ListView.prototype.keep = function () {
    if (!this.action || !this.action.confirming || this.action.busy) return;
    var key = this.action.key;
    this.action = null;
    this.actionSig = null;
    this.noticeSig = null;
    this.paintDrawer();
    var button = this.actionsEl.querySelector('[data-key="' + key + '"]');
    if (button) button.focus();
  };

  ListView.prototype.confirmAction = function () {
    var self = this;
    var state = this.current();
    var defs = this.actionDefs(state.row, state.ended);
    var def = null;
    for (var i = 0; i < defs.length; i++) if (defs[i].key === this.action.key) def = defs[i];
    if (!def || !def.available) {
      this.action = { key: this.action.key, confirming: false, busy: false,
        outcome: { tone: 'warn', text: 'This ' + this.noun + ' changed before the request was sent. Nothing was sent.' } };
      this.actionSig = this.noticeSig = null;
      this.paintDrawer();
      return;
    }

    var selected = this.selectedId;
    this.action.busy = true;
    this.noticeSig = null;
    this.paintNotice(state.ended);

    def.run(state.row).then(function (outcome) {
      if (self.selectedId !== selected) return;
      self.action = { key: def.key, confirming: false, busy: false, outcome: outcome };
      self.actionSig = self.noticeSig = null;
      self.paintDrawer();
      var actions = self.actionsEl.querySelector('button');
      if (actions) actions.focus();
      else self.drawerEl.querySelector('.drawer-close').focus();
    });
  };

  ListView.prototype.paintNotice = function (ended) {
    var self = this;
    var action = this.action;
    var sig = (action ? [action.key, action.confirming, action.busy, action.outcome ? action.outcome.text : ''].join('|') : '') + '|' + ended;
    if (sig === this.noticeSig) return;
    this.noticeSig = sig;

    this.noticeEl.innerHTML = '';

    if (action && action.confirming) {
      var state = this.current();
      var defs = this.actionDefs(state.row, state.ended);
      var def = null;
      for (var i = 0; i < defs.length; i++) if (defs[i].key === action.key) def = defs[i];

      var block = element('div', 'confirm');
      block.setAttribute('role', 'group');
      block.setAttribute('aria-label', 'Confirm');
      if (def) {
        block.appendChild(element('strong', null, def.confirm.title));
        def.confirm.lines.forEach(function (line) { block.appendChild(element('p', null, line)); });
      } else {
        block.appendChild(element('strong', null, 'This ' + this.noun + ' has ended. Nothing will be sent.'));
      }

      var buttons = element('div', 'confirm-buttons');
      if (def) {
        var go = element('button', 'btn-danger btn-danger-solid confirm-go', action.busy ? 'Sending…' : def.confirm.button);
        go.type = 'button';
        go.disabled = action.busy;
        go.addEventListener('click', function () { self.confirmAction(); });
        buttons.appendChild(go);
      }
      var keep = element('button', 'btn-quiet confirm-keep', 'Keep');
      keep.type = 'button';
      keep.disabled = action.busy;
      keep.addEventListener('click', function () { self.keep(); });
      buttons.appendChild(keep);
      block.appendChild(buttons);
      this.noticeEl.appendChild(block);
    } else if (action && action.outcome) {
      var line = element('div', 'outcome outcome-' + action.outcome.tone);
      line.appendChild(element('span', 'dot dot-' + (action.outcome.tone === 'ok' ? 'ok' : action.outcome.tone === 'bad' ? 'bad' : 'warn')));
      line.appendChild(element('span', null, action.outcome.text));
      this.noticeEl.appendChild(line);
    }

    if (ended) {
      this.noticeEl.appendChild(element('p', 'ended-line', this.goneText));
    }
  };

  // ── Router ───────────────────────────────────────────────────────────────

  var VIEW_NAMES = ['overview', 'activity', 'slow-queries', 'top-statements', 'metrics', 'cluster', 'databases', 'indexes', 'backups', 'settings'];
  var TABS = { activity: ['transactions', 'statements', 'connections'], cluster: ['members', 'partitions'], settings: ['variables', 'overlay'] };

  function parseHash() {
    var raw = (window.location.hash || '').replace(/^#\/?/, '');
    var parts = raw.split('/').map(function (part) {
      try { return decodeURIComponent(part); } catch (e) { return part; }
    });

    var view = parts[0];
    if (VIEW_NAMES.indexOf(view) < 0) return { view: 'overview', tab: null, id: null, unknown: raw !== '' && raw !== 'overview' };

    // The database takes the place of a tab: #/indexes/{database}/{row}.
    if (view === 'indexes') return { view: view, tab: parts[1] || null, id: parts[2] ? parts.slice(2).join('/') : null };

    var tabs = TABS[view];
    if (tabs) {
      var named = tabs.indexOf(parts[1]) >= 0;
      // #/cluster/{endpoint} is a link to a member from before the view had tabs.
      if (view === 'cluster' && !named && parts[1]) return { view: view, tab: 'members', id: parts.slice(1).join('/') };
      return { view: view, tab: named ? parts[1] : tabs[0], id: named && parts[2] ? parts.slice(2).join('/') : null };
    }
    return { view: view, tab: null, id: parts[1] ? parts.slice(1).join('/') : null };
  }

  function hashFor(route) {
    var hash = '#/' + route.view;
    if (route.tab) hash += '/' + encodeURIComponent(route.tab);
    if (route.id) hash += '/' + encodeURIComponent(route.id);
    return hash;
  }

  var views = {};
  var currentRoute = null;

  /**
   * The drawer's row lives in the hash, so a reload or a shared link reopens
   * it. Selecting a row replaces the history entry instead of adding one: Back
   * goes to the previous view, not through every row the arrow keys visited.
   */
  function replaceRouteId(view, tab, id) {
    if (!currentRoute || currentRoute.view !== view) return;
    currentRoute = { view: view, tab: tab, id: id };
    window.history.replaceState(null, '', hashFor(currentRoute));
  }

  function route() {
    var next = parseHash();
    if (next.unknown) {
      window.history.replaceState(null, '', '#/overview');
    }

    var previous = currentRoute;
    var viewChanged = !previous || previous.view !== next.view;
    currentRoute = next;

    if (viewChanged) {
      if (previous && views[previous.view]) {
        views[previous.view].section.hidden = true;
        views[previous.view].deactivate();
      }

      var target = views[next.view];
      target.section.hidden = false;

      var links = document.querySelectorAll('.side-nav a');
      for (var i = 0; i < links.length; i++) {
        if (links[i].dataset.view === next.view) links[i].setAttribute('aria-current', 'page');
        else links[i].removeAttribute('aria-current');
      }

      target.activate();
      document.title = target.title + ' · CamusDB';

      // Move focus to the new view's heading on navigation, not on first load.
      if (previous) {
        var heading = target.section.querySelector('h1');
        if (heading) {
          heading.tabIndex = -1;
          heading.focus({ preventScroll: true });
        }
        window.scrollTo(0, 0);
      }
    }

    views[next.view].applyRoute(next);
    closeSideIfOverlay();
  }

  function activeView() { return currentRoute ? views[currentRoute.view] : null; }

  // ── Sidebar ──────────────────────────────────────────────────────────────

  var narrow = window.matchMedia('(max-width: 900px)');

  function sideToggle() { return document.getElementById('side-toggle'); }

  function paintSideToggle() {
    var button = sideToggle();
    if (!button) return;
    var expanded = narrow.matches
      ? document.getElementById('app').classList.contains('side-open')
      : document.documentElement.getAttribute('data-side') !== 'collapsed';
    button.setAttribute('aria-expanded', expanded ? 'true' : 'false');
    button.setAttribute('aria-label', narrow.matches
      ? (expanded ? 'Close the sidebar' : 'Open the sidebar')
      : (expanded ? 'Collapse the sidebar' : 'Expand the sidebar'));
  }

  // Closes the narrow sidebar panel. Escape and the backdrop pass returnFocus, so keyboard focus
  // moves from a link of the closed panel back to the toggle that opened it. Navigation passes
  // nothing, because the router focuses the new view's heading.
  function closeSideIfOverlay(returnFocus) {
    var app = document.getElementById('app');
    if (!app || !app.classList.contains('side-open')) return false;
    var hadFocus = returnFocus === true && document.activeElement &&
      document.activeElement.closest && document.activeElement.closest('.side');
    app.classList.remove('side-open');
    document.getElementById('side-backdrop').hidden = true;
    paintSideToggle();
    if (hadFocus) sideToggle().focus();
    return true;
  }

  function wireSidebar() {
    var button = sideToggle();
    if (!button) return;

    button.addEventListener('click', function () {
      if (narrow.matches) {
        var app = document.getElementById('app');
        var open = !app.classList.contains('side-open');
        app.classList.toggle('side-open', open);
        document.getElementById('side-backdrop').hidden = !open;
        if (open) {
          var first = document.querySelector('.side-nav a[aria-current]') || document.querySelector('.side-nav a');
          if (first) first.focus();
        }
      } else {
        var collapsed = document.documentElement.getAttribute('data-side') === 'collapsed';
        if (collapsed) document.documentElement.removeAttribute('data-side');
        else document.documentElement.setAttribute('data-side', 'collapsed');
        writePref('camus-side', collapsed ? 'expanded' : 'collapsed');
      }
      paintSideToggle();
    });

    document.getElementById('side-backdrop').addEventListener('click', function () { closeSideIfOverlay(true); });

    var onChange = function () { closeSideIfOverlay(); paintSideToggle(); };
    if (narrow.addEventListener) narrow.addEventListener('change', onChange);
    else if (narrow.addListener) narrow.addListener(onChange);
    paintSideToggle();
  }

  // ── Keyboard ─────────────────────────────────────────────────────────────

  function wireKeyboard() {
    document.addEventListener('keydown', function (event) {
      var target = event.target;
      var typing = target && (target.tagName === 'INPUT' || target.tagName === 'TEXTAREA' ||
        target.tagName === 'SELECT' || target.isContentEditable);
      var view = activeView();
      var list = view && view.list ? view.list() : null;

      if (event.key === 'Escape') {
        if (closeSideIfOverlay(true)) { event.preventDefault(); return; }
        if (list && list.action && list.action.confirming) {
          list.keep();
          event.preventDefault();
          return;
        }
        if (typing && target.value) return;            // the browser clears the search box
        if (list && list.open) {
          list.closeDrawer();
          event.preventDefault();
        }
        return;
      }

      if (typing || event.altKey || event.ctrlKey || event.metaKey) return;

      if (event.key === '/') {
        var search = view && view.search;
        if (search) {
          search.focus();
          search.select();
          event.preventDefault();
        }
        return;
      }

      if (!list) return;
      if (list.action && list.action.confirming) return;

      if (event.key === 'ArrowDown' || event.key === 'j') {
        list.move(1);
        event.preventDefault();
      } else if (event.key === 'ArrowUp' || event.key === 'k') {
        list.move(-1);
        event.preventDefault();
      } else if (event.key === 'Enter') {
        // Enter on a button, link or tab keeps its own meaning; anywhere else it opens the drawer.
        if (!(target.closest && target.closest('a, button, input, select, textarea, [role="tab"]'))) {
          list.openSelected();
          event.preventDefault();
        }
      }
    });
  }

  // ── Shared state ─────────────────────────────────────────────────────────

  var summary = null;                    // the last /v1/dashboard/summary payload

  // ── Top bar and node band ────────────────────────────────────────────────

  function statusOf(body) {
    if (body.commitStalled) return stateSpan('bad', 'Replication stalled');
    if (body.ready) return stateSpan('ok', 'Ready');
    if (body.initialized) return stateSpan('warn', 'Not serving');
    return stateSpan('warn', 'Starting');
  }

  function renderTopBar(body) {
    document.getElementById('top-endpoint').textContent = body.localEndpoint || 'this node';

    var role = document.getElementById('top-role');
    role.innerHTML = '';
    if (body.localRole) role.appendChild(element('span', 'pill', body.localRole));

    var status = document.getElementById('top-status');
    status.innerHTML = '';
    status.appendChild(statusOf(body));

    var user = document.getElementById('top-user');
    if (user) user.textContent = body.signedInAs || '';

    var version = document.getElementById('side-version');
    if (version) version.textContent = body.version ? 'Version ' + body.version : '';
  }

  function renderBand(body) {
    var head = document.getElementById('band-head');
    head.innerHTML = '';
    head.appendChild(element('h1', null, body.localEndpoint || 'this node'));
    if (body.localRole) head.appendChild(element('span', 'pill', body.localRole));
    head.appendChild(statusOf(body));

    // An account that is not a superuser and holds no MONITOR gets the node's own fields as null:
    // those are left out of the band rather than shown as "off" or zero.
    var meta = document.getElementById('band-meta');
    meta.innerHTML = '';
    [
      ['Cluster mode', body.clusterMode == null ? null : (body.clusterMode ? 'on' : 'off')],
      ['Authentication', body.authenticationEnabled ? 'on' : 'off'],
      ['Version', body.canReadPrivileged ? (body.version || 'unknown') : null],
      ['Uptime', body.uptimeSeconds == null ? null : uptime(body.uptimeSeconds)],
      ['Data directory', body.canReadPrivileged ? (body.dataDirectory || 'unset') : null],
    ].forEach(function (pair) {
      if (pair[1] === null) return;
      var item = element('span');
      item.appendChild(document.createTextNode(pair[0] + ' '));
      item.appendChild(element('b', null, pair[1]));
      meta.appendChild(item);
    });

    var strip = document.getElementById('band-strip');
    strip.innerHTML = '';
    if (!body.canReadPrivileged) return;
    [
      ['In-flight requests', number(body.inFlightRequests), 'Foreground data requests now executing'],
      ['Open transactions', number(body.activeTransactions), 'Explicit sessions on this node'],
      ['Prepared statements', number(body.preparedStatements), bytes(body.preparedStatementBytes) + ' retained'],
      ['Hosted partitions', number(body.hostedPartitions), body.clusterMode ? 'Served by this node' : 'Single node'],
    ].forEach(function (stat) {
      var cell = element('div');
      cell.appendChild(element('dt', null, stat[0]));
      cell.appendChild(element('dd', null, stat[1]));
      cell.appendChild(element('small', null, stat[2]));
      strip.appendChild(cell);
    });
  }

  function renderClusterTile(body) {
    var value = document.getElementById('tile-cluster');
    var note = document.getElementById('tile-cluster-note');
    value.innerHTML = '';
    value.appendChild(statusOf(body));
    if (body.clusterMode == null) note.textContent = '';
    else note.textContent = body.clusterMode
      ? (body.localRole || 'Member') + ' · ' + number(body.hostedPartitions) + ' hosted partitions'
      : 'Single node';
  }

  function summaryFailed(failure) {
    var status = document.getElementById('top-status');
    status.innerHTML = '';
    status.appendChild(stateSpan('warn', 'Not answering'));
    status.title = (failure && failure.message) || 'The node did not answer.';
  }

  // ── Node resources ───────────────────────────────────────────────────────

  /**
   * Formats the values of one tile. The node sends -1 for a value it could not
   * read, with the reason in `errors` under the field's path. Such a value is a
   * dash, and its reason is kept once for the tile's last line: a failed disk
   * probe gives the same reason for every size of the volume.
   */
  function ResourceReader(errors) {
    this.errors = errors || [];
    this.reasons = [];
  }

  ResourceReader.prototype.read = function (value, field, format) {
    if (typeof value === 'number' && value >= 0) return format(value);
    var reasons = this.reasons;
    this.errors.forEach(function (error) {
      if (error.field === field && reasons.indexOf(error.message) < 0) reasons.push(error.message);
    });
    return '—';
  };

  /** part / total, or null when either is unknown. */
  function shareOf(part, total) { return part >= 0 && total > 0 ? part / total : null; }

  function percentOf(share) { return number(share * 100, 1) + '%'; }

  function resourceTile(label, value, unit, state, notes) {
    var tile = element('div', 'tile');
    tile.appendChild(element('span', 'eyebrow', label));
    var headline = element('span', 'tile-value num', value);
    if (unit && value !== '—') headline.appendChild(element('small', null, ' ' + unit));
    tile.appendChild(headline);
    if (state) tile.appendChild(state);
    notes.forEach(function (note) { tile.appendChild(element('span', 'tile-note', note)); });
    return tile;
  }

  /** The state of a volume, or null when there is nothing to act on. `word` is the short form for a table. */
  function diskCondition(disk) {
    if (disk.belowWatermark) {
      return { kind: 'bad', word: 'writes blocked', text: 'Writes are blocked: below the free-space watermark (CADB0536)' };
    }
    if (disk.minFreeDiskBytes > 0 && disk.availableBytes >= 0 &&
        disk.availableBytes < disk.minFreeDiskBytes * LOW_SPACE_FACTOR) {
      return { kind: 'warn', word: 'low', text: 'Low: less than ' + LOW_SPACE_FACTOR + '× the write watermark' };
    }
    var usedShare = shareOf(disk.usedBytes, disk.totalBytes);
    if (usedShare !== null && usedShare >= DISK_USED_WARN_SHARE) {
      return { kind: 'warn', word: 'nearly full', text: 'Nearly full' };
    }
    return null;
  }

  function diskState(disk) {
    var condition = diskCondition(disk);
    return condition ? stateSpan(condition.kind, condition.text) : null;
  }

  // The write gate watches the data volume only.
  function watermarkText(disk) {
    if (disk.role === 'wal') return 'no write watermark';
    return 'write watermark ' + (disk.minFreeDiskBytes > 0 ? bytes(disk.minFreeDiskBytes) : 'off');
  }

  function diskTile(disk, errors) {
    var reader = new ResourceReader(errors);
    var isWal = disk.role === 'wal';

    function size(value, field) { return reader.read(value, 'disks[' + disk.role + '].' + field, bytes); }

    var available = size(disk.availableBytes, 'available_bytes');
    var used = size(disk.usedBytes, 'used_bytes');
    var total = size(disk.totalBytes, 'total_bytes');
    var engine = size(disk.engineBytes, 'engine_bytes');
    var usedShare = shareOf(disk.usedBytes, disk.totalBytes);

    return resourceTile(isWal ? 'Disk (Raft log)' : 'Disk (data)', available, 'available', diskState(disk), [
      usedShare === null ? 'Used ' + used + ' of ' + total : percentOf(usedShare) + ' used of ' + total,
      'Engine files ' + engine + ' · ' + watermarkText(disk),
      orDash(disk.path),
    ].concat(reader.reasons));
  }

  function cpuTile(cpu, errors) {
    var reader = new ResourceReader(errors);

    function load(value, field) {
      return reader.read(value, 'cpu.' + field, function (known) { return number(known, 2); });
    }

    var percent = reader.read(cpu.processCpuPercent, 'cpu.process_cpu_percent', function (known) { return number(known, 1) + '%'; });
    var averaged = cpu.processCpuWindowMs >= 0 ? ', average over ' + span(cpu.processCpuWindowMs) : '';

    return resourceTile('CPU', percent, 'of the node', null, [
      number(cpu.processorCount) + (cpu.processorCount === 1 ? ' processor' : ' processors') + averaged,
      'Host load ' + load(cpu.loadAverage1m, 'load_average_1m') + ' / ' +
        load(cpu.loadAverage5m, 'load_average_5m') + ' / ' +
        load(cpu.loadAverage15m, 'load_average_15m') + ' (1, 5, 15 min)',
    ].concat(reader.reasons));
  }

  function memoryTile(memory, errors) {
    var reader = new ResourceReader(errors);

    function size(value, field) { return reader.read(value, 'memory.' + field, bytes); }

    var workingSet = size(memory.processWorkingSetBytes, 'process_working_set_bytes');
    var total = size(memory.hostTotalBytes, 'host_total_bytes');
    var heap = size(memory.gcHeapBytes, 'gc_heap_bytes');
    var share = shareOf(memory.processWorkingSetBytes, memory.hostTotalBytes);

    // 0 is the node's value for "no limit is in force".
    var limit = memory.gcMemoryLimitBytes === 0 ? 'no limit'
      : 'limit ' + size(memory.gcMemoryLimitBytes, 'gc_memory_limit_bytes');

    return resourceTile('Memory', workingSet, 'working set', null, [
      share === null ? 'Of ' + total + ' total' : percentOf(share) + ' of ' + total,
      'Managed heap ' + heap + ' · ' + limit,
    ].concat(reader.reasons));
  }

  function createNodeResources() {
    var host = document.getElementById('node-resources');
    var captured = document.getElementById('node-resources-captured');
    var drawn = false;

    function replaceWith(nodes) {
      host.innerHTML = '';
      nodes.forEach(function (node) { host.appendChild(node); });
    }

    return new Poller({
      url: '/v1/dashboard/node-stats',
      intervalMs: NODE_STATS_INTERVAL_MS,
      onData: function (body) {
        var tiles = body.disks.map(function (disk) { return diskTile(disk, body.errors); });
        tiles.push(cpuTile(body.cpu, body.errors), memoryTile(body.memory, body.errors));
        replaceWith(tiles);
        drawn = true;
        setCaptured(captured, Date.now(), false);
      },
      onFail: function (failure) {
        // The refusal decides, so the tiles do not depend on the summary's flag.
        if (failure.status === 403) {
          replaceWith([box('Superuser or MONITOR only', ' Disk, CPU and memory of this node.')]);
          captured.removeAttribute('data-at');
          captured.textContent = '';
          return;
        }
        if (drawn) {
          setCaptured(captured, null, true);
          return;
        }
        replaceWith([box('Not refreshing', ' ' + (failure.message || 'The node did not answer.'))]);
      },
    });
  }

  // ── Overview ─────────────────────────────────────────────────────────────

  function createOverview() {
    var section = document.getElementById('view-overview');
    var resources = createNodeResources();

    var activity = new Poller({
      url: '/v1/dashboard/activity?scope=node',
      intervalMs: ACTIVITY_INTERVAL_MS,
      onData: function (body) {
        var transactions = (body.transactions.rows || []).filter(function (row) { return !row.error; });
        var statements = (body.statements.rows || []).filter(function (row) { return !row.error; });

        document.getElementById('tile-transactions').textContent =
          number(transactions.length + (body.transactions.omitted || 0));
        var withWrites = transactions.filter(function (row) { return row.state === 'idle' && row.modifiedKeys > 0; }).length;
        document.getElementById('tile-transactions-note').textContent =
          body.transactions.failure ? body.transactions.failure.message
            : withWrites > 0 ? withWrites + ' idle with writes' : 'None idle with writes';

        document.getElementById('tile-statements').textContent =
          body.statementsListed ? number(statements.length + (body.statements.omitted || 0)) : '—';
        var longest = statements.reduce(function (max, row) { return Math.max(max, row.elapsedMs || 0); }, 0);
        document.getElementById('tile-statements-note').textContent =
          !body.statementsListed ? 'The statement list is switched off'
            : body.statements.failure ? body.statements.failure.message
              : statements.length > 0 ? 'Longest ' + span(longest) : 'Nothing running';
      },
      onFail: function (failure) {
        document.getElementById('tile-transactions-note').textContent = failure.message || 'Not refreshing';
        document.getElementById('tile-statements-note').textContent = failure.message || 'Not refreshing';
      },
    });

    var slow = new Poller({
      url: '/v1/dashboard/slow-queries',
      intervalMs: 15000,
      onData: function (body) {
        var host = document.getElementById('tile-slow');
        host.innerHTML = '';
        if (!body.logEnabled) {
          host.appendChild(box('The slow query log is switched off', ' Run SET CLUSTER SETTING slow_query_log_enabled = true to turn it on.'));
          return;
        }
        var rows = (body.rows || []).slice(0, 5);
        if (rows.length === 0) {
          host.appendChild(box('Nothing slow recorded', ' No statement has crossed ' + number(body.thresholdMs) + ' ms on this node.'));
          return;
        }
        var table = element('table', 'list compact');
        var tbody = element('tbody');
        rows.forEach(function (entry) {
          var tr = element('tr', 'selectable');
          tr.appendChild(td('dim', clockOf(entry.startedAt)));
          tr.appendChild(td('r num', span(entry.durationMs)));
          tr.appendChild(td('key sql', entry.sql + (entry.truncated ? ' …' : ''), entry.sql));
          tr.addEventListener('click', function () { window.location.hash = '#/slow-queries/' + entry.seq; });
          tbody.appendChild(tr);
        });
        table.appendChild(tbody);
        host.appendChild(table);
      },
      onFail: function (failure) {
        var host = document.getElementById('tile-slow');
        host.innerHTML = '';
        host.appendChild(failure.status === 403
          ? box('Superuser or MONITOR only', ' The slow query log carries other users\' SQL text.')
          : box('Not refreshing', ' ' + (failure.message || 'The node did not answer.')));
      },
    });

    return {
      section: section,
      title: 'Overview',
      search: null,
      activate: function () { activity.start(); resources.start(); slow.start(); },
      deactivate: function () { activity.stop(); resources.stop(); slow.stop(); },
      applyRoute: function () { },
      list: function () { return null; },
    };
  }

  // ── Activity ─────────────────────────────────────────────────────────────

  /** One plain line per outcome code of a cancel or a kill. */
  var OUTCOMES = {
    CADB0566: { tone: 'warn', text: 'No open transaction has this id: it has ended, or it is not yours to see.' },
    CADB0568: { tone: 'warn', text: 'Killed: it runs no further statement and cannot commit. Its rollback is still running and frees the locks when it ends.' },
    CADB0569: { tone: 'bad', text: 'Killed, but its rollback failed. Its locks are freed when its session expires.' },
    CADB0501: { tone: 'warn', text: 'It committed first, or a commit owns it now: the kill did not end it.' },
    CADB0567: { tone: 'bad', text: 'The node that owns this transaction did not answer. It may still be open; try again.' },
    CADB0551: { tone: 'warn', text: 'No running statement has this id: it has ended, or it is not yours to see.' },
    CADB0552: { tone: 'warn', text: 'This statement cannot be cancelled: it is a write or a schema change, or its parse has not ended.' },
    CADB0553: { tone: 'bad', text: 'The node that runs this statement did not answer. Try again.' },
  };

  function outcomeOfFailure(failure) {
    if (failure && failure.handled) return { tone: 'warn', text: 'Your session ended. Sign in again.' };
    if (failure && OUTCOMES[failure.code]) return OUTCOMES[failure.code];
    return { tone: 'bad', text: (failure && failure.message) || 'The node did not answer.' };
  }

  function createActivity() {
    var section = document.getElementById('view-activity');
    var body = document.getElementById('activity-body');
    var search = document.getElementById('activity-search');
    var scope = 'node';
    var tab = 'transactions';
    var data = null;
    var clusterReads = 0;
    var clusterQueue = Promise.resolve();
    var clusterFetchedAt = null;
    var connectionData = null;
    var connectionsBusy = false;
    var connectionsFetchedAt = null;
    var showPeers = false;

    function inCluster() { return scope === 'cluster'; }

    function route(id) { replaceRouteId('activity', tab, id); }

    function goTo(targetTab, id) { window.location.hash = hashFor({ view: 'activity', tab: targetTab, id: id }); }

    function transactionRowFor(id) {
      return data ? (data.transactions.rows || []).filter(function (row) { return row.transactionId === id; })[0] || null : null;
    }

    function killTransaction(id) {
      return postJson('/v1/dashboard/transactions/kill', { transactionId: id }).then(function () {
        refresh();
        return { tone: 'ok', text: 'Killed. The transaction was rolled back and its locks are free. Its client\'s next statement fails with CADB0565.' };
      }, function (failure) {
        refresh();
        return outcomeOfFailure(failure);
      });
    }

    function killConfirm(row) {
      var lines = [
        'Owner ' + (row.user || 'not recorded (authentication off)') + ' on database ' + orDash(row.database) +
          (row.node ? ', node ' + row.node : '') + '.',
        'Open ' + span(row.ageMs) + ', idle ' + span(row.idleMs) + '. Its ' + number(row.modifiedKeys) +
          ' modified keys are rolled back' + (row.holdsDdlLock ? ', and the DDL lock it holds is released.' : '.'),
        'Its client\'s next statement fails with CADB0565.',
      ];
      return { title: 'Kill transaction ' + shortId(row.transactionId) + '?', lines: lines, button: 'Kill transaction' };
    }

    function stateWord(row) {
      var kind = row.state === 'running' ? 'ok' : row.state === 'idle' ? 'idle' : 'warn';
      return stateSpan(kind, row.state || '—');
    }

    function idleWithWrites(row) { return row.state === 'idle' && row.modifiedKeys > 0; }

    var transactions = new ListView({
      noun: 'transaction',
      table: document.getElementById('transactions-table'),
      drawer: document.getElementById('transactions-drawer'),
      rowId: function (row) { return row.error ? 'error:' + row.node : row.transactionId; },
      isErrorRow: function (row) { return !!row.error; },
      errorText: function (row) { return row.node + ' did not answer: ' + row.error; },
      titleOf: function (row) { return row.error ? row.node : 'Transaction ' + shortId(row.transactionId); },
      searchText: function (row) {
        return [row.transactionId, row.node, row.user, row.database, row.state, row.clientAddress, row.lastSql, row.error].join(' ');
      },
      sort: { key: 'idle', dir: 'desc' },
      rowClass: function (row) { return row.holdsDdlLock || idleWithWrites(row) ? 'row-flag' : null; },
      emptyTitle: 'No open transaction',
      emptyText: 'Explicit transactions appear here while they are open. Autocommit statements are on the Statements tab.',
      columns: [
        { key: 'id', label: 'Transaction', value: function (r) { return r.transactionId; },
          cell: function (r) { return td('key', shortId(r.transactionId), r.transactionId); } },
        { key: 'node', label: 'Node', visible: inCluster, value: function (r) { return r.node; },
          cell: function (r) { return td('key dim', r.node); } },
        { key: 'state', label: 'State', value: function (r) { return r.state; },
          cell: function (r) {
            var cell = element('td');
            cell.appendChild(stateWord(r));
            if (idleWithWrites(r)) cell.appendChild(mark('idle with writes'));
            return cell;
          } },
        { key: 'idle', label: 'Idle', align: 'right', firstDir: 'desc', value: function (r) { return r.idleMs; },
          cell: function (r) { return td('r num', span(r.idleMs)); } },
        { key: 'age', label: 'Age', align: 'right', firstDir: 'desc', value: function (r) { return r.ageMs; },
          cell: function (r) { return td('r num', span(r.ageMs)); } },
        { key: 'keys', label: 'Modified keys', align: 'right', firstDir: 'desc', value: function (r) { return r.modifiedKeys; },
          cell: function (r) { return td('r num', number(r.modifiedKeys)); } },
        { key: 'ddl', label: 'DDL lock', firstDir: 'desc', value: function (r) { return r.holdsDdlLock; },
          cell: function (r) {
            var cell = element('td');
            if (r.holdsDdlLock) cell.appendChild(mark('DDL lock'));
            else cell.textContent = '—';
            return cell;
          } },
        { key: 'user', label: 'User', value: function (r) { return r.user; },
          cell: function (r) { return td('dim', orDash(r.user)); } },
        { key: 'database', label: 'Database', value: function (r) { return r.database; },
          cell: function (r) { return td('key', orDash(r.database)); } },
      ],
      renderBody: function (row, host) {
        if (row.error) {
          host.appendChild(kv([['Node', row.node]]));
          host.appendChild(box('This node did not answer', ' ' + row.error));
          return;
        }
        host.appendChild(kv([
          ['Transaction id', row.transactionId],
          ['State', stateWord(row)],
          ['Node', row.node],
          ['Database', row.database],
          ['User', row.user],
          ['Client address', row.clientAddress],
          ['Transport', row.transport],
          ['Isolation', row.isolation],
          ['Locking', row.locking],
          ['Mode', row.mode],
          ['Started', dateTimeOf(row.startedAt)],
          ['Age', span(row.ageMs)],
          ['Idle', span(row.idleMs)],
          ['Modified keys', number(row.modifiedKeys)],
          ['Holds DDL lock', yesNo(row.holdsDdlLock)],
          ['Running statement', row.queryId
            ? linkButton(shortId(row.queryId, '#'), function () { goTo('statements', row.queryId); })
            : '—'],
        ]));
        host.appendChild(element('h3', 'drawer-sub', 'Last statement'));
        host.appendChild(row.lastSql ? sqlBlock(row.lastSql, row.lastSqlTruncated) : element('p', 'dim', 'No statement yet.'));
      },
      actions: function (row) {
        if (row.state === 'finalizing') return [{ key: 'kill', available: false, reason: 'A commit or rollback owns it; a kill cannot end it.' }];
        if (row.state === 'killing') return [{ key: 'kill', available: false, reason: 'Being killed; its rollback is running.' }];
        return [{
          key: 'kill', label: 'Kill transaction', available: true,
          confirm: killConfirm(row),
          run: function (target) { return killTransaction(target.transactionId); },
        }];
      },
      onRoute: route,
    });

    var statements = new ListView({
      noun: 'statement',
      table: document.getElementById('statements-table'),
      drawer: document.getElementById('statements-drawer'),
      rowId: function (row) { return row.error ? 'error:' + row.node : row.queryId; },
      isErrorRow: function (row) { return !!row.error; },
      errorText: function (row) { return row.node + ' did not answer: ' + row.error; },
      titleOf: function (row) { return row.error ? row.node : 'Statement ' + shortId(row.queryId, '#'); },
      searchText: function (row) {
        return [row.queryId, row.node, row.user, row.database, row.kind, row.phase, row.clientAddress, row.sql, row.error].join(' ');
      },
      sort: { key: 'elapsed', dir: 'desc' },
      emptyTitle: 'Nothing running',
      emptyText: 'Statements appear here while they run. The dashboard\'s own polls are not listed.',
      columns: [
        { key: 'id', label: 'Query', value: function (r) { return r.queryId; },
          cell: function (r) { return td('key', shortId(r.queryId, '#'), r.queryId); } },
        { key: 'node', label: 'Node', visible: inCluster, value: function (r) { return r.node; },
          cell: function (r) { return td('key dim', r.node); } },
        { key: 'phase', label: 'Phase', value: function (r) { return r.phase; },
          cell: function (r) {
            var cell = element('td');
            cell.appendChild(stateSpan(r.cancelRequested ? 'warn' : r.phase === 'executing' ? 'ok' : 'idle',
              r.cancelRequested ? 'cancelling' : orDash(r.phase)));
            return cell;
          } },
        { key: 'elapsed', label: 'Elapsed', align: 'right', firstDir: 'desc', value: function (r) { return r.elapsedMs; },
          cell: function (r) { return td('r num', span(r.elapsedMs)); } },
        { key: 'rows', label: 'Rows', align: 'right', firstDir: 'desc', value: function (r) { return r.rowsReturned; },
          cell: function (r) { return td('r num', number(r.rowsReturned)); } },
        { key: 'kind', label: 'Kind', value: function (r) { return r.kind; },
          cell: function (r) { return td('dim', orDash(r.kind)); } },
        { key: 'user', label: 'User', value: function (r) { return r.user; },
          cell: function (r) { return td('dim', orDash(r.user)); } },
        { key: 'database', label: 'Database', value: function (r) { return r.database; },
          cell: function (r) { return td('key', orDash(r.database)); } },
        { key: 'sql', label: 'SQL', value: function (r) { return r.sql; },
          cell: function (r) { return td('key sql', r.sql || '', r.sql); } },
      ],
      renderBody: function (row, host) {
        if (row.error) {
          host.appendChild(kv([['Node', row.node]]));
          host.appendChild(box('This node did not answer', ' ' + row.error));
          return;
        }
        var transaction;
        if (row.killTransactionId) {
          transaction = linkButton(shortId(row.killTransactionId), function () { goTo('transactions', row.killTransactionId); });
        } else if (row.transactionId) {
          transaction = 'Handle ' + row.transactionId + ' (not an open explicit transaction)';
        } else {
          transaction = 'None';
        }
        host.appendChild(kv([
          ['Query id', row.queryId],
          ['Phase', row.phase],
          ['Node', row.node],
          ['Kind', row.kind],
          ['Elapsed', span(row.elapsedMs)],
          ['Rows returned', number(row.rowsReturned)],
          ['User', row.user],
          ['Database', row.database],
          ['Client address', row.clientAddress],
          ['Transport', row.transport],
          ['Connection', row.connectionId
            ? linkButton(shortId(row.connectionId), function () { goTo('connections', row.connectionId); })
            : '—'],
          ['Isolation', row.isolation],
          ['Started', dateTimeOf(row.startedAt)],
          ['Cancellable', yesNo(row.cancellable)],
          ['Cancel requested', yesNo(row.cancelRequested)],
          ['Transaction', transaction],
        ]));
        host.appendChild(element('h3', 'drawer-sub', 'SQL'));
        host.appendChild(sqlBlock(row.sql, row.sqlTruncated));
      },
      actions: function (row) {
        var defs = [];

        if (row.cancelRequested) {
          defs.push({ key: 'cancel', available: false, reason: 'Cancel requested: the read stops at its next row.' });
        } else if (row.cancellable) {
          defs.push({
            key: 'cancel', label: 'Cancel query', available: true,
            confirm: {
              title: 'Cancel statement ' + shortId(row.queryId, '#') + '?',
              lines: [
                (row.kind || 'The statement') + ' by ' + (row.user || 'an unrecorded user') + ' on ' + orDash(row.database) +
                  ', running ' + span(row.elapsedMs) + '.',
                'The read stops at its next row and its client gets CADB0554. Its transaction stays open.',
              ],
              button: 'Cancel query',
            },
            run: function (target) {
              return postJson('/v1/dashboard/queries/cancel', { queryId: target.queryId }).then(function () {
                refresh();
                return { tone: 'ok', text: 'Cancel requested. The read stops at its next row and its client gets CADB0554.' };
              }, function (failure) {
                refresh();
                return outcomeOfFailure(failure);
              });
            },
          });
        } else {
          defs.push({ key: 'cancel', available: false, reason: 'Cannot be cancelled: a write or a schema change, or its parse has not ended.' });
        }

        if (row.killTransactionId) {
          var owner = transactionRowFor(row.killTransactionId);
          if (owner && (owner.state === 'finalizing' || owner.state === 'killing')) {
            defs.push({ key: 'kill', available: false, reason: 'Its transaction is ' + owner.state + '.' });
          } else {
            defs.push({
              key: 'kill', label: 'Kill its transaction', available: true,
              confirm: owner ? killConfirm(owner) : {
                title: 'Kill transaction ' + shortId(row.killTransactionId) + '?',
                lines: ['Its writes are rolled back and its client\'s next statement fails with CADB0565.'],
                button: 'Kill transaction',
              },
              run: function (target) { return killTransaction(target.killTransactionId); },
            });
          }
        }

        return defs;
      },
      onRoute: route,
    });

    function isPeer(row) { return row.kind === 'peer'; }

    function kindText(row) { return isPeer(row) ? 'node-to-node' : orDash(row.kind); }

    function statementsCounted() { return !!connectionData && connectionData.statementsCounted; }

    function activeText(row) { return statementsCounted() ? number(row.activeStatements) : '—'; }

    function statementsOn(row) {
      return data ? (data.statements.rows || []).filter(function (r) { return r.connectionId === row.connectionId; }) : [];
    }

    var connections = new ListView({
      noun: 'connection',
      table: document.getElementById('connections-table'),
      drawer: document.getElementById('connections-drawer'),
      rowId: function (row) { return row.error ? 'error:' + row.node : row.connectionId; },
      isErrorRow: function (row) { return !!row.error; },
      errorText: function (row) { return row.node + ' did not answer: ' + row.error; },
      titleOf: function (row) { return row.error ? row.node : 'Connection ' + shortId(row.connectionId); },
      searchText: function (row) {
        return [row.connectionId, row.node, row.clientAddress, row.user, row.protocol, kindText(row), row.error].join(' ');
      },
      rowFilter: function (row) { return showPeers || !isPeer(row); },
      // The node's order: running statements first, then the longest idle.
      sort: null,
      goneText: 'This connection is no longer listed: it closed, or it is below the rows shown. The values below are the last ones read.',
      emptyTitle: 'No client connection',
      emptyText: 'Connections to the HTTP, HTTPS and gRPC client ports appear here while they are open.',
      bodyKey: function (row) {
        return JSON.stringify(row) + '|' + statementsCounted() + '|' +
          statementsOn(row).map(function (r) { return r.queryId + ':' + r.elapsedMs; }).join(',');
      },
      columns: [
        // The figures an operator looks for lead the row: with the drawer open, and on a
        // narrow screen, only the first columns are in view.
        { key: 'address', label: 'Client address', value: function (r) { return r.clientAddress; },
          cell: function (r) {
            var cell = td('key', orDash(r.clientAddress) + ' ');
            if (r.carriedThisRequest) cell.appendChild(element('span', 'pill', 'this page'));
            return cell;
          } },
        { key: 'node', label: 'Node', visible: inCluster, value: function (r) { return r.node; },
          cell: function (r) { return td('key dim', r.node); } },
        { key: 'kind', label: 'Kind', visible: function () { return showPeers; }, value: kindText,
          cell: function (r) { return td('dim', kindText(r)); } },
        { key: 'idle', label: 'Idle', align: 'right', firstDir: 'desc', value: function (r) { return r.idleMs; },
          cell: function (r) { return td('r num', span(r.idleMs)); } },
        { key: 'active', label: 'Active statements', align: 'right', firstDir: 'desc', value: function (r) { return r.activeStatements; },
          cell: function (r) { return td('r num', activeText(r)); } },
        { key: 'age', label: 'Age', align: 'right', firstDir: 'desc', value: function (r) { return r.ageMs; },
          cell: function (r) { return td('r num', span(r.ageMs)); } },
        { key: 'user', label: 'User', value: function (r) { return r.user; },
          cell: function (r) { return td('dim', orDash(r.user)); } },
        { key: 'requests', label: 'Requests', align: 'right', firstDir: 'desc', value: function (r) { return r.requests; },
          cell: function (r) { return td('r num', number(r.requests)); } },
        { key: 'protocol', label: 'Protocol', value: function (r) { return r.protocol; },
          cell: function (r) { return td('dim', orDash(r.protocol)); } },
        { key: 'streams', label: 'Open streams', align: 'right', firstDir: 'desc', value: function (r) { return r.openStreams; },
          cell: function (r) { return td('r num', number(r.openStreams)); } },
      ],
      renderBody: function (row, host) {
        if (row.error) {
          host.appendChild(kv([['Node', row.node]]));
          host.appendChild(box('This node did not answer', ' ' + row.error));
          return;
        }
        host.appendChild(kv([
          ['Connection id', row.connectionId],
          ['Client address', row.clientAddress],
          row.carriedThisRequest ? ['This page', 'It carried the last reading of this list'] : null,
          ['Node', row.node],
          ['Kind', kindText(row)],
          ['Protocol', row.protocol],
          ['Last user', row.user],
          ['Opened', dateTimeOf(row.openedAt)],
          ['Age', span(row.ageMs)],
          ['Idle', span(row.idleMs)],
          ['Requests', number(row.requests)],
          ['Active statements', activeText(row)],
          ['Open streams', number(row.openStreams)],
        ]));

        host.appendChild(element('h3', 'drawer-sub', 'Running statements'));
        var running = statementsOn(row);
        if (!statementsCounted()) {
          host.appendChild(element('p', 'dim', 'Not known while query_activity_enabled is off.'));
        } else if (running.length > 0) {
          host.appendChild(kv(running.map(function (statement) {
            return [(statement.kind || 'statement') + ', ' + span(statement.elapsedMs),
              linkButton(shortId(statement.queryId, '#'), function () { goTo('statements', statement.queryId); })];
          })));
        } else {
          host.appendChild(element('p', 'dim', row.activeStatements > 0
            ? 'Not in the last reading of the Statements tab.'
            : 'None.'));
        }
      },
      onRoute: route,
    });

    var lists = { transactions: transactions, statements: statements, connections: connections };

    function list() { return lists[tab]; }

    function renderNotes(host, half, extra) {
      host.innerHTML = '';
      if (half.failure) host.appendChild(box('This list could not be read', ' ' + half.failure.message));
      if (half.omitted > 0) {
        host.appendChild(box(number(half.omitted) + ' more not shown',
          ' The list shows the ' + number(half.rows.length) + ' most interesting rows. Run SHOW ' + (inCluster() ? 'CLUSTER ' : '') + extra + ' for all of them.'));
      }
    }

    function renderStats() {
      var stats = document.getElementById('activity-stats');
      stats.innerHTML = '';

      var onConnections = tab === 'connections' && connectionData !== null;
      if (!data && !onConnections) return;

      var errors = ((onConnections ? connectionData.connections : data.transactions).rows || [])
        .filter(function (r) { return r.error; }).length;
      stats.appendChild(element('span', 'dot ' + (errors > 0 ? 'dot-warn' : 'dot-ok')));

      function stat(label, value) {
        var item = element('span', 'stat');
        item.appendChild(document.createTextNode(label + ': '));
        item.appendChild(element('b', 'num', value));
        stats.appendChild(item);
      }

      if (onConnections) {
        stat(connectionData.rows === 'own' ? 'Your connections' : 'Client connections', number(connectionData.clients));
      }
      if (data) renderActivityStats(stat);
      if (errors > 0) stats.appendChild(element('span', 'stat warn-text', errors + (errors === 1 ? ' node' : ' nodes') + ' did not answer'));
    }

    function renderActivityStats(stat) {
      var openCount = (data.transactions.rows || []).filter(function (r) { return !r.error; }).length + (data.transactions.omitted || 0);
      var runningCount = (data.statements.rows || []).filter(function (r) { return !r.error; }).length + (data.statements.omitted || 0);

      stat(data.rows === 'own' ? 'Your open transactions' : 'Open transactions', number(openCount));
      stat(data.rows === 'own' ? 'Your running statements' : 'Running statements', data.statementsListed ? number(runningCount) : '—');

      document.getElementById('count-transactions').textContent = number(openCount);
      document.getElementById('count-statements').textContent = data.statementsListed ? number(runningCount) : '—';
    }

    function render(response) {
      var keepTransactions = response.transactions.stale && data;
      var keepStatements = response.statements.stale && data;
      var now = Date.now();

      if (keepTransactions) {
        response.transactions.rows = data.transactions.rows;
        transactions.markStale();
      } else {
        transactions.setRows(response.transactions.failure ? [] : response.transactions.rows, now);
      }

      if (!response.statementsListed) {
        statements.setMessage(box('The statement list is switched off',
          ' Set query_activity_enabled to true to list running statements. Open transactions are still listed.'));
      } else if (keepStatements) {
        response.statements.rows = data.statements.rows;
        statements.markStale();
      } else {
        statements.setRows(response.statements.failure ? [] : response.statements.rows, now);
      }

      data = response;
      renderStats();
      renderNotes(document.getElementById('transactions-notes'), response.transactions, 'TRANSACTIONS');
      renderNotes(document.getElementById('statements-notes'), response.statements, 'QUERIES');

      var stale = response.transactions.stale || response.statements.stale;
      setCaptured(document.getElementById('activity-captured'), now, stale);
      if (stale) {
        document.getElementById('transactions-notes').appendChild(box('Too many cluster lists ran at once',
          ' The node refused this refresh (CADB0558) to keep slots free for other operators. The rows above are the last reading.'));
      }

      // The drawer of a connection links to its running statements.
      connections.paintDrawer();
    }

    function renderConnections(response) {
      var half = response.connections;
      var read = !half.stale && !half.failure;

      if (read) {
        connectionData = response;
        if (inCluster()) connectionsFetchedAt = Date.now();
        connections.setRows(half.rows);
      } else if (half.stale && connectionData) {
        connectionData.connections.stale = true;
        connections.markStale();
      } else {
        connectionData = null;
        connections.setMessage(half.failure
          ? box('This list could not be read', ' ' + half.failure.message)
          : box('Too many cluster lists ran at once', ' The node refused this one (CADB0558) to keep slots free for other operators. Press Refresh to try again.'));
      }

      setCaptured(document.getElementById('connections-captured'), read ? Date.now() : null, !read);
      paintConnections();
    }

    /** The parts of the Connections tab outside its table: the tab's count, the peer control and the notes. */
    function paintConnections() {
      // The list is read only while its tab is open. A count on a closed tab would be an
      // old number beside two live ones.
      var count = document.getElementById('count-connections');
      count.hidden = tab !== 'connections' || !connectionData;
      count.textContent = connectionData ? number(connectionData.clients) : '';

      var peers = connectionData ? connectionData.peers : 0;
      var control = document.getElementById('connections-peers');
      control.hidden = peers === 0;
      control.textContent = (showPeers ? 'Hide ' : 'Show ') + number(peers) + ' node-to-node ' + (peers === 1 ? 'connection' : 'connections');

      var notes = [];
      if (connectionData) {
        var half = connectionData.connections;
        var shown = half.rows.filter(function (r) { return !r.error && (showPeers || !isPeer(r)); }).length;
        var missing = connectionData.clients + (showPeers ? peers : 0) - shown;

        if (missing > 0) {
          notes.push(box(number(missing) + ' more not shown',
            ' Run SHOW ' + (inCluster() ? 'CLUSTER ' : '') + 'CONNECTIONS for all of them.'));
        }
        if (!connectionData.statementsCounted) {
          notes.push(box('Running statements are not counted',
            ' query_activity_enabled is off. Until it is on, Idle also includes the time a statement runs.'));
        }
        if (half.stale) {
          notes.push(box('Too many cluster lists ran at once',
            ' The node refused this refresh (CADB0558) to keep slots free for other operators. The rows above are the last reading.'));
        }
      }
      setNotes('connections', notes);
      renderStats();
    }

    function connectionsFailed(failure) {
      setCaptured(document.getElementById('connections-captured'), null, true);
      connections.markStale();
      if (!connectionData) connections.setMessage(box('This view is not refreshing', ' ' + (failure.message || 'The node did not answer.')));
    }

    /** One reading of the connections in the scope that is picked now. */
    function readConnections() {
      var asked = scope;
      return getJson('/v1/dashboard/connections?scope=' + asked).then(function (response) {
        if (scope === asked) renderConnections(response);
      }).catch(function (failure) {
        if (scope !== asked || (failure && failure.handled)) return;
        connectionsFailed(failure || {});
      });
    }

    /**
     * The connections of this node are read after each answer of the activity
     * poller while their tab is open, and never beside it: a connection that ran
     * the page's own SHOW QUERIES would count as busy.
     */
    function readNodeConnections() {
      if (connectionsBusy || nodePoller.inFlight) return;
      connectionsBusy = true;
      readConnections().then(function () { connectionsBusy = false; });
    }

    /** Called when the Connections tab opens: reads the list now, unless cluster scope has it already. */
    function openConnections() {
      if (tab !== 'connections') return;
      if (scope === 'node') readNodeConnections();
      else if (!connectionsFetchedAt) queueClusterRead(function () { return connectionsFetchedAt ? null : readConnections(); });
    }

    function failed(failure) {
      if (failure.status === 403 || failure.status === 401) {
        refuseView(body, 'You do not have access to this', failure.message);
        return;
      }
      // No answer of the activity poller, so no reading of the connections follows it.
      if (tab === 'connections' && scope === 'node') connectionsFailed(failure);
      setCaptured(document.getElementById('activity-captured'), null, true);
      transactions.markStale();
      statements.markStale();
      if (!data) {
        transactions.setMessage(box('This view is not refreshing', ' ' + (failure.message || 'The node did not answer.')));
      }
    }

    var nodePoller = new Poller({
      url: '/v1/dashboard/activity?scope=node',
      intervalMs: ACTIVITY_INTERVAL_MS,
      onData: function (response) {
        render(response);
        if (tab === 'connections') readNodeConnections();
      },
      onFail: failed,
    });

    /**
     * Runs one cluster read after the ones before it. Each read takes a slot of the
     * node's cluster fan-out limit, so a page holds one slot at a time.
     */
    function queueClusterRead(read) {
      function done() {
        clusterReads--;
        paintScope();
      }
      clusterReads++;
      clusterQueue = clusterQueue.then(function () { return scope === 'cluster' ? read() : null; }).then(done, done);
      paintScope();
    }

    function readClusterActivity() {
      return getJson('/v1/dashboard/activity?scope=cluster').then(function (response) {
        if (scope !== 'cluster') return;
        clusterFetchedAt = Date.now();
        render(response);
      }).catch(function (failure) {
        if (scope !== 'cluster' || (failure && failure.handled)) return;
        failed(failure || {});
      });
    }

    /**
     * Cluster scope asks every peer once per list and takes a slot of the node's
     * cluster fan-out limit for each, so it is fetched on demand: when the scope is
     * picked, after an action, and when Refresh is pressed. Never on a timer. The
     * connections are read only for their own tab, and first, because a peer that
     * does not answer delays each list by its timeout.
     */
    function fetchCluster() {
      if (clusterReads > 0) return;
      if (tab === 'connections') queueClusterRead(readConnections);
      queueClusterRead(readClusterActivity);
    }

    function refresh() {
      if (scope === 'node') nodePoller.refresh();
      else fetchCluster();
    }

    function paintScope() {
      document.getElementById('scope-node').setAttribute('aria-pressed', scope === 'node' ? 'true' : 'false');
      document.getElementById('scope-cluster').setAttribute('aria-pressed', scope === 'cluster' ? 'true' : 'false');
      var refreshButton = document.getElementById('activity-refresh');
      var fetched = document.getElementById('activity-fetched');
      var fetchedAt = tab === 'connections' ? connectionsFetchedAt : clusterFetchedAt;
      refreshButton.hidden = scope !== 'cluster';
      fetched.hidden = scope !== 'cluster' || !fetchedAt;
      refreshButton.disabled = clusterReads > 0;
      refreshButton.textContent = clusterReads > 0 ? 'Refreshing…' : 'Refresh';
      if (fetchedAt) fetched.textContent = 'Fetched ' + new Date(fetchedAt).toLocaleTimeString();
    }

    function setScope(next) {
      if (next === scope) return;
      scope = next;
      data = connectionData = connectionsFetchedAt = null;
      connections.message = null;
      Object.keys(lists).forEach(function (name) {
        lists[name].hasData = false;
        lists[name].rows = [];
        lists[name].render();
      });
      // The last reading was of the other scope.
      ['activity-captured', 'connections-captured'].forEach(function (id) {
        var captured = document.getElementById(id);
        delete captured.dataset.at;
        setCaptured(captured, null, false);
      });
      paintConnections();
      if (scope === 'node') {
        nodePoller.start();
      } else {
        nodePoller.stop();
        // A read that is still running from before brings the activity lists.
        if (clusterReads === 0) fetchCluster();
        else openConnections();
      }
      paintScope();
    }

    document.getElementById('scope-node').addEventListener('click', function () { setScope('node'); });
    document.getElementById('scope-cluster').addEventListener('click', function () { setScope('cluster'); });
    document.getElementById('activity-refresh').addEventListener('click', fetchCluster);
    search.addEventListener('input', function () {
      Object.keys(lists).forEach(function (name) { lists[name].setQuery(search.value); });
    });
    document.getElementById('connections-peers').addEventListener('click', function () {
      showPeers = !showPeers;
      connections.render();
      paintConnections();
    });

    function showTab(next) {
      tab = next;
      Object.keys(lists).forEach(function (name) {
        var open = name === tab;
        document.getElementById('panel-' + name).hidden = !open;
        document.getElementById('tab-' + name).setAttribute('aria-selected', open ? 'true' : 'false');
      });
      document.getElementById('activity-captured').hidden = tab === 'connections';
      document.getElementById('connections-captured').hidden = tab !== 'connections';
      paintScope();
      paintConnections();
      openConnections();
    }

    Object.keys(lists).forEach(function (name) { lists[name].render(); });
    paintScope();

    return {
      section: section,
      title: 'Activity',
      search: search,
      activate: function () {
        if (scope === 'node') nodePoller.start();
        else if (!clusterFetchedAt) fetchCluster();
      },
      deactivate: function () { nodePoller.stop(); },
      applyRoute: function (next) {
        showTab(next.tab);
        list().applyRouteId(next.id);
      },
      list: list,
    };
  }

  // ── A single-list view ───────────────────────────────────────────────────

  /**
   * A view with one table: its poller, its search box, its captured marker,
   * and a refusal line for a 403. `render(body, list)` fills the list.
   */
  function createListView(config) {
    var section = document.getElementById('view-' + config.name);
    var body = section.querySelector('.view-body');
    var search = document.getElementById(config.prefix + '-search');
    var captured = document.getElementById(config.prefix + '-captured');
    var list = new ListView(Object.assign({
      table: document.getElementById(config.prefix + '-table'),
      drawer: document.getElementById(config.prefix + '-drawer'),
      onRoute: function (id) { replaceRouteId(config.name, null, id); },
    }, config.list));

    var poller = new Poller({
      url: config.url,
      intervalMs: config.intervalMs,
      onData: function (response) {
        config.render(response, list);
        setCaptured(captured, Date.now(), false);
      },
      onFail: function (failure) {
        if (failure.status === 403 || failure.status === 401) {
          refuseView(body, config.refusalTitle || 'You do not have access to this',
            failure.status === 401 && config.unauthorizedText ? config.unauthorizedText : failure.message);
          return;
        }
        if (config.stateCodes && config.stateCodes[failure.code]) {
          poller.stopped = true;
          list.setMessage(box(config.stateCodes[failure.code], ' ' + failure.message));
          setStats(config.prefix, []);
          setCaptured(captured, Date.now(), false);
          return;
        }
        setCaptured(captured, null, true);
        list.markStale();
        if (!list.hasData) list.setMessage(box('This view is not refreshing', ' ' + (failure.message || 'The node did not answer.')));
      },
    });

    search.addEventListener('input', function () { list.setQuery(search.value); });
    list.render();

    return {
      section: section,
      title: config.title,
      search: search,
      activate: function () { poller.start(); },
      deactivate: function () { poller.stop(); },
      applyRoute: function (next) { list.applyRouteId(next.id); },
      list: function () { return list; },
      poller: poller,
      listView: list,
    };
  }

  function setStats(prefix, parts) {
    var stats = document.getElementById(prefix + '-stats');
    stats.innerHTML = '';
    parts.forEach(function (part, index) {
      if (index === 0) stats.appendChild(element('span', 'dot dot-ok'));
      var item = element('span', 'stat');
      item.appendChild(document.createTextNode(part[0] + (part[1] !== undefined ? ': ' : '')));
      if (part[1] !== undefined) item.appendChild(element('b', 'num', part[1]));
      stats.appendChild(item);
    });
  }

  function setNotes(prefix, boxes) {
    var host = document.getElementById(prefix + '-notes');
    host.innerHTML = '';
    boxes.forEach(function (node) { if (node) host.appendChild(node); });
  }

  // ── Slow queries ─────────────────────────────────────────────────────────

  function createSlowQueries() {
    return createListView({
      name: 'slow-queries', prefix: 'slow', title: 'Slow queries',
      url: '/v1/dashboard/slow-queries', intervalMs: 15000,
      refusalTitle: 'Superuser or MONITOR only',
      list: {
        noun: 'slow query',
        rowId: function (row) { return String(row.seq); },
        titleOf: function (row) { return 'Slow query #' + row.seq; },
        searchText: function (row) { return [row.sql, row.user, row.database, row.kind, row.outcome, row.errorCode].join(' '); },
        sort: { key: 'when', dir: 'desc' },
        emptyTitle: 'Nothing slow recorded',
        emptyText: 'No statement has crossed the threshold on this node since it started.',
        columns: [
          { key: 'when', label: 'When', firstDir: 'desc', value: function (r) { return r.seq; },
            cell: function (r) { return td('dim', clockOf(r.startedAt)); } },
          { key: 'took', label: 'Took', align: 'right', firstDir: 'desc', value: function (r) { return r.durationMs; },
            cell: function (r) { return td('r num', span(r.durationMs)); } },
          { key: 'kind', label: 'Kind', value: function (r) { return r.kind; }, cell: function (r) { return td('dim', r.kind); } },
          { key: 'database', label: 'Database', value: function (r) { return r.database; }, cell: function (r) { return td('key', orDash(r.database)); } },
          { key: 'user', label: 'User', value: function (r) { return r.user; }, cell: function (r) { return td('dim', orDash(r.user)); } },
          { key: 'out', label: 'Rows out', align: 'right', firstDir: 'desc', value: function (r) { return r.rowsReturned; },
            cell: function (r) { return td('r num', number(r.rowsReturned)); } },
          { key: 'read', label: 'Rows read', align: 'right', firstDir: 'desc', value: function (r) { return r.rowsRead; },
            cell: function (r) { return td('r num', number(r.rowsRead)); } },
          { key: 'why', label: 'Why', value: function (r) { return (r.fullScan ? 2 : 0) + (r.spilled ? 1 : 0); },
            cell: function (r) {
              // The two flags turn "this was slow" into "this was slow because".
              var cell = element('td');
              if (r.fullScan) cell.appendChild(element('span', 'pill', 'Full scan'));
              if (r.spilled) cell.appendChild(element('span', 'pill', 'Spilled'));
              if (!r.fullScan && !r.spilled) cell.textContent = '—';
              return cell;
            } },
          { key: 'outcome', label: 'Outcome', value: function (r) { return r.outcome; },
            cell: function (r) { var cell = element('td'); cell.appendChild(slowOutcome(r)); return cell; } },
          { key: 'sql', label: 'Statement', value: function (r) { return r.sql; },
            cell: function (r) { return td('key sql', r.sql + (r.truncated ? ' …' : ''), r.sql); } },
        ],
        renderBody: function (row, host) {
          host.appendChild(kv([
            ['Started', dateTimeOf(row.startedAt)],
            ['Took', span(row.durationMs)],
            ['Kind', row.kind],
            ['Database', row.database],
            ['User', row.user],
            ['Rows returned', number(row.rowsReturned)],
            ['Rows read', number(row.rowsRead)],
            ['Full scan', yesNo(row.fullScan)],
            ['Spilled', yesNo(row.spilled)],
            ['Outcome', slowOutcome(row)],
            ['Sequence', String(row.seq)],
          ]));
          host.appendChild(element('h3', 'drawer-sub', 'Statement'));
          host.appendChild(sqlBlock(row.sql, row.truncated));
          if (row.truncated) host.appendChild(element('p', 'dim', 'Cut to fit the page. SHOW SLOW QUERIES has the full text.'));
        },
      },
      render: function (body, list) {
        if (!body.logEnabled) {
          list.setMessage(box('The slow query log is switched off',
            ' Run SET CLUSTER SETTING slow_query_log_enabled = true to record slow statements from the next one on.'));
          setStats('slow', [['Not recording']]);
          setNotes('slow', []);
          return;
        }
        list.setRows(body.rows || []);
        setStats('slow', [
          ['Slow statements', number((body.rows || []).length + (body.omitted || 0))],
          ['Threshold', number(body.thresholdMs) + ' ms'],
          ['Node ' + (body.node || 'this node')],
        ]);
        setNotes('slow', [
          body.newestSequence > body.capacity ? box('Older entries have been overwritten',
            ' ' + number(body.newestSequence) + ' statements have been recorded and the log holds ' +
            number(body.capacity) + '. Raise slow_query_log_max_entries or the threshold to keep more.') : null,
          body.omitted > 0 ? box(number(body.omitted) + ' more not shown', ' Run SHOW SLOW QUERIES for the rest.') : null,
        ]);
      },
    });
  }

  function slowOutcome(entry) {
    if (entry.outcome === 'failed') return stateSpan('bad', entry.errorCode || 'failed');
    if (entry.outcome === 'abandoned') return stateSpan('warn', 'abandoned');
    return stateSpan('ok', 'completed');
  }

  // ── Top statements ───────────────────────────────────────────────────────

  /** The words of a shape's marks, in the order the table and the drawer show them. */
  function statementMarks(row) {
    return [
      row.fullScans > 0 ? 'full scan' : null,
      row.spills > 0 ? 'spilled' : null,
      row.planChanges > 0 ? 'plan changed' : null,
    ].filter(function (word) { return word !== null; });
  }

  /** "12 of 340 calls", so a count of one in a thousand does not read as a habit. */
  function ofCalls(count, row) {
    return count > 0 ? number(count) + ' of ' + number(row.calls) + (row.calls === 1 ? ' call' : ' calls') : '0';
  }

  function createTopStatements() {
    return createListView({
      name: 'top-statements', prefix: 'top', title: 'Top statements',
      url: '/v1/dashboard/statement-stats', intervalMs: 15000,
      refusalTitle: 'Superuser or MONITOR only',
      list: {
        noun: 'statement',
        // One shape can exist in two databases.
        rowId: function (row) { return row.database + '/' + row.shapeId; },
        titleOf: function (row) { return row.kind.toUpperCase() + ' ' + row.shapeId; },
        searchText: function (row) { return [row.sql, row.database, row.kind, row.shapeId].join(' '); },
        sort: { key: 'total', dir: 'desc' },
        goneText: 'This statement is no longer listed: it is below the rows shown, or the node restarted. The values below are the last ones read.',
        emptyTitle: 'Nothing recorded yet',
        emptyText: 'A row appears when the first SELECT, INSERT, UPDATE or DELETE ends on this node.',
        columns: [
          // The ranking leads the row: with the drawer open, and on a narrow screen,
          // only the first columns are in view.
          { key: 'total', label: 'Total time', align: 'right', firstDir: 'desc', value: function (r) { return r.totalMs; },
            cell: function (r) { return td('r num', fineSpan(r.totalMs)); } },
          { key: 'share', label: 'Share', align: 'right', firstDir: 'desc', value: function (r) { return r.share; },
            cell: function (r) { return td('r num', r.share === null ? '—' : percentOf(r.share)); } },
          { key: 'sql', label: 'Statement', value: function (r) { return r.sql; },
            cell: function (r) { return td('key sql', r.sql + (r.truncated ? ' …' : ''), r.sql); } },
          { key: 'marks', label: 'Flags', firstDir: 'desc', value: function (r) { return statementMarks(r).length; },
            cell: function (r) {
              var cell = element('td', 'marks');
              var words = statementMarks(r);
              words.forEach(function (word) { cell.appendChild(mark(word)); });
              if (words.length === 0) cell.textContent = '—';
              return cell;
            } },
          { key: 'calls', label: 'Calls', align: 'right', firstDir: 'desc', value: function (r) { return r.calls; },
            cell: function (r) { return td('r num', number(r.calls)); } },
          { key: 'mean', label: 'Mean', align: 'right', firstDir: 'desc', value: function (r) { return r.meanMs; },
            cell: function (r) { return td('r num', fineSpan(r.meanMs)); } },
          { key: 'read', label: 'Rows read', align: 'right', firstDir: 'desc', value: function (r) { return r.rowsRead; },
            cell: function (r) { return td('r num', number(r.rowsRead)); } },
          { key: 'out', label: 'Rows returned', align: 'right', firstDir: 'desc', value: function (r) { return r.rowsReturned; },
            cell: function (r) { return td('r num', number(r.rowsReturned)); } },
          { key: 'errors', label: 'Errors', align: 'right', firstDir: 'desc', value: function (r) { return r.errors; },
            cell: function (r) { return td('r num', number(r.errors)); } },
          { key: 'database', label: 'Database', value: function (r) { return r.database; }, cell: function (r) { return td('key', orDash(r.database)); } },
          { key: 'kind', label: 'Kind', value: function (r) { return r.kind; }, cell: function (r) { return td('dim', r.kind); } },
        ],
        renderBody: function (row, host) {
          host.appendChild(kv([
            ['Database', row.database],
            ['Kind', row.kind],
            ['Calls', number(row.calls)],
            ['Total time', fineSpan(row.totalMs)],
            ['Share of all statements', row.share === null ? '—' : percentOf(row.share)],
            ['Mean', fineSpan(row.meanMs)],
            ['Shortest', fineSpan(row.minMs)],
            ['Longest', fineSpan(row.maxMs)],
            ['Standard deviation', fineSpan(row.stddevMs)],
            ['Deviation ÷ mean', number(row.cv, 2)],
            ['Sum of squares', number(row.sumSqMs, 2) + ' ms²'],
            ['Rows read', number(row.rowsRead)],
            [row.kind === 'select' ? 'Rows returned' : 'Rows affected', number(row.rowsReturned)],
            ['Read per row', row.rowsReturned > 0 ? number(row.rowsRead / row.rowsReturned, 1) : '—'],
            ['Full scans', ofCalls(row.fullScans, row)],
            ['Spills', ofCalls(row.spills, row)],
            ['Errors', ofCalls(row.errors, row)],
            ['Retryable errors', ofCalls(row.retries, row)],
            ['Plan changes', number(row.planChanges)],
            ['Last plan', row.lastPlan],
            ['Shape', row.shapeId],
            ['First seen', dateTimeOf(row.firstSeenAt)],
            ['Last seen', dateTimeOf(row.lastSeenAt)],
          ]));
          host.appendChild(element('h3', 'drawer-sub', 'First statement seen'));
          host.appendChild(sqlBlock(row.sql, row.truncated));
          if (row.truncated) {
            host.appendChild(element('p', 'dim', 'Cut to fit the page. SHOW STATEMENT STATS has up to slow_query_log_max_sql_length characters of it.'));
          }
        },
      },
      render: function (body, list) {
        var rows = body.rows || [];

        if (!body.recordingEnabled && rows.length === 0) {
          list.setMessage(box('Statement statistics are switched off',
            ' Run SET CLUSTER SETTING statement_stats_enabled = true to record them from the next statement on.'));
          setStats('top', [['Not recording']]);
          setNotes('top', []);
          return;
        }

        rows.forEach(function (row) { row.share = shareOf(row.totalMs, body.totalMs); });
        list.setRows(rows);
        setStats('top', [
          ['Statements', number(body.shapes)],
          ['Total time', fineSpan(body.totalMs)],
          ['Recording', body.recordingEnabled ? 'on' : 'off'],
          ['Node ' + (body.node || 'this node')],
        ]);
        setNotes('top', [
          body.recordingEnabled ? null : box('Recording has stopped',
            ' These totals were taken before statement_stats_enabled was turned off.'),
          // Null means the node cannot say, which is different from none.
          body.uncountedExecutions > 0 ? box(number(body.uncountedExecutions) + ' executions were not counted',
            ' More than ' + number(body.capacity) + ' statements were in use at one time. Raise statement_stats_max_shapes with SET CLUSTER SETTING to count all of them.') : null,
          body.omitted > 0 ? box(number(body.omitted) + ' more not shown',
            ' They have the lowest total time. Run SHOW STATEMENT STATS for the rest.') : null,
        ]);
      },
    });
  }

  // ── Metrics ──────────────────────────────────────────────────────────────

  function prettyMetric(name) {
    var last = name.split('.').slice(1).join(' ').replace(/[._]/g, ' ');
    return last.charAt(0).toUpperCase() + last.slice(1);
  }

  function createMetrics() {
    var rates = new RateTracker();

    return createListView({
      name: 'metrics', prefix: 'metrics', title: 'Metrics',
      url: '/v1/dashboard/metrics', intervalMs: 5000,
      refusalTitle: 'Superuser or MONITOR only',
      list: {
        noun: 'instrument',
        rowId: function (row) { return row.metric + '|' + row.tags; },
        titleOf: function (row) { return prettyMetric(row.metric); },
        searchText: function (row) { return [row.metric, row.tags, row.source, row.kind].join(' '); },
        sort: null,
        emptyTitle: 'No instrument has recorded yet',
        emptyText: 'Numbers appear once the node handles its first work.',
        columns: [
          { key: 'name', label: 'Instrument', value: function (r) { return r.metric; },
            cell: function (r) {
              var cell = element('td', 'metric-name');
              cell.appendChild(document.createTextNode(prettyMetric(r.metric)));
              cell.appendChild(element('small', null, r.metric + (r.tags ? ' · ' + r.tags : '')));
              return cell;
            } },
          { key: 'source', label: 'Source', value: function (r) { return r.source; }, cell: function (r) { return td('dim', r.source); } },
          { key: 'kind', label: 'Kind', value: function (r) { return r.kind; }, cell: function (r) { return td('dim', r.kind); } },
          { key: 'value', label: 'Value', align: 'right', firstDir: 'desc', value: function (r) { return r.display; },
            cell: function (r) {
              var cell = element('td', 'r num metric-value', r.display === null ? '—' : number(r.display, r.digits));
              cell.appendChild(element('u', null, ' ' + r.unit));
              return cell;
            } },
        ],
        renderBody: function (row, host) {
          host.appendChild(kv([
            ['Metric', row.metric],
            ['Source', row.source],
            ['Tags', row.tags],
            ['Kind', row.kind],
            ['Count', number(row.count)],
            ['Total', number(row.total, 2)],
            ['Min', number(row.min, 2)],
            ['Max', number(row.max, 2)],
            ['Last', number(row.last, 2)],
            ['Shown', row.display === null ? '—' : number(row.display, row.digits) + ' ' + row.unit],
          ]));
        },
      },
      render: function (body, list) {
        document.getElementById('metrics-node').textContent = body.node ? 'Node ' + body.node : 'This node';
        if (!body.metricsEnabled) {
          list.setMessage(box('Engine metrics are switched off',
            ' Set engine_metrics_enabled to true and restart the node to collect them.'));
          setStats('metrics', [['Not collecting']]);
          setNotes('metrics', []);
          return;
        }

        var rows = (body.rows || []).map(function (row) {
          var shown = Object.assign({}, row);
          if (row.kind === 'counter') {
            var perSecond = rates.rate(row.metric + '|' + row.tags, row.total !== null ? row.total : row.count, body.monotonicMs);
            shown.display = perSecond === null ? row.total : perSecond;
            shown.unit = perSecond === null ? 'total' : '/s';
            shown.digits = perSecond !== null && perSecond < 10 ? 2 : 0;
          } else if (row.kind === 'histogram') {
            shown.display = row.count > 0 && row.total !== null ? row.total / row.count : null;
            shown.unit = 'avg';
            shown.digits = 2;
          } else {
            shown.display = row.last;
            shown.unit = '';
            shown.digits = 0;
          }
          return shown;
        });

        list.setRows(rows);
        setStats('metrics', [['Instruments', number(rows.length)]]);
        setNotes('metrics', [
          body.omitted > 0 ? box(number(body.omitted) + ' more not shown', ' Run SHOW ENGINE STATS for the rest.') : null,
        ]);
      },
    });
  }

  // ── Cluster ──────────────────────────────────────────────────────────────

  /** What needs attention about a partition, in words. The state is one of them unless it is active. */
  function partitionMarks(row) {
    return [
      row.stalledFollowers > 0 ? 'follower stalled' : null,
      row.awaitingPlacement ? 'awaiting placement' : null,
      row.state !== 'active' ? row.state : null,
    ].filter(function (word) { return word !== null; });
  }

  /**
   * A load value of a partition. On its leader a 0 is idle. On any other node a
   * 0 can also mean that the leader's report has not arrived, and the node does
   * not tell the two apart, so that 0 is dimmed.
   */
  function isUnsureZero(row, value) { return value === 0 && !row.leaderIsLocal; }

  function loadCell(row, value, text) {
    return isUnsureZero(row, value) ? td('r num dim', text, 'Idle, or no report from the leader') : td('r num', text);
  }

  function loadText(row, value, text) {
    return isUnsureZero(row, value) ? text + ' · idle, or no report from the leader' : text;
  }

  /**
   * Members and Partitions of the cluster. Each tab has its own endpoint and
   * poller, and only the open tab polls. Both endpoints need a superuser or
   * MONITOR, so a refusal of one is a refusal of the view.
   *
   * The resources of the members are a second read, joined to the roster by
   * endpoint. It asks every peer, so it runs when the tab opens and on Refresh,
   * and never with the poll.
   */
  function createCluster() {
    var body = document.getElementById('cluster-body');
    var search = document.getElementById('cluster-search');
    var tab = null;
    var clusterMode = true;

    var roster = [];                 // the members as the last poll read them
    var resources = null;            // by endpoint, or null before the first reading
    var resourcesAt = null;
    var resourcesFailure = null;     // why the last reading failed, or null
    var resourcesBusy = false;
    var refused = false;
    var resourcesButton = document.getElementById('members-refresh');
    var resourcesFetched = document.getElementById('members-fetched');

    /** Why a follower value is a dash, or null when there is a value. */
    function followerGap(row, value) {
      if (value !== null) return null;
      if (!row.leaderIsLocal) return 'reported by its leader';
      if (!clusterMode) return 'a standalone node has no followers';
      return row.stalledFollowers === null ? 'could not be read' : 'no follower has reported yet';
    }

    function followerCell(row, value) {
      return td(value === null ? 'r num dim' : 'r num', number(value), followerGap(row, value));
    }

    function followerText(row, value) {
      var gap = followerGap(row, value);
      return gap ? '— · ' + gap : number(value);
    }

    function leaderText(row) {
      if (!row.leader) return 'unknown';
      return row.leader + (row.leaderIsLocal ? ' (this node)' : '');
    }

    function endpoints(joined) { return joined ? joined.split(',').join(', ') : null; }

    function statsOf(row) { return row.resources ? row.resources.stats : null; }

    /** The data volume: the one whose state stops writes. */
    function dataDisk(row) {
      var stats = statsOf(row);
      return stats ? stats.disks[0] : null;
    }

    /** A value of a member, or null when it is unknown. The node sends -1 for a value it could not read. */
    function known(value) { return typeof value === 'number' && value >= 0 ? value : null; }

    /** Why a member has no resources. Null when it has them. */
    function resourceGap(row) {
      if (statsOf(row)) return null;
      if (row.resources) return 'did not answer';
      return resourcesBusy ? 'reading…' : 'not read';
    }

    function resourceCell(row, value, text) {
      if (statsOf(row)) return td(value === null ? 'r num dim' : 'r num', text);
      return td('r dim', '—');
    }

    function availableOf(row) { var disk = dataDisk(row); return disk ? known(disk.availableBytes) : null; }
    function cpuOf(row) { var stats = statsOf(row); return stats ? known(stats.cpu.processCpuPercent) : null; }
    function workingSetOf(row) { var stats = statsOf(row); return stats ? known(stats.memory.processWorkingSetBytes) : null; }

    function conditionsOf(row) {
      var stats = statsOf(row);
      if (!stats) return [];
      return stats.disks.map(function (disk) {
        var condition = diskCondition(disk);
        return condition ? { kind: condition.kind, word: (disk.role === 'wal' ? 'log disk ' : '') + condition.word } : null;
      }).filter(function (condition) { return condition !== null; });
    }

    function diskLines(disk, reader) {
      function size(value, field) { return reader.read(value, 'disks[' + disk.role + '].' + field, bytes); }
      var name = disk.role === 'wal' ? 'Raft log disk' : 'Data disk';
      var state = diskState(disk);
      return [
        [name, size(disk.availableBytes, 'available_bytes') + ' available of ' + size(disk.totalBytes, 'total_bytes')],
        state ? ['State', state] : null,
        ['Engine files', size(disk.engineBytes, 'engine_bytes') + ' · ' + watermarkText(disk)],
        ['Directory', disk.path],
      ];
    }

    function renderResources(row, host) {
      host.appendChild(element('h3', 'drawer-sub', 'Resources'));

      var stats = statsOf(row);
      if (!stats) {
        if (row.resources) host.appendChild(box('This member did not answer', ' ' + row.resources.error));
        else host.appendChild(element('p', 'dim', resourcesBusy ? 'Reading the resources of every member…' : 'Not read. Press Refresh.'));
        return;
      }

      var reader = new ResourceReader(stats.errors);
      var lines = [];
      stats.disks.forEach(function (disk) { lines = lines.concat(diskLines(disk, reader)); });

      var share = shareOf(stats.memory.processWorkingSetBytes, stats.memory.hostTotalBytes);
      host.appendChild(kv(lines.concat([
        ['CPU', reader.read(stats.cpu.processCpuPercent, 'cpu.process_cpu_percent', function (value) { return number(value, 1) + '%'; }) +
          ' of ' + number(stats.cpu.processorCount) + (stats.cpu.processorCount === 1 ? ' processor' : ' processors')],
        ['Memory', reader.read(stats.memory.processWorkingSetBytes, 'memory.process_working_set_bytes', bytes) +
          (share === null ? '' : ' · ' + percentOf(share) + ' of ' + bytes(stats.memory.hostTotalBytes))],
        ['Uptime', known(stats.node.uptimeSeconds) === null ? null : uptime(stats.node.uptimeSeconds)],
        ['Version', stats.node.version],
      ])));
      reader.reasons.forEach(function (reason) { host.appendChild(element('p', 'dim', reason)); });
    }

    var members = new ListView({
      noun: 'member',
      table: document.getElementById('members-table'),
      drawer: document.getElementById('members-drawer'),
      onRoute: function (id) { replaceRouteId('cluster', 'members', id); },
      rowId: function (row) { return row.endpoint; },
      titleOf: function (row) { return row.endpoint; },
      searchText: function (row) {
        return [row.endpoint, row.role, row.nodeId, resourceGap(row)]
          .concat(conditionsOf(row).map(function (condition) { return condition.word; })).join(' ');
      },
      sort: { key: 'endpoint', dir: 'asc' },
      emptyTitle: 'No member listed',
      emptyText: 'A single node that has not formed a cluster has no roster.',
      bodyKey: function (row) { return JSON.stringify(row) + '|' + resourcesBusy; },
      columns: [
        { key: 'endpoint', label: 'Endpoint', value: function (r) { return r.endpoint; }, cell: function (r) { return td('key', r.endpoint); } },
        { key: 'disk', label: 'Available disk', align: 'right', value: availableOf,
          cell: function (r) { return resourceCell(r, availableOf(r), bytes(availableOf(r))); } },
        { key: 'resources', label: 'Resources', firstDir: 'desc',
          value: function (r) { return resourceGap(r) ? 1 : conditionsOf(r).length ? 2 : 0; },
          cell: function (r) {
            var gap = resourceGap(r);
            if (gap) {
              var missing = element('td', r.resources ? null : 'dim');
              if (r.resources) { missing.appendChild(stateSpan('warn', gap)); missing.title = r.resources.error; }
              else missing.textContent = gap;
              return missing;
            }
            var cell = element('td');
            var conditions = conditionsOf(r);
            conditions.forEach(function (condition) { cell.appendChild(stateSpan(condition.kind, condition.word)); });
            if (conditions.length === 0) cell.appendChild(stateSpan('ok', 'ok'));
            return cell;
          } },
        { key: 'cpu', label: 'CPU', align: 'right', firstDir: 'desc', value: cpuOf,
          cell: function (r) { return resourceCell(r, cpuOf(r), cpuOf(r) === null ? '—' : number(cpuOf(r), 1) + '%'); } },
        { key: 'memory', label: 'Memory', align: 'right', firstDir: 'desc', value: workingSetOf,
          cell: function (r) { return resourceCell(r, workingSetOf(r), bytes(workingSetOf(r))); } },
        { key: 'role', label: 'Role', value: function (r) { return r.role; },
          cell: function (r) { var cell = element('td'); cell.appendChild(memberRole(r)); return cell; } },
        { key: 'node', label: 'Node', align: 'right', value: nodeIdOf, cell: function (r) { return td('r num', orDash(nodeIdOf(r))); } },
        { key: 'joined', label: 'Joined at version', align: 'right', value: function (r) { return r.joinedVersion; },
          cell: function (r) { return td('r num', orDash(r.joinedVersion)); } },
      ],
      renderBody: function (row, host) {
        host.appendChild(kv([
          ['Endpoint', row.endpoint],
          ['Node id', nodeIdOf(row) === null ? 'not reported' : String(row.nodeId)],
          ['Role', memberRole(row)],
          ['Joined at membership version', orDash(row.joinedVersion)],
          ['This node', summary && summary.localEndpoint === row.endpoint ? 'yes' : 'no'],
        ]));
        renderResources(row, host);
      },
    });

    var partitions = new ListView({
      noun: 'partition',
      table: document.getElementById('partitions-table'),
      drawer: document.getElementById('partitions-drawer'),
      onRoute: function (id) { replaceRouteId('cluster', 'partitions', id); },
      rowId: function (row) { return String(row.id); },
      titleOf: function (row) { return 'Partition ' + row.id; },
      searchText: function (row) {
        return [row.id, row.kind, row.leader, row.voters, row.learners, row.removing].concat(partitionMarks(row)).join(' ');
      },
      // The node's order: stalled followers first, then the largest lag.
      sort: null,
      goneText: 'This partition is no longer listed: it was merged or removed, or it is below the rows shown. The values below are the last ones read.',
      emptyTitle: 'No partition listed',
      emptyText: 'This node has not read the partition map yet.',
      columns: [
        // The lag leads the row: with the drawer open, and on a narrow screen, only the
        // first columns are in view. A stalled follower also has a mark in State.
        { key: 'id', label: 'Partition', align: 'right', value: function (r) { return r.id; }, cell: function (r) { return td('r num', r.id); } },
        { key: 'lag', label: 'Follower lag', align: 'right', firstDir: 'desc', value: function (r) { return r.maxFollowerLag; },
          cell: function (r) { return followerCell(r, r.maxFollowerLag); } },
        { key: 'state', label: 'State', firstDir: 'desc', value: function (r) { return partitionMarks(r).length; },
          cell: function (r) {
            var cell = element('td', 'marks');
            var words = partitionMarks(r);
            words.forEach(function (word) { cell.appendChild(mark(word)); });
            if (words.length === 0) cell.textContent = r.state;
            return cell;
          } },
        { key: 'leader', label: 'Leader', value: function (r) { return r.leader; },
          cell: function (r) { return td(r.leader ? 'key' : 'dim', leaderText(r)); } },
        { key: 'rate', label: 'Write rate', align: 'right', firstDir: 'desc', value: function (r) { return r.logOpsPerSecond; },
          cell: function (r) { return loadCell(r, r.logOpsPerSecond, perSecond(r.logOpsPerSecond)); } },
        { key: 'queue', label: 'WAL queue', align: 'right', firstDir: 'desc', value: function (r) { return r.walQueueDepth; },
          cell: function (r) { return loadCell(r, r.walQueueDepth, number(r.walQueueDepth)); } },
        { key: 'wait', label: 'Commit wait', align: 'right', firstDir: 'desc', value: function (r) { return r.commitWaitMs; },
          cell: function (r) { return loadCell(r, r.commitWaitMs, fineSpan(r.commitWaitMs)); } },
        { key: 'stalled', label: 'Stalled followers', align: 'right', firstDir: 'desc', value: function (r) { return r.stalledFollowers; },
          cell: function (r) { return followerCell(r, r.stalledFollowers); } },
        { key: 'kind', label: 'Kind', value: function (r) { return r.kind; }, cell: function (r) { return td('dim', r.kind); } },
      ],
      renderBody: function (row, host) {
        var words = partitionMarks(row);
        var hosts = !row.voters ? 'all nodes' : endpoints(row.voters);
        host.appendChild(kv([
          ['Partition', String(row.id)],
          ['Kind', row.kind],
          ['State', row.state],
          words.length ? ['Attention', words.join(', ')] : null,
          ['Leader', leaderText(row)],
          ['Leader known from', row.leaderSource === 'gossip' ? "a peer's load report" : row.leaderSource === 'local' ? 'this node' : null],
          ['Hosted on this node', yesNo(row.hostedLocally)],
          ['Follower lag', followerText(row, row.maxFollowerLag)],
          ['Stalled followers', followerText(row, row.stalledFollowers)],
          ['Write rate', loadText(row, row.logOpsPerSecond, perSecond(row.logOpsPerSecond))],
          ['WAL queue', loadText(row, row.walQueueDepth, number(row.walQueueDepth))],
          ['Commit wait', loadText(row, row.commitWaitMs, fineSpan(row.commitWaitMs))],
          ['Routing', row.routing],
          ['Hash range', row.hashStart === null ? null : row.hashStart + ' to ' + row.hashEnd],
          ['Generation', row.generation],
          ['Term', row.term],
          ['Commit index', row.commitIndex === null ? null : number(row.commitIndex)],
          ['Replication factor', row.replicationFactor === 0 ? 'all nodes' : row.replicationFactor],
          ['Voters', hosts],
          ['Learners', endpoints(row.learners)],
          ['Removing', endpoints(row.removing)],
        ]));
      },
    });

    function perSecond(value) { return value === null ? '—' : number(value, 1) + '/s'; }

    /** Joins the last roster with the last resources. The two are read at different times. */
    function paintMembers() {
      members.setRows(roster.map(function (member) {
        return Object.assign({}, member, { resources: (resources && resources[member.endpoint]) || null });
      }), members.capturedAt);
      paintResourceTools();
    }

    /** After the resources changed. A roster that does not refresh stays marked, and its message stays up. */
    function repaintMembers() {
      if (!members.hasData || members.message) {
        paintResourceTools();
        return;
      }
      var stale = members.stale;
      paintMembers();
      if (stale) members.markStale();
    }

    function paintResourceTools() {
      var open = tab === 'members' && !refused;
      resourcesButton.hidden = !open;
      resourcesButton.disabled = resourcesBusy;
      resourcesButton.textContent = resourcesBusy ? 'Reading…' : 'Refresh resources';
      resourcesFetched.hidden = !open || !resourcesAt;
      resourcesFetched.classList.toggle('stale', resourcesFailure !== null);
      if (resourcesAt) {
        resourcesFetched.textContent = (resourcesFailure ? 'Resources not refreshed · read ' : 'Resources read ') +
          new Date(resourcesAt).toLocaleTimeString();
      }
      setNotes('members', [resourcesFailure ? box('The resources of the members were not read', ' ' + resourcesFailure) : null]);
    }

    function readResources() {
      if (resourcesBusy) return;
      resourcesBusy = true;
      repaintMembers();

      getJson('/v1/dashboard/node-stats?scope=cluster').then(function (response) {
        resources = {};
        (response.members || []).forEach(function (member) { resources[member.endpoint] = member; });
        resourcesAt = Date.now();
        resourcesFailure = null;
      }).catch(function (failure) {
        if (!failure || !failure.handled) resourcesFailure = (failure && failure.message) || 'The node did not answer.';
      }).then(function () {
        resourcesBusy = false;
        repaintMembers();
      });
    }

    function renderMembers(response) {
      roster = response.members || [];
      members.capturedAt = Date.now();
      paintMembers();
      setStats('members', [
        ['Members', number(roster.length)],
        ['Membership version', number(response.membershipVersion || 0)],
        ['This node is ' + (response.localRole || 'not a member')],
      ]);
    }

    function renderPartitions(response) {
      clusterMode = response.clusterMode;
      partitions.setRows(response.rows || []);
      setStats('partitions', [
        ['Partitions', number(response.partitions)],
        ['Leads ' + number(response.led) + ' of ' + number(response.partitions) +
          (clusterMode ? '. Follower lag is shown for ' + (response.led === 1 ? 'that one.' : 'those ' + number(response.led) + '.') : '')],
        response.unknownLeader > 0 ? ['Unknown leader', number(response.unknownLeader)] : null,
      ].filter(function (part) { return part !== null; }));
      setNotes('partitions', [
        response.omitted > 0 ? box(number(response.omitted) + ' more not shown', ' Run SHOW PARTITIONS for the rest.') : null,
      ]);
    }

    function tabOf(name, list, url, render) {
      var captured = document.getElementById(name + '-captured');
      return {
        list: list,
        poller: new Poller({
          url: url,
          intervalMs: 10000,
          onData: function (response) {
            render(response);
            setCaptured(captured, Date.now(), false);
          },
          onFail: function (failure) {
            if (failure.status === 403 || failure.status === 401) {
              refused = true;
              paintResourceTools();
              refuseView(body, 'Superuser or MONITOR only', failure.message);
              return;
            }
            setCaptured(captured, null, true);
            list.markStale();
            if (!list.hasData) list.setMessage(box('This view is not refreshing', ' ' + (failure.message || 'The node did not answer.')));
          },
        }),
      };
    }

    var tabs = {
      members: tabOf('members', members, '/v1/dashboard/cluster', renderMembers),
      partitions: tabOf('partitions', partitions, '/v1/dashboard/partitions', renderPartitions),
    };

    function showTab(next) {
      var opened = next !== tab;
      tab = next;
      Object.keys(tabs).forEach(function (name) {
        var open = name === tab;
        ['panel-' + name, name + '-stats', name + '-captured'].forEach(function (id) {
          document.getElementById(id).hidden = !open;
        });
        document.getElementById('tab-' + name).setAttribute('aria-selected', open ? 'true' : 'false');
        if (!open) tabs[name].poller.stop();
      });
      tabs[tab].poller.start();
      paintResourceTools();
      if (opened && tab === 'members' && (!summary || summary.canReadPrivileged)) readResources();
    }

    resourcesButton.addEventListener('click', readResources);
    search.addEventListener('input', function () {
      members.setQuery(search.value);
      partitions.setQuery(search.value);
    });
    members.render();
    partitions.render();

    return {
      section: document.getElementById('view-cluster'),
      title: 'Cluster',
      search: search,
      activate: function () { },                       // applyRoute follows and starts the open tab
      deactivate: function () {
        tabs.members.poller.stop();
        tabs.partitions.poller.stop();
        tab = null;                                    // the next visit opens its tab again
      },
      applyRoute: function (next) {
        showTab(next.tab);
        tabs[tab].list.applyRouteId(next.id);
      },
      list: function () { return tabs[tab || 'members'].list; },
      renderStall: function (response) {
        var host = document.getElementById('cluster-stall');
        host.innerHTML = '';
        if (response.commitStalled) {
          host.appendChild(box('Replication is stalled on a partition this node leads',
            ' The partition still commits through its healthy quorum, but a follower is not catching up. ' +
            'Check the backfill and snapshot status of the partitions this node leads.'));
        }
      },
    };
  }

  function memberRole(member) {
    var warn = member.role === 'Leaving' || member.role === 'NotMember';
    return stateSpan(warn ? 'warn' : 'ok', member.role);
  }

  // ── Databases ────────────────────────────────────────────────────────────

  function createDatabases() {
    var relations = { name: null, state: 'idle', rows: [], message: '' };
    var view;

    /**
     * On selection only, never on the timer: this opens a descriptor, and doing
     * it on a schedule would keep every listed database resident for as long as
     * the tab is open, defeating idle eviction.
     */
    function loadRelations(name) {
      relations = { name: name, state: 'loading', rows: [], message: '' };
      getJson('/v1/dashboard/databases/' + encodeURIComponent(name) + '/tables').then(function (body) {
        if (relations.name !== name) return;
        relations = { name: name, state: 'ok', rows: body.tables || [], message: '' };
        view.listView.paintDrawer();
      }).catch(function (failure) {
        if (relations.name !== name || (failure && failure.handled)) return;
        relations = { name: name, state: 'failed', rows: [], message: (failure && failure.message) || 'The node did not answer.' };
        view.listView.paintDrawer();
      });
    }

    view = createListView({
      name: 'databases', prefix: 'databases', title: 'Databases',
      url: '/v1/dashboard/databases', intervalMs: 30000,
      list: {
        noun: 'database',
        rowId: function (row) { return row.name; },
        titleOf: function (row) { return row.name; },
        searchText: function (row) { return [row.name, row.id, row.branchedFrom].join(' '); },
        sort: { key: 'name', dir: 'asc' },
        emptyTitle: 'No database',
        emptyText: 'No database exists that you may see.',
        bodyKey: function (row) { return JSON.stringify(row) + '|' + relations.name + '|' + relations.state; },
        columns: [
          { key: 'name', label: 'Name', value: function (r) { return r.name; }, cell: function (r) { return td('key', r.name); } },
          { key: 'id', label: 'Id', value: function (r) { return r.id; }, cell: function (r) { return td('key dim', r.id); } },
          { key: 'parent', label: 'Branched from', value: function (r) { return r.branchedFrom; },
            cell: function (r) { return td(r.branchedFrom ? 'key dim' : 'dim', orDash(r.branchedFrom)); } },
          { key: 'memory', label: 'Memory', value: function (r) { return r.resident; },
            cell: function (r) { var cell = element('td'); cell.appendChild(memoryState(r)); return cell; } },
        ],
        renderBody: function (row, host) {
          if (relations.name !== row.name) loadRelations(row.name);

          host.appendChild(kv([
            ['Name', row.name],
            ['Id', row.id],
            ['Branched from', row.branchedFrom],
            ['Memory', memoryState(row)],
          ]));
          host.appendChild(element('h3', 'drawer-sub', 'Relations'));

          if (relations.state === 'loading') {
            host.appendChild(element('p', 'loading', 'Reading the relations of ' + row.name + '…'));
          } else if (relations.state === 'failed') {
            host.appendChild(box('These relations could not be read', ' ' + relations.message));
          } else if (relations.rows.length === 0) {
            host.appendChild(element('p', 'dim', 'No table or view.'));
          } else {
            var table = element('table', 'list compact');
            var tbody = element('tbody');
            relations.rows.forEach(function (relation) {
              var tr = element('tr');
              tr.appendChild(td('key', relation.name));
              var kind = element('td', 'r');
              kind.appendChild(element('span', 'pill', relation.kind));
              tr.appendChild(kind);
              tbody.appendChild(tr);
            });
            table.appendChild(tbody);
            host.appendChild(table);
          }
          host.appendChild(element('p', 'dim', 'Reading the relations opened this database on this node.'));
        },
      },
      render: function (body, list) {
        var rows = body.databases || [];
        list.setRows(rows);
        setStats('databases', [
          ['Databases', number(rows.length)],
          ['Loaded', number(rows.filter(function (r) { return r.resident; }).length)],
        ]);
      },
    });

    return view;
  }

  /**
   * "Not loaded", never "Evicted": a database that has not been opened since
   * the node started was never in memory, so nothing evicted it. And neither
   * state is a warning — leaving an idle database on disk is what idle eviction
   * is for.
   */
  function memoryState(database) {
    return database.resident ? stateSpan('info', 'Loaded') : stateSpan('idle', 'Not loaded');
  }

  // ── Indexes ──────────────────────────────────────────────────────────────

  /**
   * The use of each index of one selected database.
   *
   * This view has no timer. Reading the counts opens the database on the node,
   * and a repeated read would keep it in memory for as long as the tab is open.
   * The counts are read when a database is selected, when a link that names one
   * is opened, when the scope changes, and when Refresh is pressed. The list of
   * databases opens nothing; it is read each time the view opens.
   *
   * Cluster scope asks every node for its counters and adds them up on the
   * server. It opens the database on this node only.
   */
  function createIndexes() {
    var body = document.getElementById('indexes-body');
    var search = document.getElementById('indexes-search');
    var picker = document.getElementById('indexes-database');
    var refreshButton = document.getElementById('indexes-refresh');
    var fetched = document.getElementById('indexes-fetched');

    var names = [];
    var scope = 'node';
    var missing = [];              // the nodes that did not answer the last cluster read
    var database = null;           // the database the rows belong to
    var fetchedAt = null;
    var stale = false;
    var busy = false;
    var refused = false;
    var latest = 0;                // only the newest request may paint

    // To the minute: the mark shares a row with the counts, and the drawer has the full time.
    function noReadsText(row) {
      return 'no reads since ' + new Date(row.trackedSince).toLocaleString(undefined, { dateStyle: 'short', timeStyle: 'short' });
    }

    /** What each node counted. The times go under the node's name, so the table fits the drawer. */
    function nodesTable(nodes) {
      var table = element('table', 'list compact per-node');
      var head = element('thead');
      var headRow = element('tr');
      [['Node'], ['Reads', 'r'], ['Constr.', 'r', 'Constraint reads'], ['Writes', 'r']].forEach(function (column) {
        var th = element('th', column[1], column[0]);
        if (column[2]) th.title = column[2];
        headRow.appendChild(th);
      });
      head.appendChild(headRow);
      table.appendChild(head);

      var rows = element('tbody');
      nodes.forEach(function (node) {
        var tr = element('tr');
        var name = td('key', node.node);
        name.appendChild(element('span', 'cell-sub', node.lastReadAt ? 'Last read ' + dateTimeOf(node.lastReadAt) : 'No read'));
        name.appendChild(element('span', 'cell-sub', 'Counting since ' + dateTimeOf(node.trackedSince)));
        tr.appendChild(name);
        [node.reads, node.constraintReads, node.writes].forEach(function (value) { tr.appendChild(td('r num', number(value))); });
        rows.appendChild(tr);
      });
      missing.forEach(function (node) {
        var tr = element('tr');
        var name = td('key', node.node, node.error);
        name.appendChild(element('span', 'cell-sub', 'Did not answer'));
        tr.appendChild(name);
        for (var i = 0; i < 3; i++) tr.appendChild(td('r dim', '—'));
        rows.appendChild(tr);
      });
      table.appendChild(rows);
      return table;
    }

    var list = new ListView({
      noun: 'index',
      table: document.getElementById('indexes-table'),
      drawer: document.getElementById('indexes-drawer'),
      onRoute: function (id) { replaceRouteId('indexes', database, id); },
      rowId: function (row) { return row.table + '/' + row.index; },
      titleOf: function (row) { return row.index; },
      searchText: function (row) { return row.table + ' ' + row.index; },
      bodyKey: function (row) { return JSON.stringify(row) + '|' + JSON.stringify(missing); },
      // The node's order: the indexes that only take writes first, then by writes.
      sort: null,
      goneText: 'This index is no longer listed: it was dropped or renamed, or it is below the rows shown. The values below are the last ones read.',
      emptyTitle: 'No index',
      emptyText: 'This database has no table with an index that can be read.',
      columns: [
        { key: 'table', label: 'Table', value: function (r) { return r.table; }, cell: function (r) { return td('key', r.table); } },
        { key: 'index', label: 'Index', value: function (r) { return r.index; }, cell: function (r) { return td('key', r.index); } },
        { key: 'writes', label: 'Writes', align: 'right', firstDir: 'desc', value: function (r) { return r.writes; },
          cell: function (r) { return td('r num', number(r.writes)); } },
        { key: 'reads', label: 'Reads', align: 'right', firstDir: 'desc', value: function (r) { return r.reads; },
          cell: function (r) { return td('r num', number(r.reads)); } },
        { key: 'constraint', label: 'Constraint reads', align: 'right', firstDir: 'desc', value: function (r) { return r.constraintReads; },
          cell: function (r) { return td('r num', number(r.constraintReads)); } },
        { key: 'flags', label: 'Flags', firstDir: 'desc', value: function (r) { return r.noReads; },
          cell: function (r) {
            var cell = element('td', 'marks');
            if (r.noReads) cell.appendChild(mark(noReadsText(r)));
            else cell.textContent = '—';
            return cell;
          } },
        { key: 'entries', label: 'Entries read', align: 'right', firstDir: 'desc', value: function (r) { return r.entriesRead; },
          cell: function (r) { return td('r num', number(r.entriesRead)); } },
        { key: 'unique', label: 'Unique', value: function (r) { return r.unique; }, cell: function (r) { return td('dim', yesNo(r.unique)); } },
        { key: 'last', label: 'Last read', firstDir: 'desc', value: function (r) { return r.lastReadAt; },
          cell: function (r) { return td('dim', dateTimeOf(r.lastReadAt)); } },
        { key: 'since', label: 'Counting since', value: function (r) { return r.trackedSince; },
          cell: function (r) { return td('dim', dateTimeOf(r.trackedSince)); } },
      ],
      renderBody: function (row, host) {
        var allReads = row.reads + row.constraintReads;
        host.appendChild(kv([
          ['Table', row.table],
          ['Index', row.index],
          ['Unique', yesNo(row.unique)],
          ['Reads', number(row.reads)],
          ['Constraint reads', number(row.constraintReads)],
          ['Entries read', number(row.entriesRead)],
          ['Entries per read', allReads > 0 ? number(row.entriesRead / allReads, 1) : '—'],
          ['Writes', number(row.writes)],
          ['Last read', dateTimeOf(row.lastReadAt)],
          ['Counting since', dateTimeOf(row.trackedSince)],
        ]));
        if (row.noReads) {
          host.appendChild(element('p', null, 'Since ' + dateTimeOf(row.trackedSince) + (row.nodes ? ' the nodes' : ' this node') +
            ' counted ' + number(row.writes) + ' writes to this index and no reads. Reads made while index_usage_enabled was off are not in the count.'));
        }
        if (row.nodes) {
          host.appendChild(element('h3', 'drawer-sub', 'Nodes'));
          host.appendChild(nodesTable(row.nodes));
          host.appendChild(element('p', 'dim', 'A restart sets the counts of a node to 0, and a node that left the cluster took its counts with it. ' +
            'Compare Counting since with how often the index can be needed before you drop it.'));
        } else {
          host.appendChild(element('p', 'dim', 'Each node counts only the statements it ran. Select Cluster to add up every node before you drop the index.'));
        }
      },
    });

    function paintTools() {
      var options = names.slice();
      // A link can name a database the list does not have: dropped, or created since.
      if (database && options.indexOf(database) < 0) options.push(database);

      picker.innerHTML = '';
      [''].concat(options).forEach(function (name) {
        var option = element('option', null, name || 'Select a database');
        option.value = name;
        picker.appendChild(option);
      });
      picker.value = database || '';
      picker.disabled = refused;

      ['node', 'cluster'].forEach(function (name) {
        var button = document.getElementById('indexes-scope-' + name);
        button.setAttribute('aria-pressed', scope === name ? 'true' : 'false');
        button.disabled = refused;
      });

      refreshButton.hidden = !database || refused;
      refreshButton.disabled = busy;
      refreshButton.textContent = busy ? 'Reading…' : 'Refresh';

      fetched.hidden = !fetchedAt || refused;
      fetched.classList.toggle('stale', stale);
      if (fetchedAt) fetched.textContent = (stale ? 'Not refreshed · read ' : 'Read ') + new Date(fetchedAt).toLocaleTimeString();
    }

    function countingNote(response, silent) {
      if (response.countingEnabled) return null;
      return box('Counting is off', ' index_usage_enabled is false on ' +
        (silent.length ? silent.join(', ') : 'this node') + '. Counts taken before are kept and do not grow, so no index is marked.');
    }

    function render(response) {
      var nodes = response.nodes || [];
      missing = nodes.filter(function (node) { return node.error; });
      var silent = nodes.filter(function (node) { return node.counting === false; }).map(function (node) { return node.node; });
      // A mark is a claim about every node, so it needs the answer of every node.
      var complete = response.countingEnabled && missing.length === 0;

      list.setRows(response.rows || []);
      setStats('indexes', [
        ['Indexes', number(response.indexes)],
        !response.countingEnabled ? ['Counting', silent.length && silent.length < nodes.length ? 'off on ' + number(silent.length) + ' of ' + number(nodes.length) : 'off']
          : ['Without reads', complete ? number(response.withoutReads) : 'unknown'],
        response.scope !== 'cluster' ? ['Node ' + (response.node || 'this node')]
          : nodes.length ? ['Nodes', number(nodes.length - missing.length) + ' of ' + number(nodes.length)] : null,
      ].filter(function (part) { return part !== null; }));
      setNotes('indexes', missing.map(function (node) {
        return box(node.node + ' is not in the counts', ' ' + node.error + '. It can be the node that reads an index, so no index is marked.');
      }).concat([
        countingNote(response, silent),
        response.omitted > 0 ? box(number(response.omitted) + ' more not shown',
          ' They have the fewest writes. Run SHOW ' + (response.scope === 'cluster' ? 'CLUSTER ' : '') + 'INDEX USAGE for the rest.') : null,
      ]));
    }

    function failed(failure) {
      if (failure.status === 403) {
        refused = true;
        refuseView(body, 'Superuser or MONITOR only', failure.message);
        return;
      }
      if (fetchedAt) {
        stale = true;
        list.markStale();
        setNotes('indexes', [box('Not refreshed', ' ' + (failure.message || 'The node did not answer.'))]);
        return;
      }
      list.setMessage(box('These indexes could not be read', ' ' + (failure.message || 'The node did not answer.')));
    }

    function clearRows() {
      fetchedAt = null;
      stale = false;
      missing = [];
      list.hasData = false;
      list.message = null;
      list.rows = [];
      list.lastRow = null;
      setStats('indexes', []);
      setNotes('indexes', []);
    }

    function read(name) {
      var request = ++latest;

      if (name !== database) {
        database = name;
        clearRows();
        list.selectedId = null;
        list.render();
      }
      busy = true;
      paintTools();

      getJson('/v1/dashboard/databases/' + encodeURIComponent(name) + '/index-usage?scope=' + scope).then(function (response) {
        if (request !== latest) return;
        busy = false;
        stale = false;
        fetchedAt = Date.now();
        render(response);
        paintTools();
      }).catch(function (failure) {
        if (request !== latest || (failure && failure.handled)) return;
        busy = false;
        failed(failure || {});
        paintTools();
      });
    }

    /** The open index stays open: the same index has a row in both scopes. */
    function setScope(next) {
      if (next === scope) return;
      scope = next;
      if (!database) {
        paintTools();
        return;
      }
      clearRows();
      list.render();
      read(database);
    }

    function readNames() {
      getJson('/v1/dashboard/databases').then(function (response) {
        names = (response.databases || []).map(function (row) { return row.name; }).sort();
        paintTools();
      }).catch(function () { /* the picker keeps the names it has, and a link still works */ });
    }

    picker.addEventListener('change', function () {
      if (picker.value) window.location.hash = hashFor({ view: 'indexes', tab: picker.value });
      else picker.value = database || '';
    });
    refreshButton.addEventListener('click', function () { if (database && !busy) read(database); });
    document.getElementById('indexes-scope-node').addEventListener('click', function () { setScope('node'); });
    document.getElementById('indexes-scope-cluster').addEventListener('click', function () { setScope('cluster'); });
    search.addEventListener('input', function () { list.setQuery(search.value); });

    list.setMessage(box('No database selected',
      ' Select one to read its indexes. That opens the database on this node.'));

    return {
      section: document.getElementById('view-indexes'),
      title: 'Indexes',
      search: search,
      activate: readNames,
      deactivate: function () { },
      applyRoute: function (next) {
        if (refused) return;
        if (!next.tab) {
          // The sidebar link names no database. Keep the one already read.
          if (database) replaceRouteId('indexes', database, list.open ? list.selectedId : null);
          return;
        }
        if (next.tab !== database) read(next.tab);
        list.applyRouteId(next.id);
      },
      list: function () { return list; },
    };
  }

  // ── Backups ──────────────────────────────────────────────────────────────

  function createBackups() {
    return createListView({
      name: 'backups', prefix: 'backups', title: 'Backups',
      url: '/v1/backups', intervalMs: 60000,
      refusalTitle: 'Backups are not readable here',
      // Not configured is a state of this node, as a switched-off collector is: said once, not retried.
      stateCodes: { CADB0700: 'Backups are not configured on this node' },
      unauthorizedText: 'The backup API takes a bearer token and does not accept the dashboard\'s session. List backups with the backup API instead.',
      list: {
        noun: 'backup',
        rowId: function (row) { return row.backupId; },
        titleOf: function (row) { return 'Backup ' + row.backupId; },
        searchText: function (row) { return [row.backupId, row.type, row.actualKind, row.requestedKind, row.parentBackupId].join(' '); },
        sort: { key: 'taken', dir: 'desc' },
        emptyTitle: 'No backup',
        emptyText: 'No backup has been taken on this node.',
        columns: [
          { key: 'taken', label: 'Taken', firstDir: 'desc', value: function (r) { return r.createdAtUtc; },
            cell: function (r) { return td('num', dateTimeOf(r.createdAtUtc)); } },
          { key: 'type', label: 'Type', value: function (r) { return r.type; },
            cell: function (r) { var cell = element('td'); cell.appendChild(element('span', 'pill', r.type || 'backup')); return cell; } },
          { key: 'kind', label: 'Kind', value: function (r) { return r.actualKind || r.requestedKind; },
            cell: function (r) { return td('dim', orDash(r.actualKind || r.requestedKind)); } },
          { key: 'partitions', label: 'Partitions', align: 'right', value: function (r) { return r.partitionCount; },
            cell: function (r) { return td('r num', number(r.partitionCount)); } },
          { key: 'parent', label: 'Parent', value: function (r) { return r.parentBackupId; },
            cell: function (r) { return td('key dim', orDash(r.parentBackupId)); } },
          { key: 'valid', label: 'State', value: function (r) { return r.isInvalid; },
            cell: function (r) {
              var cell = element('td');
              cell.appendChild(r.isInvalid ? stateSpan('bad', 'Invalid') : stateSpan('ok', 'Valid'));
              return cell;
            } },
        ],
        renderBody: function (row, host) {
          host.appendChild(kv([
            ['Backup id', row.backupId],
            ['Taken', dateTimeOf(row.createdAtUtc)],
            ['Type', row.type],
            ['Requested kind', row.requestedKind],
            ['Actual kind', row.actualKind],
            ['Substitution reason', row.substitutionReason],
            ['Parent', row.parentBackupId],
            ['Partitions', number(row.partitionCount)],
            ['Format version', orDash(row.formatVersion)],
            ['Cluster snapshot node', orDash(row.clusterSnapshotNode)],
            ['State', row.isInvalid ? stateSpan('bad', 'Invalid') : stateSpan('ok', 'Valid')],
          ]));
        },
      },
      render: function (body, list) {
        var rows = body.backups || [];
        list.setRows(rows);
        setStats('backups', [['Backups', number(rows.length)]]);
      },
    });
  }

  // ── Settings ─────────────────────────────────────────────────────────────

  function createSettings() {
    var section = document.getElementById('view-settings');
    var body = document.getElementById('settings-body');
    var search = document.getElementById('settings-search');
    var captured = document.getElementById('settings-captured');
    var tab = 'variables';

    var variables = new ListView({
      noun: 'setting',
      table: document.getElementById('variables-table'),
      drawer: document.getElementById('variables-drawer'),
      rowId: function (row) { return row.name; },
      titleOf: function (row) { return row.name; },
      searchText: function (row) { return [row.name, row.value, row.source, row.scope].join(' '); },
      sort: { key: 'name', dir: 'asc' },
      emptyTitle: 'No setting',
      columns: [
        { key: 'name', label: 'Setting', value: function (r) { return r.name; }, cell: function (r) { return td('key', r.name); } },
        { key: 'value', label: 'Value', value: function (r) { return r.value; }, cell: function (r) { return td('key', orDash(r.value)); } },
        { key: 'changes', label: 'Changes', value: function (r) { return r.mutability; },
          cell: function (r) { var cell = element('td'); cell.appendChild(element('span', 'pill', r.mutability === 'runtime' ? 'Live' : 'Restart')); return cell; } },
        { key: 'scope', label: 'Agreement', value: function (r) { return r.scope; }, cell: function (r) { return td('dim', r.scope); } },
      ],
      renderBody: function (row, host) {
        host.appendChild(kv([
          ['Setting', row.name],
          ['Value', row.value],
          ['Default', row.default],
          ['Source', row.source],
          ['Changes', row.mutability === 'runtime' ? 'Live, without a restart' : 'Needs a restart'],
          ['Agreement', row.scope === 'cluster' ? 'The fleet must agree' : 'Per node'],
        ]));
      },
      onRoute: function (id) { replaceRouteId('settings', 'variables', id); },
    });

    var overlay = new ListView({
      noun: 'overlay entry',
      table: document.getElementById('overlay-table'),
      drawer: document.getElementById('overlay-drawer'),
      rowId: function (row) { return row.name; },
      titleOf: function (row) { return row.name; },
      searchText: function (row) { return [row.name, row.value].join(' '); },
      sort: { key: 'name', dir: 'asc' },
      emptyTitle: 'No overlay entry',
      emptyText: 'No SET CLUSTER SETTING is in force.',
      columns: [
        { key: 'name', label: 'Setting', value: function (r) { return r.name; }, cell: function (r) { return td('key', r.name); } },
        { key: 'value', label: 'Value', value: function (r) { return r.value; }, cell: function (r) { return td('key', orDash(r.value)); } },
      ],
      renderBody: function (row, host) {
        host.appendChild(kv([['Setting', row.name], ['Value', row.value]]));
      },
      onRoute: function (id) { replaceRouteId('settings', 'overlay', id); },
    });

    // Configuration does not change under a running node, so it loads once.
    var poller = new Poller({
      url: '/v1/dashboard/config',
      intervalMs: 0,
      onData: function (response) {
        variables.setRows(response.variables || []);
        if (response.overlayAvailable) {
          overlay.setRows(response.clusterSettings || []);
        } else {
          overlay.setMessage(box('This node carries no cluster-settings overlay',
            ' The engine was composed without the service, so there is nothing to report.'));
        }
        document.getElementById('count-variables').textContent = number((response.variables || []).length);
        document.getElementById('count-overlay').textContent = response.overlayAvailable ? number((response.clusterSettings || []).length) : '—';
        setStats('settings', [['Settings', number((response.variables || []).length)], ['Read once when the view opens']]);
        setCaptured(captured, Date.now(), false);
      },
      onFail: function (failure) {
        if (failure.status === 403 || failure.status === 401) {
          refuseView(body, 'Superuser only', failure.message);
          return;
        }
        setCaptured(captured, null, true);
        if (!variables.hasData) variables.setMessage(box('This view could not be read', ' ' + (failure.message || 'The node did not answer.')));
      },
    });

    search.addEventListener('input', function () {
      variables.setQuery(search.value);
      overlay.setQuery(search.value);
    });

    function list() { return tab === 'overlay' ? overlay : variables; }

    function showTab(next) {
      tab = next;
      var onVariables = tab === 'variables';
      document.getElementById('panel-variables').hidden = !onVariables;
      document.getElementById('panel-overlay').hidden = onVariables;
      document.getElementById('tab-variables').setAttribute('aria-selected', onVariables ? 'true' : 'false');
      document.getElementById('tab-overlay').setAttribute('aria-selected', onVariables ? 'false' : 'true');
    }

    variables.render();
    overlay.render();

    return {
      section: section,
      title: 'Settings',
      search: search,
      activate: function () { poller.start(); },
      deactivate: function () { poller.stop(); },
      applyRoute: function (next) {
        showTab(next.tab);
        list().applyRouteId(next.id);
      },
      list: list,
    };
  }

  // ── Sign out ─────────────────────────────────────────────────────────────

  function wireSignOut() {
    var button = document.getElementById('sign-out');
    if (!button) return;

    button.addEventListener('click', function () {
      fetch('/v1/dashboard/logout', { method: 'POST', credentials: 'same-origin' })
        .then(function () { window.location.href = '/SignIn'; })
        // Even a failed revocation sends the operator to the sign-in page: the
        // cookie is cleared regardless, so staying here would only show views
        // that can no longer load.
        .catch(function () { window.location.href = '/SignIn'; });
    });
  }

  // ── Wiring ───────────────────────────────────────────────────────────────

  document.addEventListener('DOMContentLoaded', function () {
    wireTheme();
    wireSignOut();

    if (!document.getElementById('app')) return;        // the sign-in page

    wireSidebar();
    wireKeyboard();

    views.overview = createOverview();
    views.activity = createActivity();
    views['slow-queries'] = createSlowQueries();
    views['top-statements'] = createTopStatements();
    views.metrics = createMetrics();
    views.cluster = createCluster();
    views.databases = createDatabases();
    views.indexes = createIndexes();
    views.backups = createBackups();
    views.settings = createSettings();

    // The top bar's node identity refreshes on its own timer whatever view is
    // open. Its interval comes from the node, so an operator can slow a busy
    // one down without shipping a new page.
    var summaryPoller = new Poller({
      url: '/v1/dashboard/summary',
      intervalMs: 2000,
      onData: function (body) {
        summary = body;
        summaryPoller.intervalMs = (body.refreshSeconds || 2) * 1000;
        renderTopBar(body);
        renderBand(body);
        renderClusterTile(body);
        views.cluster.renderStall(body);
      },
      onFail: summaryFailed,
    });
    summaryPoller.start();

    window.addEventListener('hashchange', route);
    route();

    // A background tab polls nothing at all.
    document.addEventListener('visibilitychange', function () {
      pollers.forEach(function (poller) {
        if (document.hidden) clearTimeout(poller.timer);
        else if (poller.active && !poller.stopped && poller.intervalMs > 0) poller.poll();
      });
    });
  });
}());
