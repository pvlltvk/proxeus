/* Proxeus per-backend query stats for the Mantine query page. */
(function(){
  'use strict';

  var PREFIX = (window.__PROXEUS_ROUTE_PREFIX__ || '');
  var API_PREFIX = PREFIX + '/api/v1/';
  var OPEN_KEY = 'proxeus.backendStats.open';
  var PLAN_OPEN_KEY = 'proxeus.backendStats.planOpen';
  var BLOCK_ATTR = 'data-proxeus-backend-stats';
  var PLAN_ATTR = 'data-proxeus-plan';

  function isRangeQuery(u) {
    return u.origin === window.location.origin && u.pathname === API_PREFIX + 'query_range';
  }

  // Graph view doesn't ask for stats; add the parameter so its range queries
  // report backends too.
  var origFetch = window.fetch;
  if (origFetch) {
    window.fetch = function(input, init) {
      try {
        if (typeof input === 'string') {
          var u = new URL(input, window.location.href);
          if (isRangeQuery(u) && !u.searchParams.has('stats')) {
            u.searchParams.set('stats', 'true');
            input = u.toString();
          }
        }
      } catch (e) { /* leave the request as it was */ }
      return origFetch.call(this, input, init);
    };
  }

  /* ---------------------------------------------------------------- */
  /* Finding each panel's own response                                 */
  /* ---------------------------------------------------------------- */

  function fiberOf(el) {
    for (var k in el) {
      if (k.indexOf('__reactFiber$') === 0) return el[k];
    }
    return null;
  }

  // The Table view component has props {panelIdx, expr, retriggerIdx}, the
  // Graph view one {expr, node, range, ..., retriggerIdx}.
  function viewComponent(panelEl) {
    var root = fiberOf(panelEl);
    if (!root) return null;
    var queue = [root], seen = 0;
    while (queue.length && seen < 400) {
      var f = queue.shift();
      seen++;
      var p = f.memoizedProps;
      if (p && typeof p === 'object' && typeof p.expr === 'string' && 'retriggerIdx' in p &&
          ('panelIdx' in p || 'node' in p)) return f;
      for (var c = f.child; c; c = c.sibling) queue.push(c);
    }
    return null;
  }

  // Each view runs its query through one React Query observer, kept in the
  // component's hook state. Its current result is the response the panel
  // shows, whichever of the fiber's two copies the DOM node points to, so
  // the stats always belong to the panel's own latest execution.
  function backendsOf(comp) {
    var observer = null;
    for (var h = comp.memoizedState; h; h = h.next) {
      var obs = h.memoizedState;
      if (!obs || typeof obs.getCurrentResult !== 'function') continue;
      if (observer) return null;
      observer = obs;
    }
    if (!observer) return null;
    var r = observer.getCurrentResult();
    if (!r || r.isError) return null;
    var b = r.data && r.data.data && r.data.data.stats && r.data.data.stats.backends;
    return b && b.groups ? b : null;
  }

  var ids = new WeakMap();
  var nextId = 0;
  function idOf(backends) {
    if (!ids.has(backends)) ids.set(backends, ++nextId);
    return ids.get(backends);
  }

  /* ---------------------------------------------------------------- */
  /* Rendering                                                         */
  /* ---------------------------------------------------------------- */

  function isOpen() {
    try { return window.localStorage.getItem(OPEN_KEY) === '1'; } catch (e) { return false; }
  }

  function setOpen(open) {
    try { window.localStorage.setItem(OPEN_KEY, open ? '1' : '0'); } catch (e) { /* not persisted */ }
  }

  function isPlanOpen() {
    try { return window.localStorage.getItem(PLAN_OPEN_KEY) === '1'; } catch (e) { return false; }
  }

  function setPlanOpen(open) {
    try { window.localStorage.setItem(PLAN_OPEN_KEY, open ? '1' : '0'); } catch (e) { /* not persisted */ }
  }

  function el(tag, style, text) {
    var e = document.createElement(tag);
    if (style) e.style.cssText = style;
    if (text !== undefined && text !== null) e.textContent = String(text);
    return e;
  }

  function fmtNum(n) {
    return Number(n || 0).toLocaleString('en-US');
  }

  function fmtDur(sec) {
    sec = Number(sec || 0);
    if (sec < 1) {
      var ms = sec * 1000;
      return (ms < 10 ? ms.toFixed(1) : Math.round(ms)) + ' ms';
    }
    return sec.toFixed(2) + ' s';
  }

  function fmtSpan(sec) {
    sec = Math.round(Number(sec || 0));
    if (sec >= 3600 && sec % 3600 === 0) return (sec / 3600) + 'h';
    if (sec >= 60 && sec % 60 === 0) return (sec / 60) + 'm';
    return sec + 's';
  }

  function groupLabel(g) {
    if (g.name && !/^sg-\d+$/.test(g.name)) return g.name;
    var labels = g.labels || {};
    var parts = Object.keys(labels).sort().map(function(k) { return k + '="' + labels[k] + '"'; });
    return parts.length ? parts.join(',') : (g.name || '#' + g.ordinal);
  }

  var MUTED = 'color:var(--mantine-color-dimmed);';
  var ERR = 'color:var(--mantine-color-red-text, #fa5252);';
  var CELL = 'padding:3px 10px 3px 0;border-bottom:1px solid var(--mantine-color-default-border);vertical-align:top;white-space:nowrap;';
  var NUM = CELL + 'text-align:right;font-variant-numeric:tabular-nums;';

  var PLAN_QUERY_MAX = 80;

  function truncate(text, max) {
    text = String(text || '');
    return text.length > max ? text.slice(0, max - 1) + '…' : text;
  }

  function requestLabel(r, labelByName, labelByOrdinal) {
    if (typeof r.ordinal === 'number' && labelByOrdinal[r.ordinal]) return labelByOrdinal[r.ordinal];
    return labelByName[r.group] || r.group;
  }

  function dedupWinners(g, labelByOrdinal) {
    return ((g.dedup && g.dedup.droppedTo) || []).map(function(t) {
      return { label: labelByOrdinal[t.ordinal] || t.name, series: t.series };
    });
  }

  function dedupText(g, winners) {
    var d = g.dedup;
    if (!d) return '';
    var parts = [];
    if (d.seriesWon) parts.push('won ' + fmtNum(d.seriesWon));
    if (d.seriesDropped) {
      var to = winners.map(function(w) { return w.label; });
      var shown = to.slice(0, 2).join(', ') + (to.length > 2 ? '…' : '');
      parts.push('dropped ' + fmtNum(d.seriesDropped) + (shown ? ' (to ' + shown + ')' : ''));
    }
    if (d.samplesFilled) parts.push('filled ' + fmtNum(d.samplesFilled) + ' samples');
    return parts.join(' · ');
  }

  function buildPlan(plan, truncated, requests, labelByName, labelByOrdinal, requestsTruncated) {
    var open = isPlanOpen();
    var section = el('div', 'margin-top:4px;');
    section.setAttribute(PLAN_ATTR, open ? 'open' : 'closed');

    var head = el('div', 'cursor:pointer;user-select:none;font-weight:600;' + MUTED, (open ? '▾ ' : '▸ ') + 'Plan (' + fmtNum(plan.length + truncated) + ')');
    head.setAttribute('role', 'button');
    head.setAttribute('aria-expanded', open ? 'true' : 'false');
    head.addEventListener('click', function(ev) {
      ev.stopPropagation();
      setPlanOpen(!isPlanOpen());
      rerenderAll();
    });
    section.appendChild(head);
    if (!open) return section;

    var groupsBy = plan.map(function() { return {}; });
    var counts = plan.map(function() { return 0; });
    requests.forEach(function(r) {
      if (typeof r.decision === 'number' && r.decision >= 0 && r.decision < plan.length) {
        counts[r.decision]++;
        groupsBy[r.decision][requestLabel(r, labelByName, labelByOrdinal)] = true;
      }
    });

    var list = el('div', 'margin-top:2px;');
    plan.forEach(function(d, i) {
      var row = el('div', 'display:flex;flex-wrap:wrap;gap:2px 8px;align-items:baseline;padding:2px 0;border-bottom:1px solid var(--mantine-color-default-border);padding-left:' + (Number(d.depth || 0) * 16) + 'px;');
      row.setAttribute('data-plan-row', String(i));
      row.setAttribute('data-depth', String(d.depth || 0));
      row.appendChild(el('span', MUTED, '#' + (i + 1) + ' ' + d.kind));
      var q = el('span', 'font-family:var(--mantine-font-family-monospace);word-break:break-all;', truncate(d.query, PLAN_QUERY_MAX));
      q.title = String(d.query || '');
      row.appendChild(q);
      if (d.result === 'pushed') {
        row.appendChild(el('span', '', 'pushed'));
      } else {
        row.appendChild(el('span', MUTED, 'local' + (d.reason ? ': ' + d.reason : '')));
      }
      var names = Object.keys(groupsBy[i]);
      row.appendChild(el('span', MUTED, '→ ' + fmtNum(counts[i]) + (requestsTruncated > 0 ? ' listed requests' : counts[i] === 1 ? ' request' : ' requests') + (names.length ? ' (' + names.join(', ') + ')' : '')));
      list.appendChild(row);
    });
    section.appendChild(list);
    if (truncated > 0) {
      section.appendChild(el('div', MUTED + 'margin-top:2px;', '+' + fmtNum(truncated) + ' more decisions not shown'));
    }
    return section;
  }

  function requestOrigin(r) {
    if (r.path === 'raw') return 'raw fetch';
    if (typeof r.decision === 'number') return 'plan #' + (r.decision + 1);
    if (r.decision === null && r.path === 'pushdown') return 'pushdown, decision not kept';
    return '';
  }

  function buildBlock(b) {
    var groups = b.groups || [];
    var requests = b.requests || [];
    var open = isOpen();
    var plan = Array.isArray(b.plan) ? b.plan : [];
    var planTruncated = Number(b.planTruncated || 0);
    var trace = Array.isArray(b.plan) || requests.some(function(r) { return 'decision' in r; });

    var nameCount = {};
    groups.forEach(function(g) { nameCount[g.name] = (nameCount[g.name] || 0) + 1; });
    var labelByName = {};
    var labelByOrdinal = {};
    groups.forEach(function(g) {
      var dup = nameCount[g.name] > 1;
      labelByOrdinal[g.ordinal] = groupLabel(g) + (dup ? '#' + g.ordinal : '');
      if (!dup) labelByName[g.name] = groupLabel(g);
    });

    var block = el('div', 'font-size:var(--mantine-font-size-xs);margin:2px 0 6px;align-self:stretch;width:100%;');
    block.setAttribute(BLOCK_ATTR, String(idOf(b)));

    var summary = el('div', 'cursor:pointer;user-select:none;display:flex;flex-wrap:wrap;gap:4px 14px;align-items:baseline;' + MUTED);
    summary.setAttribute('role', 'button');
    summary.setAttribute('aria-expanded', open ? 'true' : 'false');
    summary.appendChild(el('span', 'font-weight:600;', (open ? '▾ ' : '▸ ') + 'Backends'));
    groups.forEach(function(g) {
      var s = el('span', '', labelByOrdinal[g.ordinal] + ': ' + fmtNum(g.requests) + ' req · ' + fmtNum(g.series) +
        ' series · ' + fmtNum(g.samples) + ' samples · ' + fmtDur(g.duration));
      s.setAttribute('data-proxeus-group', g.name);
      if (g.errors) s.appendChild(el('span', ERR, ' · ' + fmtNum(g.errors) + ' failed'));
      var winners = dedupWinners(g, labelByOrdinal);
      var dd = dedupText(g, winners);
      if (dd) {
        var ds = el('span', '', ' · ' + dd);
        if (winners.length) {
          ds.title = winners.map(function(w) { return w.label + ': ' + fmtNum(w.series) + ' series'; }).join('\n');
        }
        ds.setAttribute('data-dedup', g.name);
        s.appendChild(ds);
      }
      summary.appendChild(s);
    });
    summary.addEventListener('click', function() {
      setOpen(!isOpen());
      rerenderAll();
    });
    block.appendChild(summary);

    if (open) {
      if (plan.length || planTruncated > 0) {
        block.appendChild(buildPlan(plan, planTruncated, requests, labelByName, labelByOrdinal, Number(b.requestsTruncated || 0)));
        var unioned = groups.length > 1 && plan.some(function(d) { return d.kind === 'aggregate' && d.result === 'pushed'; });
        if (unioned) block.appendChild(el('div', MUTED + 'margin-top:2px;', 'aggregation partials unioned, not deduped'));
      }
      var wrap = el('div', 'overflow-x:auto;margin-top:4px;');
      var table = el('table', 'border-collapse:collapse;width:100%;');
      var head = el('tr');
      var headers = ['Group', 'Path', 'Query', 'Range', 'Time', 'Series', 'Samples', 'Status'];
      if (trace) headers.push('Origin');
      headers.forEach(function(h, i) {
        head.appendChild(el('th', (i >= 4 && i <= 6 ? NUM : CELL) + 'font-weight:600;text-align:' + (i >= 4 && i <= 6 ? 'right' : 'left') + ';', h));
      });
      var thead = el('thead');
      thead.appendChild(head);
      table.appendChild(thead);
      var tbody = el('tbody');
      requests.forEach(function(r) {
        var tr = el('tr');
        tr.appendChild(el('td', CELL, requestLabel(r, labelByName, labelByOrdinal)));
        tr.appendChild(el('td', CELL, (r.path || '-') + ' / ' + r.op));
        tr.appendChild(el('td', CELL + 'font-family:var(--mantine-font-family-monospace);white-space:normal;word-break:break-all;', r.query));
        var range = r.start === r.end ? 'instant' : fmtSpan(r.end - r.start);
        if (r.step) range += ', step ' + fmtSpan(r.step);
        tr.appendChild(el('td', CELL + MUTED, range));
        tr.appendChild(el('td', NUM, fmtDur(r.duration)));
        tr.appendChild(el('td', NUM, fmtNum(r.series)));
        tr.appendChild(el('td', NUM, fmtNum(r.samples)));
        tr.appendChild(el('td', CELL + (r.status === 'error' ? ERR + 'white-space:normal;' : ''), r.status === 'error' ? 'error: ' + (r.error || '') : 'ok'));
        if (trace) {
          var origin = el('td', CELL + MUTED, requestOrigin(r));
          origin.setAttribute('data-request-decision', typeof r.decision === 'number' ? String(r.decision) : (r.path === 'raw' ? 'raw' : 'none'));
          tr.appendChild(origin);
        }
        tbody.appendChild(tr);
      });
      table.appendChild(tbody);
      wrap.appendChild(table);
      block.appendChild(wrap);
      if (b.requestsTruncated) {
        block.appendChild(el('div', MUTED + 'margin-top:2px;', fmtNum(b.requestsTruncated) + ' more requests not listed (counted in the totals).'));
      }
    }
    return block;
  }

  // The stats sit under the panel's first row(s) of controls: the
  // "Load time" row in Table view, the time and display rows in Graph view.
  function anchorIn(panelEl) {
    var stack = panelEl.firstElementChild;
    if (!stack) return null;
    var anchor = null;
    for (var c = stack.firstElementChild; c; c = c.nextElementSibling) {
      if (c.hasAttribute(BLOCK_ATTR)) continue;
      if (!c.classList.contains('mantine-Group-root')) break;
      anchor = c;
    }
    return anchor;
  }

  var forceAll = false;

  function renderPanels() {
    var panels = document.querySelectorAll('.mantine-Tabs-panel');
    for (var i = 0; i < panels.length; i++) {
      var panel = panels[i];
      if (panel.offsetParent === null) continue;
      var existing = panel.querySelector('[' + BLOCK_ATTR + ']');
      var comp = viewComponent(panel);
      var backends = comp ? backendsOf(comp) : null;
      if (!backends) {
        if (existing) existing.remove();
        continue;
      }
      var anchor = anchorIn(panel);
      if (!anchor) {
        if (existing) existing.remove();
        continue;
      }
      if (existing && !forceAll && existing.getAttribute(BLOCK_ATTR) === String(idOf(backends))) continue;
      if (existing) existing.remove();
      anchor.insertAdjacentElement('afterend', buildBlock(backends));
    }
    forceAll = false;
  }

  function rerenderAll() {
    forceAll = true;
    renderPanels();
  }

  var pending = false;
  function scheduleRender() {
    if (pending) return;
    pending = true;
    window.requestAnimationFrame(function() {
      pending = false;
      try { renderPanels(); } catch (e) { /* never break the page */ }
    });
  }

  function start() {
    new MutationObserver(scheduleRender).observe(document.body, { childList: true, characterData: true, subtree: true });
    scheduleRender();
  }

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', start);
  } else {
    start();
  }
})();
