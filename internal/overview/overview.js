'use strict';

const $ = id => document.getElementById(id);
const clock = new Intl.DateTimeFormat(undefined, {timeStyle: 'medium'});
const dateTime = new Intl.DateTimeFormat(undefined, {dateStyle: 'medium', timeStyle: 'short'});
const adapters = {omp: 'OMP', claude: 'Claude', cline: 'Cline', codex: 'Codex', opencode: 'OpenCode', hermes: 'Hermes'};
const turns = {running: 'Running', idle: 'Idle', completed: 'Turn complete', cancelled: 'Turn cancelled',
  failed: 'Turn failed', waiting_input: 'Needs input', waiting_permission: 'Needs permission', stalled: 'Turn stalled'};

function el(tag, text, className) {
  const node = document.createElement(tag);
  if (text) node.textContent = text;
  if (className) node.className = className;
  return node;
}

function contact(time, now) {
  if (!time) return 'No worker contact recorded';
  const minutes = Math.floor((now - Date.parse(time)) / 60000);
  if (minutes < 1) return 'Last contact less than a minute ago';
  if (minutes < 60) return `Last contact ${minutes} min ago`;
  return `Last contact ${dateTime.format(new Date(time))}`;
}

const controls = {
  releasing: ['Releasing worker', 'warn'], parked: ['Taken over · no process', 'warn'],
  launching: ['Opening terminal', 'warn'], manual: ['Manual control', 'warn'],
  returning: ['Returning to worker', 'warn'], uncertain: ['Ownership uncertain', 'bad'],
};

// isActive mirrors activeSession in panelmodel.go: a turn runs, or background
// work the worker reliably reports runs across turns. Quiet is not stale.
const isActive = s => !s.closed && !s.stale && (s.run === 'running' || s.background === 'running');

function backgroundBadge(s) {
  if (s.background === 'running') {
    const n = s.background_tasks || 0;
    return [n === 1 ? 'Background · 1 task' : n > 1 ? `Background · ${n} tasks` : 'Background work', 'good'];
  }
  if (s.background === 'unknown') return ['Background work unknown', 'warn'];
  return null;
}

function sessionCard(s, now) {
  const card = el('article');
  const row = el('div', '', 'row');
  row.append(el('h3', s.title || 'Untitled turn'), el('code', `…${s.session_id.slice(-8)}`));
  card.append(row, el('p', `${adapters[s.agent_type]} · ${s.host}`, 'meta'));

  const states = el('div', '', 'states');
  const badge = (text, tone) => states.append(el('span', text, tone));
  const lost = s.health === 'unreachable';
  const health = s.health[0].toUpperCase() + s.health.slice(1);
  const terminal = ['failed', 'completed', 'cancelled'].includes(s.run);
  if (lost) badge('Unreachable · state unknown', 'bad');
  else if (s.closed) badge(s.health === 'crashed' ? 'Crashed' : 'Closed', s.health === 'crashed' ? 'bad' : '');
  else badge(s.stale ? `Last health: ${health}` : health, s.health === 'unresponsive' ? 'bad' : '');

  // Don't describe a disconnected or gone worker as currently running.
  if (lost || s.stale) badge('Stale', 'warn');
  if (lost || (s.stale && !terminal)) badge(`Last turn state: ${turns[s.run]}`);
  else if (!s.closed || terminal) {
    const tone = s.run === 'failed' ? 'bad' : s.run === 'running' ? 'good' : !s.closed && s.attention.length ? 'warn' : '';
    badge(turns[s.run], tone);
  }
  // Work that outlives the turn, reported apart from the turn state.
  const bg = backgroundBadge(s);
  if (bg) badge(...bg);
  if (s.quiet && isActive(s)) badge('Quiet');
  // More than one request can remain open even if the run state changes.
  for (const kind of ['input', 'permission']) {
    if (s.attention.includes(kind) && s.run !== `waiting_${kind}`) badge(`Needs ${kind}`, 'warn');
  }
  // Manual takeover state; this page only shows it (control is in the local panel).
  if (s.control && !s.closed) badge(...(controls[s.control] || [s.control, 'warn']));
  card.append(states, el('p', contact(s.last_contact_at, now), 'contact'));
  const m = s.milestone;
  if (m && m.run_id && m.run_id === s.run_id) {
    const note = el('p', m.text, 'milestone');
    note.append(el('small', `${m.source} · ${dateTime.format(new Date(m.at))}`));
    card.append(note);
  }
  return card;
}

function render(sessions, now) {
  const attention = [], active = [], lost = [], idle = [];
  for (const s of sessions) {
    if (!s.closed && s.attention.length) attention.push(s);
    else if (isActive(s)) active.push(s);
    // Last known busy, but not observed now. (A manager marks a lost host
    // link for attention; older managers also mark quiet as stale.)
    else if (!s.closed && s.stale && (s.run === 'running' || s.background)) lost.push(s);
    else idle.push(s);
  }
  const groups = [['Needs attention', attention, 'attention'], ['Active', active]];
  if (lost.length) groups.push(['No recent contact', lost]);
  groups.push(['Idle & finished', idle]);
  const sections = document.createDocumentFragment();
  const counts = document.createDocumentFragment();
  for (const [label, items, tone] of groups) {
    const count = el('div', '', tone);
    count.append(el('strong', String(items.length)), label);
    counts.append(count);
    if (!items.length) continue;
    const section = el('section', '', tone);
    const heading = el('h2', label);
    heading.append(el('span', String(items.length)));
    const cards = el('div', '', 'cards');
    for (const s of items) cards.append(sessionCard(s, now));
    section.append(heading, cards);
    sections.append(section);
  }
  if (!sessions.length) sections.append(el('p', 'No open or recently closed sessions.'));
  $('counts').replaceChildren(counts);
  $('sections').replaceChildren(sections);
}

// Live updates arrive over /api/overview/stream: a "snapshot" event on every
// change and a "status" event on connection changes and at least every 15 s.
// A snapshot stays on screen when the connection drops but is marked stale
// until a fresh one arrives.
let snapshot = null, status = null, received = 0, base = NaN, source = null;
const SILENCE = 45000;

// Server time estimate, so relative ages don't depend on the viewer's clock.
// base is the server time of the newest event: a snapshot's snapshot_at or a
// status's confirmed_at.
function serverNow() {
  return Number.isFinite(base) ? base + (performance.now() - received) : Date.now();
}

function connection() {
  const silent = performance.now() - received > SILENCE;
  const current = snapshot && status?.connected && !silent;
  const confirmed = Date.parse(status?.confirmed_at || snapshot?.snapshot_at);
  const polling = current && !status.live;
  $('status').textContent = current ? (polling ? 'Polling' : 'Live') : snapshot ? 'Stale snapshot' : 'Connecting';
  $('connection').className = current ? 'live' : 'offline';
  $('snapshot').textContent = Number.isFinite(confirmed) ? `As of ${clock.format(confirmed)}` : '';
  const notice = !snapshot ? (status && !status.connected ? 'Cannot reach the manager. Retrying automatically.' : '') :
    !current ? `Stale data from ${dateTime.format(confirmed)}. Session states may have changed.` :
    polling ? 'This manager predates live updates and is polled every 10 seconds.' : '';
  $('notice').hidden = !notice;
  $('notice').textContent = notice;
}

function connect() {
  source = new EventSource('/api/overview/stream');
  source.addEventListener('snapshot', e => {
    let data;
    try { data = JSON.parse(e.data); } catch { return; }
    if (!Array.isArray(data.sessions) || !Number.isFinite(Date.parse(data.snapshot_at))) return;
    snapshot = data;
    base = Date.parse(data.snapshot_at);
    received = performance.now();
    render(data.sessions, serverNow());
    connection();
  });
  source.addEventListener('status', e => {
    try { status = JSON.parse(e.data); } catch { return; }
    const confirmed = Date.parse(status.confirmed_at);
    if (Number.isFinite(confirmed)) base = confirmed;
    received = performance.now();
    connection();
  });
  source.onerror = () => {
    status = {...status, connected: false};
    connection();
    // The browser retries by itself unless the response was an HTTP error.
    if (source.readyState === EventSource.CLOSED) setTimeout(connect, 5000);
  };
}

setInterval(() => {
  connection();
  if (snapshot) render(snapshot.sessions, serverNow());
}, 15000);
connect();
