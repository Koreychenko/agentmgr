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
    const tone = s.run === 'failed' ? 'bad' : s.run === 'running' ? 'good' : s.attention.length ? 'warn' : '';
    badge(turns[s.run], tone);
  }
  // More than one request can remain open even if the run state changes.
  for (const kind of ['input', 'permission']) {
    if (s.attention.includes(kind) && s.run !== `waiting_${kind}`) badge(`Needs ${kind}`, 'warn');
  }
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
  const attention = [], active = [], quiet = [], idle = [];
  for (const s of sessions) {
    if (s.attention.length) attention.push(s);
    else if (!s.closed && s.run === 'running') (s.stale ? quiet : active).push(s);
    else idle.push(s);
  }
  const groups = [['Needs attention', attention, 'attention'], ['Active', active]];
  if (quiet.length) groups.push(['No recent contact', quiet]);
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

let lastSnapshot = null;
let timer, pending;
function connection(error) {
  const stale = lastSnapshot && (error || Date.now() - lastSnapshot > 30000);
  $('status').textContent = error ? 'Disconnected' : stale ? 'Stale snapshot' : 'Connected';
  $('connection').className = error || stale ? 'offline' : 'live';
  $('snapshot').textContent = lastSnapshot ? `As of ${clock.format(lastSnapshot)}` : '';
  $('notice').hidden = !error && !stale;
  $('notice').textContent = error && !lastSnapshot ? 'Cannot reach the manager. Retrying automatically.' :
    stale ? `Stale data from ${dateTime.format(lastSnapshot)}. Session states may have changed.` : '';
}

async function refresh() {
  if (document.hidden || pending) return;
  const request = new AbortController();
  pending = request;
  const timeout = setTimeout(() => request.abort(), 8000);
  try {
    const response = await fetch('/api/overview', {cache: 'no-store', signal: request.signal});
    if (!response.ok) throw new Error();
    const data = await response.json();
    const time = Date.parse(data.snapshot_at);
    if (!Number.isFinite(time)) throw new Error();
    if (pending !== request) return;
    render(data.sessions, time);
    lastSnapshot = time;
    connection(false);
  } catch {
    if (pending === request) connection(true);
  } finally {
    clearTimeout(timeout);
    if (pending === request) {
      pending = null;
      if (!document.hidden) timer = setTimeout(refresh, 10000);
    }
  }
}

document.addEventListener('visibilitychange', () => {
  clearTimeout(timer);
  pending?.abort();
  pending = null;
  if (!document.hidden) {
    if (lastSnapshot && Date.now() - lastSnapshot > 30000) connection(false);
    refresh();
  }
});
refresh();
