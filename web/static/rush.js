// rush's panel: a client of rush's public API under /v1/, as the virtual
// buyers are. It never writes HTML from strings: every node is built with
// textContent.
'use strict';

const $ = id => document.getElementById(id);
const body = document.body;
const perBuyer = Number(body.dataset.perBuyer) || 4;

function el(tag, attrs = {}, ...kids) {
  const e = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (v === undefined || v === null || v === false) continue;
    if (k === 'text') e.textContent = v;
    else if (k === 'on') for (const [ev, fn] of Object.entries(v)) e.addEventListener(ev, fn);
    else if (k.startsWith('data-') || k.startsWith('aria-') || k === 'class' || k === 'type' || k === 'title' || k === 'role') e.setAttribute(k, v === true ? '' : v);
    else e[k] = v;
  }
  for (const kid of kids) if (kid !== null && kid !== undefined && kid !== false) e.append(kid);
  return e;
}

const time = t => t ? new Date(t).toLocaleTimeString() : '';
const money = cents => (cents / 100).toFixed(2);
const left = ms => {
  const s = Math.max(0, Math.round(ms / 1000));
  return `${Math.floor(s / 60)}:${String(s % 60).padStart(2, '0')}`;
};
const store = {
  get(k) { try { return JSON.parse(sessionStorage.getItem(k)); } catch { return null; } },
  set(k, v) { try { sessionStorage.setItem(k, JSON.stringify(v)); } catch { /* private mode */ } },
  del(k) { try { sessionStorage.removeItem(k); } catch { /* private mode */ } },
};
const newKey = () => (crypto.randomUUID ? crypto.randomUUID() : String(Math.random()).slice(2) + Date.now());

const state = {
  sale: null, nextSaleAt: null,
  place: null, placeAt: 0,
  picked: new Set(),
  orders: [], selected: null,
  scenario: 'ok',
  ledger: null, hooks: null, report: null, bots: null,
};

// The buyer this page is: a token from POST /v1/buyers, kept for the tab.
let buyerPromise = null;
async function token() {
  const kept = store.get('rush.buyer');
  if (kept && new Date(kept.expires_at) - Date.now() > 60e3) return kept.token;
  if (!buyerPromise) {
    buyerPromise = (async () => {
      const r = await call('POST', '/v1/buyers', {auth: false});
      buyerPromise = null;
      if (r.status !== 201) throw new Error('no buyer token');
      store.set('rush.buyer', r.data);
      return r.data.token;
    })();
  }
  return buyerPromise;
}

async function call(method, path, {body: payload, key, entry, auth = true, log = false} = {}) {
  const headers = {};
  try {
    if (auth) headers.Authorization = 'Bearer ' + await token();
  } catch {
    return {status: 0, data: {error: {code: 'offline', message: 'rush did not answer'}}};
  }
  if (payload !== undefined) headers['Content-Type'] = 'application/json';
  if (key) headers['Idempotency-Key'] = key;
  if (entry) headers['Rush-Entry'] = entry;
  let res, data = null;
  try {
    res = await fetch(path, {method, headers, body: payload === undefined ? undefined : JSON.stringify(payload)});
    data = await res.json().catch(() => null);
  } catch {
    if (log) addLog(method, path, 0, 'no answer');
    return {status: 0, data: {error: {code: 'offline', message: 'rush did not answer'}}};
  }
  if (res.status === 401 && auth) store.del('rush.buyer');
  if (log) addLog(method, path, res.status, data?.error?.code || '', key);
  return {status: res.status, data, retryAfter: Number(res.headers.get('Retry-After')) || 0};
}

function addLog(method, path, status, note, key) {
  const li = el('li', {},
    el('span', {class: 'status', 'data-s': status >= 200 && status < 300 ? 'ok' : status === 0 || status >= 500 ? 'broken' : 'waiting', text: String(status || '—')}),
    el('code', {class: 'path', text: `${method} ${path}`}),
    key ? el('span', {class: 'muted small mono', text: 'key ' + key.slice(0, 8)}) : null,
    note ? el('span', {class: 'muted small', text: note}) : null);
  const log = $('log');
  log.prepend(li);
  while (log.children.length > 12) log.lastChild.remove();
}

function flash(target, text, kind = 'ok') {
  const f = $(target);
  f.textContent = text;
  f.dataset.kind = kind;
  f.hidden = false;
}

// The sale

function saleOpen() { return state.sale && state.sale.status === 'open'; }

function renderSale() {
  const s = state.sale;
  const st = $('sale-status');
  if (!s) {
    st.dataset.s = 'none';
    st.textContent = 'no sale';
    $('sale-title').textContent = 'No sale yet';
    $('sale-venue').textContent = '';
    $('sale-when').textContent = 'Start one: the virtual buyers come at once.';
  } else {
    st.dataset.s = s.status;
    st.textContent = s.status;
    $('sale-title').textContent = s.title;
    $('sale-venue').textContent = ' · ' + s.venue + ' · ' + money(s.price) + ' credits a seat';
    let when = '';
    if (s.status === 'opening') when = 'Opening: making its seats in the ledger and its session in settle.';
    if (s.status === 'open') when = `Closes when sold out, when nobody new comes for a while, or in ${left(new Date(s.ends_at) - Date.now())}.`;
    if (s.status === 'closing') when = `Closing (${reason(s.close_reason)}): no new orders; waiting for those under way, then a last reconciliation.`;
    if (s.status === 'closed') when = `Closed at ${time(s.closed_at)}: ${reason(s.close_reason)}.`;
    $('sale-when').textContent = when;
  }
  const busy = s && s.status !== 'closed';
  const wait = state.nextSaleAt ? new Date(state.nextSaleAt) - Date.now() : 0;
  $('start').disabled = busy || wait > 0;
  $('start-hint').textContent = busy ? 'A sale is under way: join it.' : wait > 0 ? `The next sale may start in ${Math.ceil(wait / 1000)} s.` : '';
  $('reconcile').disabled = !s || s.status === 'opening' || s.status === 'closed';
  renderCounts();
  renderMap();
  renderLine();
}

const reason = r => ({sold_out: 'sold out', idle: 'nobody new came', time_up: 'its time was up', closed: 'closed'})[r] || r || '';

function renderCounts() {
  const s = state.sale;
  const has = s && s.capacity > 0;
  $('c-free').textContent = has ? s.free : '–';
  $('c-held').textContent = has ? s.held : '–';
  $('c-sold').textContent = has ? s.sold : '–';
  const ok = has && s.free + s.held + s.sold === s.capacity;
  $('c-cap').textContent = has ? `${s.capacity} ${ok ? '✓' : '✗'}` : '–';
  $('c-sum').dataset.ok = has ? String(ok) : '';
}

let mapSale = null;
function renderMap() {
  const s = state.sale, map = $('map');
  if (!s) { map.replaceChildren(); mapSale = null; return; }
  if (mapSale !== s.id) {
    mapSale = s.id;
    const row = seat => seat.replace(/\d+$/, '');
    const perRow = s.seats.filter(x => row(x) === row(s.seats[0])).length;
    map.style.gridTemplateColumns = `repeat(${perRow}, minmax(0, 1fr))`;
    map.replaceChildren(...s.seats.map(seat => el('button', {type: 'button', class: 'seat', title: seat, 'aria-label': seat,
      'data-seat': seat, on: {click: () => pick(seat)}})));
  }
  const mine = mySeats();
  for (const b of map.children) {
    const seat = b.dataset.seat;
    const st = (s.seat_map && s.seat_map[seat]) || 'free';
    b.dataset.s = st;
    b.dataset.mine = String(mine.has(seat));
    b.dataset.picked = String(state.picked.has(seat));
    b.title = `${seat}: ${mine.has(seat) ? 'yours' : st}`;
    b.disabled = !(st === 'free' && admitted()) && !state.picked.has(seat);
  }
}

const active = ['holding', 'held', 'paying', 'confirmed', 'refunding'];
function mySeats() {
  const out = new Set();
  for (const o of state.orders) if (state.sale && o.sale === state.sale.id && active.includes(o.status)) o.seats.forEach(x => out.add(x));
  return out;
}

function pick(seat) {
  if (state.picked.has(seat)) state.picked.delete(seat);
  else if (state.picked.size + mySeats().size < perBuyer) state.picked.add(seat);
  else return flash('flash', `A buyer may have ${perBuyer} seats of a sale.`, 'bad');
  renderPick();
  renderMap();
}

function renderPick() {
  const seats = [...state.picked].sort();
  $('picked').textContent = seats.length ? seats.join(' ') : 'none';
  $('hold').disabled = !seats.length || !admitted();
  $('hold').textContent = seats.length ? `Hold ${seats.length} seat${seats.length > 1 ? 's' : ''}` : 'Hold seats';
}

// The waiting room

function admitted() {
  const p = state.place;
  return saleOpen() && p && p.sale === state.sale.id && p.status === 'admitted' && new Date(p.expires_at) > Date.now();
}

function renderLine() {
  const p = state.place && state.sale && state.place.sale === state.sale.id ? state.place : null;
  const join = $('join'), text = $('line-text'), meter = $('line-meter');
  join.hidden = !!p;
  join.disabled = !saleOpen();
  meter.hidden = !p || p.status !== 'waiting';
  $('pick').hidden = !admitted();
  if (!state.sale || state.sale.status === 'closed') text.textContent = 'Start a sale, then join its waiting room.';
  else if (!p) text.textContent = saleOpen() ? `${state.sale.free + state.sale.held} seats not sold yet. Join, and wait your turn.` : 'The sale is not taking new buyers.';
  else if (p.status === 'waiting') {
    text.replaceChildren('You are number ', el('b', {text: p.number}), `: ${p.ahead} ahead of you, ${p.let_in} of ${p.waiting + p.let_in} let in so far.`);
    $('line-bar').style.width = `${Math.min(100, 100 * p.let_in / p.number)}%`;
  } else if (p.status === 'admitted') {
    const until = new Date(p.expires_at) - Date.now();
    text.textContent = until > 0 ? `You are in (number ${p.number}). Pick seats on the map; your entry lasts ${left(until)}.` : 'Your entry has expired: holds you have can still be paid.';
  } else text.textContent = 'Your entry has expired: holds you have can still be paid.';
  renderPick();
}

async function joinLine() {
  if (!saleOpen()) return;
  const r = await call('POST', `/v1/sales/${state.sale.id}/queue`, {log: true});
  if (r.status === 200 || r.status === 201) setPlace(r.data);
  else flash('flash', r.data?.error?.message || 'Could not join.', 'bad');
}

function setPlace(p) {
  state.place = p;
  state.placeAt = Date.now() + (p.poll_after_ms || 1000);
  store.set('rush.place', p);
  renderLine();
  renderMap();
}

async function pollLine() {
  const p = state.place;
  if (!p || !state.sale || p.sale !== state.sale.id || p.status !== 'waiting' || Date.now() < state.placeAt) return;
  const r = await call('GET', `/v1/sales/${p.sale}/queue`);
  if (r.status === 200) setPlace(r.data);
  else state.placeAt = Date.now() + 2000;
}

// Holding and paying

async function hold() {
  const seats = [...state.picked].sort();
  if (!seats.length || !admitted()) return;
  const key = newKey(), twice = $('twice').checked;
  $('hold').disabled = true;
  const send = () => call('POST', '/v1/orders', {body: {sale: state.sale.id, seats}, key, entry: state.place.entry, log: true});
  let r;
  for (let i = 0; i < 20; i++) {
    const rs = await Promise.all(twice && i === 0 ? [send(), send()] : [send()]);
    r = rs[0];
    if (rs.length === 2) {
      const ids = rs.map(x => x.data?.id || x.data?.error?.order?.id || '—');
      flash('flash', `Sent twice at once with key ${key.slice(0, 8)}…: answers ${rs[0].status} and ${rs[1].status}, ${ids[0] === ids[1] ? 'one order, ' + ids[0] : 'orders ' + ids.join(' and ')}.`, ids[0] === ids[1] ? 'ok' : 'bad');
    }
    if (r.status === 202 || r.status === 429 || r.status === 0 || r.status >= 500) {
      await sleep(Math.max(1000, r.retryAfter * 1000));
      continue;
    }
    break;
  }
  state.picked.clear();
  renderPick();
  const err = r.data?.error;
  if (r.status === 200 || r.status === 201) {
    select(r.data.id);
    if (!twice) flash('flash', `Held ${seats.join(' ')} until ${time(r.data.deadline)}. Pay, let them go, or walk away.`);
  } else if (err?.code === 'seat_taken') flash('flash', `Seat ${err.seat || ''} was taken by someone faster. Pick again.`, 'bad');
  else flash('flash', err?.message || 'The hold did not go through.', 'bad');
  await refreshOrders();
  $('hold').disabled = false;
}

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));

function heldOrder() {
  return state.orders.find(o => state.sale && o.sale === state.sale.id && (o.status === 'held' || o.status === 'holding'));
}

function renderHeld() {
  const o = heldOrder();
  $('held').hidden = !o;
  if (!o) return;
  $('held-id').textContent = o.id;
  $('held-seats').textContent = o.seats.join(' ');
  $('held-amount').textContent = money(o.amount) + ' credits';
  const ms = new Date(o.deadline) - Date.now();
  $('held-left').textContent = ms > 0 ? left(ms) + ' left' : 'expired';
  $('held-left').dataset.late = String(ms < 20e3);
  $('pay').disabled = o.status !== 'held' || ms <= 0;
}

function setScenario(s) {
  state.scenario = s;
  for (const b of $('scenarios').querySelectorAll('[data-scenario]')) b.setAttribute('aria-pressed', String(b.dataset.scenario === s));
}

async function pay() {
  const o = heldOrder();
  if (!o) return;
  const r = await call('POST', `/v1/orders/${o.id}/pay`, {body: {scenario: state.scenario}, log: true});
  if (r.status === 202) {
    select(o.id);
    flash('flash', `Paying ${o.id} with ${state.scenario}: follow it in your orders.`);
  } else flash('flash', r.data?.error?.message || 'Could not pay.', 'bad');
  refreshOrders();
}

async function act(id, action) {
  const r = await call('POST', `/v1/orders/${id}/${action}`, {log: true});
  if (r.status >= 300) flash('flash', r.data?.error?.message || `Could not ${action}.`, 'bad');
  refreshOrders();
}

// Orders

const explain = {
  holding: 'asking the ledger for the seats',
  held: 'the ledger holds the seats until the deadline',
  paying: 'the saga is under way',
  confirmed: 'seats sold, tickets issued',
  refunding: 'the payment is being refunded',
  refunded: 'the payment was refunded',
  rejected: 'another buyer held a seat first',
  expired: 'the deadline passed unpaid: the seats went back on sale',
  cancelled: 'let go: the seats went back on sale',
  failed: 'the payment failed: the seats went back on sale',
};
const reasons = {
  late_payment: 'the payment came after the hold had ended, so it was refunded',
  requested: 'refunded as you asked: tickets revoked, seats back on sale',
  reservation_expired: 'not paid in time',
  refund_failed: 'the bank would not refund it: the order stands',
};
const kindOf = status => ['confirmed'].includes(status) ? 'ok' : ['failed', 'rejected', 'expired', 'cancelled'].includes(status) ? 'bad' :
  ['refunding', 'refunded'].includes(status) ? 'warn' : '';

async function refreshOrders() {
  const r = await call('GET', '/v1/orders');
  if (r.status !== 200) return;
  state.orders = r.data.data || [];
  renderOrders();
  renderHeld();
  renderMap();
  if (state.selected) refreshOrder();
}

function renderOrders() {
  const tbody = $('order-list').tBodies[0];
  $('orders-none').hidden = state.orders.length > 0;
  tbody.replaceChildren(...state.orders.map(o => el('tr', {class: 'pick', 'aria-selected': String(o.id === state.selected), on: {click: () => select(o.id)}},
    el('td', {}, el('code', {text: o.id})), el('td', {class: 'mono', text: o.seats.join(' ')}), el('td', {class: 'num', text: money(o.amount)}),
    el('td', {class: 'mono', text: o.scenario || '—'}), el('td', {}, el('span', {class: 'status', 'data-s': o.status, text: o.status})))));
}

function select(id) {
  state.selected = id;
  $('order').hidden = false;
  renderOrders();
  refreshOrder();
}

let orderBusy = false;
async function refreshOrder() {
  if (orderBusy || !state.selected) return;
  orderBusy = true;
  try {
    const r = await call('GET', `/v1/orders/${state.selected}`);
    if (r.status !== 200) return;
    const o = r.data;
    $('od-id').textContent = o.id;
    $('od-status').dataset.s = o.status;
    $('od-status').textContent = o.status;
    $('od-why').textContent = [explain[o.status], reasons[o.reason] || o.reason].filter(Boolean).join('; ');
    $('od-timeline').replaceChildren(...o.timeline.map(e => el('li', {'data-kind': kindOf(e.status)},
      el('span', {class: 'step', text: e.status}), el('span', {class: 'when', text: time(e.at)}),
      e.detail ? el('span', {class: 'why', text: e.detail}) : null)));
    const actions = [];
    if (o.status === 'held' || o.status === 'holding') actions.push(el('button', {type: 'button', text: 'Let them go', on: {click: () => act(o.id, 'cancel')}}));
    if (o.status === 'confirmed') actions.push(el('button', {type: 'button', text: 'Refund', on: {click: () => act(o.id, 'refund')}}));
    $('od-actions').replaceChildren(...actions);
    const tickets = o.tickets || [];
    $('od-tickets').replaceChildren(...(tickets.length ? [el('h3', {text: 'Tickets'}), el('ul', {class: 'tickets'}, ...tickets.map(t => el('li', {},
      el('b', {text: t.seat}), el('code', {text: t.code}),
      t.revoked_at ? el('span', {class: 'bad small', text: 'revoked'}) : t.used_at ? el('span', {class: 'muted small', text: 'used ' + time(t.used_at)}) : null,
      el('button', {type: 'button', class: 'link', text: 'take to the door', on: {click: () => { $('code').value = t.code; $('door').scrollIntoView(); }}}))))] : []));
    $('od-payment').textContent = o.payment_id || '';
    $('od-settle-none').hidden = !!o.payment_id;
    if (!o.payment_id) { $('od-settle').replaceChildren(); return; }
    const p = await call('GET', `/v1/orders/${o.id}/payment`);
    if (p.status === 200) {
      $('od-settle').replaceChildren(...(p.data.timeline || []).map(s => el('li', {'data-kind': s.status === 'failed' ? 'bad' : s.status === 'succeeded' ? 'ok' : ''},
        el('span', {class: 'step', text: s.step}), el('span', {class: 'when', text: time(s.at)}),
        el('span', {class: 'why', text: s.status + (s.detail ? ' · ' + s.detail : '')}))));
    } else {
      $('od-settle').replaceChildren(el('li', {}, el('span', {class: 'why', text: 'settle no longer has it: the sale\'s session has ended.'})));
    }
  } finally {
    orderBusy = false;
  }
}

// Faults

async function fault(kind) {
  if (kind === 'timeout') {
    setScenario('bank_timeout');
    $('you').scrollIntoView();
    return flash('fault-result', 'bank_timeout is picked: hold seats, then pay. The bank charges and never answers; settle asks it, and the order still ends once.');
  }
  if (kind === 'twice') {
    $('twice').checked = true;
    $('you').scrollIntoView();
    return flash('fault-result', 'Ticked: the next hold sends the same request, with one Idempotency-Key, twice at once.');
  }
  if (kind === 'walk') {
    $('you').scrollIntoView();
    return flash('fault-result', 'Hold seats and don\'t pay. When the countdown ends a job releases them: watch them turn free on the map, and the order turn expired.');
  }
  if (kind === 'leader') {
    const r = await call('POST', '/v1/faults/ledger-leader', {log: true});
    if (r.status === 200) flash('fault-result', `Killed node ${r.data.killed_node}, leader in term ${r.data.term}. Its supervisor starts it again in a few seconds; the other two elect a new leader meanwhile.`);
    else flash('fault-result', r.data?.error?.message || 'The kill did not happen.', 'bad');
    refreshLedger();
  }
  if (kind === 'hooks') {
    if (!state.sale) return flash('fault-result', 'Start a sale first.', 'bad');
    const r = await call('POST', '/v1/faults/webhooks', {body: {sale: state.sale.id}, log: true});
    if (r.status === 200) flash('fault-result', `rush's receiver answers 503 until ${time(r.data.broken_until)}. Pay meanwhile: the saga asks settle, and the webhooks come later.`);
    else flash('fault-result', r.data?.error?.message || 'Could not break the receiver.', 'bad');
    refreshHooks();
  }
}

async function refreshLedger() {
  if (body.dataset.faults !== 'true') { $('nodes').replaceChildren(el('p', {class: 'muted small', text: 'Not shown here.'})); return; }
  const r = await call('GET', '/v1/ledger', {auth: false});
  if (r.status !== 200) return;
  const lead = r.data.nodes.find(n => n.role === 'leader');
  $('lead').textContent = lead ? `leader: node ${lead.id}, term ${lead.term}` : 'electing a leader…';
  $('nodes').replaceChildren(...r.data.nodes.map(n => {
    const down = !n.up || n.process === 'killed';
    const back = n.restart_at ? Math.max(0, Math.ceil((n.restart_at - Date.now()) / 1000)) : 0;
    return el('div', {class: 'node card', 'data-lead': String(n.role === 'leader'), 'data-down': String(down)},
      el('header', {}, el('b', {text: `node ${n.id}`}), el('span', {class: 'status', 'data-s': down ? 'killed' : n.role,
        text: !down ? n.role : n.process === 'killed' ? 'killed' : n.process === 'running' ? 'starting' : 'down'})),
      el('span', {class: 'small muted', text: down ? (back ? `back in ${back} s` : 'starting') : `term ${n.term} · commit ${n.commit}`}));
  }));
  const ready = r.data.leader_kill_ready_at ? new Date(r.data.leader_kill_ready_at) - Date.now() : 0;
  $('leader-hint').textContent = ready > 0 ? `Again in ${Math.ceil(ready / 1000)} s.` : '';
}

async function refreshHooks() {
  if (!state.sale) return;
  const r = await call('GET', `/v1/sales/${state.sale.id}/webhooks`, {auth: false});
  if (r.status !== 200) return;
  const h = r.data;
  $('wh-receiver').dataset.s = h.receiver;
  $('wh-receiver').textContent = h.receiver === 'broken' ? `receiver broken until ${time(h.broken_until)}` : 'receiver ok';
  $('wh-total').textContent = h.total ? `${h.total} received, signatures checked` : '';
  $('wh-none').hidden = h.data.length > 0;
  $('webhooks').replaceChildren(...h.data.map(d => {
    const late = (new Date(d.received_at) - new Date(d.created_at)) / 1000;
    return el('li', {}, el('span', {class: 'type', text: d.type}), el('code', {class: 'muted', text: d.payment}),
      d.order ? el('span', {class: 'small', text: 'order ' + d.order}) : null,
      el('span', {class: 'next', text: `received ${time(d.received_at)}${late > 2 ? `, ${Math.round(late)} s after it was sent first` : ''}`}));
  }));
  const ready = h.break_ready_at ? new Date(h.break_ready_at) - Date.now() : 0;
  $('hooks-hint').textContent = ready > 0 ? `Again in ${Math.ceil(ready / 1000)} s.` : '';
}

async function refreshBots() {
  if (!state.sale) return;
  const r = await call('GET', `/v1/sales/${state.sale.id}/buyers`, {auth: false});
  if (r.status !== 200) {
    $('bots-state').textContent = '';
    $('bots').replaceChildren(el('dt', {text: 'none'}), el('dd', {class: 'muted', text: 'came to this sale'}));
    return;
  }
  const rep = r.data.report, c = rep.counts || {};
  $('bots-state').textContent = r.data.done ? `done in ${Math.round(rep.elapsed_ns / 1e9)} s` : `${Math.round(rep.elapsed_ns / 1e9)} s in`;
  const rows = [['arrived', `${c.joined || 0} / ${rep.buyers}`], ['let in', c.let_in || 0], ['holds', c.held || 0],
    ['seat taken', c.seat_taken || 0], ['seats bought', rep.seats_bought], ['walked away', c.abandoned || 0],
    ['sent twice', c.sent_twice || 0], ['retried', c.retried || 0], ['gave up', (c.gave_up || 0) + (c.sold_out || 0)], ['errors', c.error || 0]];
  $('bots').replaceChildren(...rows.flatMap(([k, v]) => [el('dt', {text: k}), el('dd', {text: String(v)})]));
}

// The result

async function refreshReport() {
  if (!state.sale || state.sale.status === 'opening') return;
  const r = await call('GET', `/v1/sales/${state.sale.id}/reconciliation`, {auth: false});
  if (r.status === 200) renderReport(r.data);
}

function renderReport(rep) {
  state.report = rep;
  const settled = rep.under_way === 0;
  const item = (ok, text) => el('li', {'data-ok': ok === null ? 'wait' : String(ok), text});
  $('verdict').replaceChildren(
    item(settled ? rep.sold === rep.confirmed_seats && rep.tickets === rep.sold : null,
      `Seats sold ${rep.sold} = seats of confirmed orders ${rep.confirmed_seats} = valid tickets ${rep.tickets}`),
    item(settled ? rep.payments_kept === rep.confirmed_orders : null,
      `Payments kept ${rep.payments_kept} (${money(rep.payments_kept_amount)} credits) = confirmed orders ${rep.confirmed_orders}; ` +
      `${rep.payments_failed} failed, ${rep.payments_refunded} refunded`),
    item(rep.oversold === 0, `Seats sold twice: ${rep.oversold}`),
    item(rep.double_charged === 0, `Buyers charged twice: ${rep.double_charged}`),
    item(rep.leaked_holds === 0, `Holds left behind by orders that ended: ${rep.leaked_holds}`),
    item(settled ? true : null, settled ? `All ${rep.orders} orders judged` : `${rep.under_way} of ${rep.orders} orders under way, judged next time`),
    item(rep.clean, rep.clean ? `Reconciliation clean at ${time(rep.at)}${rep.final ? ', as the sale closed' : ''}` :
      `${rep.findings.length} found at ${time(rep.at)}, ${rep.findings.filter(f => f.fixed).length} fixed`));
  $('report').replaceChildren(...(rep.findings.length ? [el('ul', {}, ...rep.findings.map(f => el('li', {},
    el('code', {text: f.kind}), ' ', f.order ? el('code', {class: 'muted', text: f.order}) : '', ' ', f.detail,
    f.fixed ? el('b', {class: 'ok', text: ` → ${f.fixed}`}) : el('b', {class: 'bad', text: ' → left for a person'}))))] : []));
}

async function reconcile() {
  if (!state.sale) return;
  $('reconcile').disabled = true;
  const r = await call('POST', `/v1/sales/${state.sale.id}/reconciliation`, {log: true});
  if (r.status === 200) {
    renderReport(r.data);
    $('rec-hint').textContent = `Took ${r.data.took_ms} ms.`;
  } else $('rec-hint').textContent = r.data?.error?.message || 'Could not reconcile.';
  setTimeout(() => { $('reconcile').disabled = !state.sale || state.sale.status === 'closed'; }, 2000);
}

async function admit(e) {
  e.preventDefault();
  const code = $('code').value.trim();
  if (!code) return;
  const r = await call('POST', '/v1/tickets/admit', {body: {code}, auth: false, log: true});
  const err = r.data?.error;
  if (r.status === 200) flash('door-result', `Welcome: seat ${r.data.ticket.seat}, order ${r.data.ticket.order}. This code will not open the door again.`);
  else if (err?.code === 'ticket_already_used') flash('door-result', `Refused: this ticket was used at ${time(err.used_at)}.`, 'bad');
  else if (err?.code === 'ticket_revoked') flash('door-result', 'Refused: this ticket was refunded.', 'bad');
  else if (err?.code === 'not_a_ticket') flash('door-result', 'Refused: rush never signed this code.', 'bad');
  else flash('door-result', err?.message || 'The door did not answer.', 'bad');
}

// Starting a sale

async function start() {
  $('start').disabled = true;
  const r = await call('POST', '/v1/sales', {log: true});
  if (r.status === 201) flash('flash', `Sale ${r.data.id} is open. The virtual buyers are on their way: join the waiting room now.`);
  else flash('flash', r.data?.error?.message || 'Could not start a sale.', 'bad');
  await refreshSale();
}

let lastSale = null;
async function refreshSale() {
  const r = await call('GET', '/v1/sales/current', {auth: false});
  if (r.status !== 200) return;
  state.sale = r.data.sale;
  state.nextSaleAt = r.data.next_sale_at;
  if (state.sale && state.sale.id !== lastSale) {
    lastSale = state.sale.id;
    state.picked.clear();
    const kept = store.get('rush.place');
    state.place = kept && kept.sale === state.sale.id ? kept : null;
    $('report').replaceChildren();
    $('verdict').replaceChildren(el('li', {text: 'Not reconciled yet: it runs every minute, or now if you ask.'}));
    refreshHooks(); refreshBots(); refreshReport();
  }
  renderSale();
  renderHeld();
}

// Polling: often while the tab is seen, rarely when not.

let tick = 0;
async function loop() {
  tick++;
  try {
    await refreshSale();
    await pollLine();
    if (tick % 2 === 0) await refreshOrders();
    if (tick % 2 === 1) { await refreshLedger(); await refreshHooks(); await refreshBots(); }
    if (tick % 4 === 0) await refreshReport();
  } finally {
    setTimeout(loop, document.hidden ? 10000 : 1500);
  }
}

function init() {
  $('start').addEventListener('click', start);
  $('join').addEventListener('click', joinLine);
  $('hold').addEventListener('click', hold);
  $('clear').addEventListener('click', () => { state.picked.clear(); renderPick(); renderMap(); });
  $('pay').addEventListener('click', pay);
  $('cancel').addEventListener('click', () => { const o = heldOrder(); if (o) act(o.id, 'cancel'); });
  for (const b of $('scenarios').querySelectorAll('[data-scenario]')) b.addEventListener('click', () => setScenario(b.dataset.scenario));
  for (const b of document.querySelectorAll('[data-fault]')) b.addEventListener('click', () => fault(b.dataset.fault));
  $('reconcile').addEventListener('click', reconcile);
  $('admit').addEventListener('submit', admit);
  document.addEventListener('visibilitychange', () => { if (!document.hidden) refreshSale(); });
  setInterval(renderHeld, 1000);
  refreshOrders();
  loop();
}

init();
