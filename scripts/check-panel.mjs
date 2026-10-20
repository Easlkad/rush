// Browser check of rush's panel (scripts/dev.sh, on :8090) with Chrome's
// DevTools protocol and Node's stdlib only. It starts a sale, kills the
// ledger's leader while the virtual buyers arrive, cuts settle's webhooks
// off, queues against the buyers, holds seats with the same checkout sent
// twice at once, pays, lets a hold go, takes a ticket to the door twice,
// and once the sale has closed checks the result: seats sold = payments
// kept = tickets, nothing sold or charged twice, no hold left, the last
// reconciliation clean. No overflow at 400 px or on desktop, no console or
// CSP errors. Screenshots go to $ARTIFACTS (.artifacts).
//
//   node scripts/check-panel.mjs            RUSH_URL=http://localhost:8090
import {spawn} from 'node:child_process';
import {mkdtemp, readFile, writeFile, mkdir} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import assert from 'node:assert/strict';

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
const profile = await mkdtemp(join(tmpdir(), 'rush-panel-'));
const chrome = process.env.CHROME_BIN || 'C:/Program Files/Google/Chrome/Application/chrome.exe';
const browser = spawn(chrome, ['--headless=new', '--disable-gpu', '--disable-background-networking', '--no-first-run', '--no-default-browser-check',
  '--remote-debugging-port=0', `--user-data-dir=${profile}`], {windowsHide: true, stdio: 'ignore'});
const base = process.env.RUSH_URL || 'http://localhost:8090';
const out = process.env.ARTIFACTS || '.artifacts';
let ws;
try {
  await mkdir(out, {recursive: true});
  let port;
  for (let i = 0; i < 100; i++) {
    try { port = Number((await readFile(join(profile, 'DevToolsActivePort'), 'utf8')).split('\n')[0]); break; } catch { await sleep(100); }
  }
  assert(port, 'Chrome did not expose DevTools');
  const target = await fetch(`http://127.0.0.1:${port}/json/new?about:blank`, {method: 'PUT'}).then(r => r.json());
  ws = new WebSocket(target.webSocketDebuggerUrl);
  await new Promise((resolve, reject) => { ws.addEventListener('open', resolve, {once: true}); ws.addEventListener('error', reject, {once: true}); });
  let seq = 0;
  const pending = new Map(), errors = [];
  ws.addEventListener('message', event => {
    const msg = JSON.parse(event.data);
    if (msg.id) { const item = pending.get(msg.id); if (item) { pending.delete(msg.id); msg.error ? item.reject(new Error(JSON.stringify(msg.error))) : item.resolve(msg.result); } }
    if (msg.method === 'Runtime.exceptionThrown') errors.push(msg.params.exceptionDetails.text + ' ' + JSON.stringify(msg.params.exceptionDetails.exception?.description || ''));
    if (msg.method === 'Runtime.consoleAPICalled' && msg.params.type === 'error') errors.push(JSON.stringify(msg.params.args.map(a => a.value)));
    // An answer the page expects (no report yet, a seat taken, a cooldown) is logged by Chrome as a failed resource.
    if (msg.method === 'Log.entryAdded' && msg.params.entry.level === 'error' && !/status of (404|409|429)/.test(msg.params.entry.text)) errors.push(msg.params.entry.text + ' ' + (msg.params.entry.url || ''));
  });
  const send = (method, params = {}) => new Promise((resolve, reject) => { const id = ++seq; pending.set(id, {resolve, reject}); ws.send(JSON.stringify({id, method, params})); });
  await send('Runtime.enable'); await send('Log.enable'); await send('Page.enable');
  const evaluate = async expression => {
    const result = await send('Runtime.evaluate', {expression, returnByValue: true, awaitPromise: true});
    if (result.exceptionDetails) throw new Error(JSON.stringify(result.exceptionDetails));
    return result.result.value;
  };
  const text = sel => `(document.querySelector(${JSON.stringify(sel)})||{innerText:""}).innerText`;
  const until = async (expression, timeout = 15000, what = expression) => {
    const end = Date.now() + timeout;
    while (Date.now() < end) { if (await evaluate(expression)) return; await sleep(200); }
    throw new Error(`Timed out: ${what}\nsale: ${await evaluate(text('.salebar'))}\nflash: ${await evaluate(text('#flash'))}\n` +
      `fault: ${await evaluate(text('#fault-result'))}\nline: ${await evaluate(text('#line-text'))}\nverdict: ${await evaluate(text('#verdict'))}`);
  };
  const width = async w => send('Emulation.setDeviceMetricsOverride', {width: w, height: 900, deviceScaleFactor: 1, mobile: false});
  const go = async (url, ready = 'true') => { await send('Page.navigate', {url}); await until(`document.readyState==="complete" && ${ready}`); };
  const noOverflow = async what => assert(await evaluate('document.documentElement.scrollWidth<=document.documentElement.clientWidth'), `${what} overflows`);
  const screenshot = async name => {
    const metrics = await send('Page.getLayoutMetrics');
    const shot = await send('Page.captureScreenshot', {format: 'png', captureBeyondViewport: true,
      clip: {x: 0, y: 0, width: metrics.cssContentSize.width, height: metrics.cssContentSize.height, scale: 1}});
    await writeFile(join(out, name), Buffer.from(shot.data, 'base64'));
  };
  const click = async sel => evaluate(`document.querySelector(${JSON.stringify(sel)}).click()`);
  const status = text('#sale-status');
  const rows = '[...document.querySelectorAll("#order-list tbody tr")]';
  const timeline = text('#od-timeline');
  const pickFree = n => evaluate(`(()=>{const s=[...document.querySelectorAll('.seat[data-s="free"]:not(:disabled)')].slice(0,${n}); s.forEach(b=>b.click()); return s.length})()`);

  // Before: the notice, no card fields anywhere.
  await width(400);
  await go(base + '/', 'document.getElementById("start")');
  assert((await evaluate(text('.notice'))).includes('Sandbox'), 'no sandbox notice');
  assert(await evaluate('![...document.querySelectorAll("input,textarea")].some(i=>/card|cvc|cvv|expir/i.test(i.id+i.name+i.placeholder))'), 'a card field exists');
  await noOverflow('start page at 400px');
  await screenshot('panel-start-400.png');

  // Start a sale of its own: one under way (seats gone, buyers inside) is
  // waited out, and its cooldown.
  await until('!document.getElementById("start").disabled', 15 * 60e3, 'a sale may start');
  await click('#start');
  await until(`${status}==="open"`, 20000, 'the sale is open');
  await click('#join');
  await until('document.querySelectorAll(".seat").length>0', 5000, 'the seat map');

  // Kill the leader while the buyers arrive; cut the webhooks off.
  // A kill a minute ago (an earlier run at this sale) holds the next one back.
  await until(`${text('#leader-hint')}===""`, 90000, 'the leader may be killed');
  const oldLeader = await evaluate(text('#lead'));
  await click('[data-fault="leader"]');
  await until(`${text('#fault-result')}.includes("Killed node")`, 10000, 'leader killed');
  await until('document.querySelector(\'.node[data-down="true"]\')', 5000, 'a node shown down');
  await click('[data-fault="hooks"]');
  await until(`${text('#wh-receiver')}.includes("broken")`, 10000, 'receiver broken');

  // Queue against the buyers; pick two seats; send the checkout twice.
  await until('!document.getElementById("pick").hidden', 120000, 'let in from the waiting room');
  await screenshot('panel-rush-400.png');
  await click('[data-fault="twice"]');
  let held = false;
  for (let i = 0; i < 10 && !held; i++) {
    assert(await pickFree(2) > 0, 'no free seat left to pick');
    await click('#hold');
    await until(`!document.getElementById("held").hidden || ${text('#flash')}.includes("taken")`, 20000, 'a hold or a seat taken');
    held = await evaluate('!document.getElementById("held").hidden');
  }
  assert(held, 'never held seats against the buyers');
  assert((await evaluate(text('#flash'))).includes('one order'), 'the checkout sent twice made two orders: ' + await evaluate(text('#flash')));
  await click('#pay');
  await until(`${rows}.some(r=>r.innerText.includes("confirmed"))`, 60000, 'paid and confirmed');
  await until(`${timeline}.includes("learned by asking settle")`, 10000, 'the outcome learned from settle, its webhook cut off');
  await until(`${text('#od-settle')}.includes("captured")`, 10000, 'settle\'s own timeline');

  // A ticket at the door, twice.
  await until('document.querySelector("#od-tickets button")', 10000, 'the ticket shown');
  await evaluate('[...document.querySelectorAll("#od-tickets button")][0].click()');
  await click('#admit button[type=submit]');
  await until(`${text('#door-result')}.startsWith("Welcome")`, 10000, 'let in at the door');
  await click('#admit button[type=submit]');
  await until(`${text('#door-result')}.includes("was used")`, 10000, 'the second use refused');

  // Hold one more seat and let it go, if one is left.
  if (await pickFree(1) > 0) {
    await click('#hold');
    await sleep(1500);
    if (await evaluate('!document.getElementById("held").hidden')) {
      await click('#cancel');
      await until(`${rows}.some(r=>r.innerText.includes("cancelled"))`, 10000, 'let go');
    }
  }
  await noOverflow('panel at 400px mid-sale');
  await screenshot('panel-paid-400.png');
  await until(`!${text('#lead')}.includes("electing") && ${text('#lead')}!==${JSON.stringify(oldLeader)}`, 20000, 'a new leader');

  // The sale closes (sold out, or nobody new for a while); the result holds.
  await until(`${status}==="closed"`, 6 * 60e3, 'the sale closed');
  await until(`${text('#verdict')}.includes("as the sale closed")`, 15000, 'the final reconciliation shown');
  await until('[...document.querySelectorAll("#verdict li")].every(li=>li.dataset.ok==="true")', 10000, 'verdict all good');
  assert((await evaluate(text('#c-cap'))).endsWith('✓'), 'free + held + sold is not the capacity');
  await noOverflow('panel at 400px, closed');
  await screenshot('panel-closed-400.png');

  await width(1200);
  await sleep(500);
  await noOverflow('panel at 1200px');
  await screenshot('panel-desktop.png');

  assert.deepEqual(errors, [], 'browser errors');
  console.log(`PASS: rush panel in the browser (400 px and desktop, a sale against the virtual buyers, leader killed, webhooks cut off, ` +
    `checkout sent twice, door, clean result): ${await evaluate(text('#verdict'))}`);
} finally {
  try { ws?.close(); } catch {}
  browser.kill();
}
