#!/usr/bin/env node
/**
 * wa - generic WhatsApp CLI (Baileys, unofficial protocol).
 *
 * Commands:
 *   wa login                 QR login (terminal + PNG), persists session
 *   wa status [--online]     login state / account
 *   wa send <number> <text>  enqueue a message; the running watch daemon
 *                            sends it and writes a receipt (see below)
 *   wa inbox [--limit N]     recent stored messages (all chats)
 *   wa read <number> [--limit N]
 *   wa watch                 daemon: store all, notify via local queue
 *   wa rules [list|init]     show rules / init data/rules.json from example
 *   wa dry-run               self-test (no login, no real send)
 *
 * Single-connection rule (P0): WhatsApp allows one socket per linked
 * device session. A second process connecting with the same auth state
 * kicks the first (440), can corrupt Signal keys and lose messages.
 * Therefore ONLY `wa watch` (or `wa login` when watch is stopped) opens
 * a socket. `wa send` never connects: it appends to
 * data/send-queue.jsonl and waits for the watch daemon's receipt in
 * data/send-results.jsonl. A lock file (data/watch.lock) prevents two
 * watch daemons; login/status --online refuse to run while watch is up.
 *
 * Auto-reply is OFF by default (P0): a rule only auto-replies when it
 * explicitly sets "autoReply": true AND the matched transition has a
 * non-null "reply". Otherwise the reply text is surfaced as
 * "suggestedReply" in the notification for a human/agent to send.
 *
 * Notifications are at-least-once (P0): the notification queue entry is
 * written BEFORE a message is marked seen / state is saved, rule regex
 * compile errors are reported into the notification queue instead of
 * being swallowed, and reconnect failures back off and retry inside
 * the daemon instead of exiting on an unhandled rejection.
 *
 * Data (auth session, message store, state, rules, log) lives in
 * $WA_HOME or <tool dir>/data - local only, never commit it.
 *
 * Safety: user's own account; unofficial protocol may trigger WhatsApp
 * risk controls - keep volume low. Rules must never promise bookings,
 * pay, or send personal info.
 */
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const DIR = __dirname;
const DATA = process.env.WA_HOME || path.join(DIR, 'data');
const AUTH_DIR = path.join(DATA, 'auth');
const STORE = path.join(DATA, 'messages.jsonl');
const STATE_FILE = path.join(DATA, 'state.json');
const RULES_FILE = path.join(DATA, 'rules.json');
const LOG_FILE = path.join(DATA, 'wa.log');
const QR_PNG = path.join(DATA, 'qr.png');
const NOTIFY_QUEUE = path.join(DATA, 'notifications.jsonl');
const SEND_QUEUE = path.join(DATA, 'send-queue.jsonl');
const SEND_RESULTS = path.join(DATA, 'send-results.jsonl');
const WATCH_LOCK = path.join(DATA, 'watch.lock');

function ensureData() { fs.mkdirSync(DATA, { recursive: true }); }
function ts() { return new Date().toISOString(); }
function log(msg) {
  const line = `[${ts()}] ${msg}`;
  console.log(line);
  try { ensureData(); fs.appendFileSync(LOG_FILE, line + '\n'); } catch (e) { /* ignore */ }
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

/** Normalize a phone number to digits (international, no +). */
function normalizeNumber(raw) {
  let n = String(raw || '').replace(/[^\d]/g, '');
  if (n.startsWith('00')) n = n.slice(2);
  return n;
}
function jidOf(number) { return `${normalizeNumber(number)}@s.whatsapp.net`; }
function numberOfJid(jid) { return String(jid || '').split('@')[0]; }

// ---------- JSONL helpers ----------
function appendJsonl(file, rec) {
  fs.mkdirSync(path.dirname(file), { recursive: true });
  fs.appendFileSync(file, JSON.stringify(rec) + '\n');
}
function readJsonl(file) {
  try {
    return fs.readFileSync(file, 'utf8').split('\n').filter(Boolean)
      .map((l) => { try { return JSON.parse(l); } catch (e) { return null; } })
      .filter(Boolean);
  } catch (e) { return []; }
}

/**
 * Local notification queue: append one JSON line to
 * data/notifications.jsonl; an external hook/script can poll it with a
 * watermark and wake an agent only when there are new entries.
 * Returns true iff the entry was durably appended (callers must not
 * mark a message seen when this returns false - at-least-once).
 * entry: {type, number, text, rule, stage, nextStage, note, suggestedReply}
 */
function notify(entry) {
  const rec = { at: ts(), ...entry };
  log(`NOTIFY: ${JSON.stringify(rec)}`);
  try {
    ensureData();
    fs.appendFileSync(NOTIFY_QUEUE, JSON.stringify(rec) + '\n');
    return true;
  } catch (e) {
    log(`notify queue append FAILED: ${e.message}`);
    return false;
  }
}

// ---------- watch process lock (P0-1) ----------
function pidAlive(pid) {
  if (!pid || pid === process.pid) return !!pid;
  try { process.kill(pid, 0); return true; } catch (e) { return e.code === 'EPERM'; }
}
function readLockPid(lockFile) {
  try { return parseInt(fs.readFileSync(lockFile, 'utf8').trim(), 10) || null; }
  catch (e) { return null; }
}
/** Pid of a live watch daemon, or null. Stale locks count as no watch. */
function watchPid(lockFile = WATCH_LOCK) {
  const pid = readLockPid(lockFile);
  return pid && pidAlive(pid) ? pid : null;
}
/**
 * Acquire the exclusive watch lock. Throws if another live watch holds
 * it; steals a stale lock (dead pid). Returns a release function.
 */
function acquireWatchLock(lockFile = WATCH_LOCK) {
  fs.mkdirSync(path.dirname(lockFile), { recursive: true });
  for (let attempt = 0; attempt < 3; attempt++) {
    try {
      const fd = fs.openSync(lockFile, 'wx');
      fs.writeSync(fd, String(process.pid));
      fs.closeSync(fd);
      let released = false;
      return () => {
        if (released) return; released = true;
        if (readLockPid(lockFile) === process.pid) {
          try { fs.unlinkSync(lockFile); } catch (e) { /* already gone */ }
        }
      };
    } catch (e) {
      if (e.code !== 'EEXIST') throw e;
      const pid = readLockPid(lockFile);
      if (pid && pidAlive(pid)) {
        throw new Error(`another wa watch is already running (pid ${pid}); refusing to start a second one`);
      }
      log(`removing stale watch lock (pid ${pid})`);
      try { fs.unlinkSync(lockFile); } catch (err) { /* raced; retry */ }
    }
  }
  throw new Error('could not acquire watch lock');
}
/** Refuse socket-opening commands while watch holds the session. */
function refuseIfWatchRunning(action) {
  const pid = watchPid();
  if (pid) {
    console.error(`wa watch is running (pid ${pid}) and owns the WhatsApp session.`);
    console.error(`Refusing to ${action}: a second connection would kick the daemon (440) and may lose messages.`);
    console.error('Stop it first (./run.sh stop), or use `wa send` which goes through the daemon.');
    process.exit(3);
  }
}

// ---------- store / state / rules ----------
function storeMessage(rec) { ensureData(); appendJsonl(STORE, rec); }
function readStore() { return readJsonl(STORE); }
function loadState() {
  try {
    const s = JSON.parse(fs.readFileSync(STATE_FILE, 'utf8'));
    if (s && Array.isArray(s.seenIds) && s.ruleStages) return s;
  } catch (e) { /* fresh */ }
  return { seenIds: [], ruleStages: {}, history: [] };
}
function saveState(s) {
  ensureData();
  s.seenIds = s.seenIds.slice(-2000);
  const tmp = `${STATE_FILE}.tmp-${process.pid}`;
  fs.writeFileSync(tmp, JSON.stringify(s, null, 2));
  fs.renameSync(tmp, STATE_FILE); // atomic: no half-written state
}
function loadRules() {
  try {
    const r = JSON.parse(fs.readFileSync(RULES_FILE, 'utf8'));
    return Array.isArray(r.rules) ? r.rules.filter((x) => x.enabled !== false) : [];
  } catch (e) { return []; }
}

// ---------- rule engine (pure, testable) ----------
function extractPrice(text) {
  const m = String(text).replace(/,/g, '').match(/\b(\d{3,6})\b/);
  return m ? parseInt(m[1], 10) : null;
}
/** Compile a rule regex; on error record it (never swallow silently). */
function compileRe(pattern, errors) {
  try { return new RegExp(pattern, 'i'); } catch (e) {
    if (errors) errors.push(`invalid regex ${JSON.stringify(pattern)}: ${e.message}`);
    return null;
  }
}
function matchWhen(when, text, errors) {
  if (!when) return true;
  const t = String(text || '');
  // Compile every pattern up front so a bad regex is always reported,
  // even when an earlier condition (e.g. price) already fails.
  const compiled = new Map();
  for (const key of ['any', 'all', 'none', 'signals']) {
    for (const re of when[key] || []) {
      if (!compiled.has(re)) compiled.set(re, compileRe(re, errors));
    }
  }
  if (when.priceBetween) {
    const p = extractPrice(t);
    if (p === null || p < when.priceBetween[0] || p > when.priceBetween[1]) return false;
  }
  const test = (re) => { const r = compiled.get(re); return r ? r.test(t) : false; };
  if (when.any && !when.any.some(test)) return false;
  if (when.all && !when.all.every(test)) return false;
  if (when.none && when.none.some(test)) return false;
  if (when.signals) {
    const hits = when.signals.filter(test).length;
    if (hits < (when.minSignals || 1)) return false;
  }
  return true;
}
/** Validate every regex in every rule; returns a list of error strings. */
function validateRules(rules) {
  const errors = [];
  for (const rule of rules) {
    for (const [stage, st] of Object.entries(rule.stages || {})) {
      for (const tr of st.transitions || []) {
        const errs = [];
        matchWhen(tr.when, '', errs); // compile-only pass
        for (const e of errs) errors.push(`rule ${rule.name} stage ${stage}: ${e}`);
      }
    }
  }
  return errors;
}
/**
 * Decide for one rule+stage+incoming text.
 * Auto-reply ONLY when rule.autoReply === true and the matched entry
 * has a non-null reply (P0-2). Otherwise reply text is demoted to
 * suggestedReply. Returns {reply, suggestedReply, next, note, errors}.
 */
function decide(rule, stage, text) {
  const errors = [];
  const st = (rule.stages || {})[stage];
  if (!st) return { reply: null, suggestedReply: null, next: stage, errors,
                    note: `unknown stage ${stage}, no auto-reply` };
  if (!String(text || '').trim()) {
    return { reply: null, suggestedReply: null, next: stage, errors,
             note: 'empty/non-text message, ignored' };
  }
  const shape = (entry, note) => {
    const wantsReply = entry.reply || null;
    const auto = rule.autoReply === true && !!wantsReply;
    return {
      reply: auto ? wantsReply : null,
      suggestedReply: entry.suggestedReply || (auto ? null : wantsReply),
      next: entry.next || stage,
      note: note || entry.note || 'matched',
      errors,
    };
  };
  for (const tr of st.transitions || []) {
    if (matchWhen(tr.when, text, errors)) return shape(tr);
  }
  return shape(st.default || {}, (st.default || {}).note || 'default, no auto-reply');
}
function ruleForNumber(rules, number) {
  const n = normalizeNumber(number);
  return rules.find((r) => normalizeNumber(r.number) === n) || null;
}

// ---------- incoming message handling (at-least-once, P0-3) ----------
/**
 * Process one incoming message with injected deps (testable).
 * Order matters: store -> decide -> NOTIFY -> only then mark seen and
 * save state. If notify fails the message stays unseen so a redelivery
 * reprocesses it (at-least-once; a duplicate notification is possible,
 * a silently lost one is not). Auto-reply send happens after the
 * incoming notification, and its outcome is notified separately.
 * deps: {rules, state, store(rec), notify(entry)->bool, saveState(),
 *        send(jid,text)->Promise<messageId>, log(msg)}
 * Returns 'duplicate' | 'from-me' | 'notified' | 'notify-failed'.
 */
async function handleIncoming(msg, deps) {
  const jid = msg.key.remoteJid || '';
  const id = msg.key.id;
  const number = numberOfJid(jid);
  const text = textOf(msg);
  if (deps.state.seenIds.includes(id)) return 'duplicate';
  if (!deps.storedIds || !deps.storedIds.has(id)) {
    deps.store({ id, jid, number, fromMe: !!msg.key.fromMe, at: ts(), text });
    if (deps.storedIds) deps.storedIds.add(id);
  }
  const markSeen = () => { deps.state.seenIds.push(id); deps.saveState(); };
  if (msg.key.fromMe) { markSeen(); return 'from-me'; }
  deps.log(`incoming from ${number}: ${JSON.stringify(text || '(non-text)')}`);

  const rule = ruleForNumber(deps.rules, number);
  if (!rule) {
    const ok = deps.notify({ type: 'message', number, text: text || '(non-text)',
                             rule: null, note: '无规则匹配，仅落盘，转告用户' });
    if (!ok) return 'notify-failed'; // stay unseen -> redelivery retries
    markSeen();
    return 'notified';
  }
  const stage = deps.state.ruleStages[rule.name] || rule.initialStage || 'confirm';
  const d = decide(rule, stage, text);
  const entry = { type: 'rule_message', number, text: text || '(非文本)',
                  rule: rule.name, stage, nextStage: d.next, note: d.note,
                  suggestedReply: d.suggestedReply };
  if (d.errors && d.errors.length) entry.ruleErrors = d.errors;
  if (d.reply) entry.autoReplyPending = d.reply;
  if (!deps.notify(entry)) return 'notify-failed';
  // Notification is durable; now it is safe to advance state.
  deps.state.ruleStages[rule.name] = d.next;
  deps.state.history.push({ at: ts(), rule: rule.name, id, incoming: text,
                            note: d.note, reply: d.reply, stageBefore: stage,
                            errors: d.errors && d.errors.length ? d.errors : undefined });
  markSeen();
  deps.log(`rule ${rule.name} stage ${stage}->${d.next}: ${d.note}` +
           (d.errors && d.errors.length ? ` ERRORS: ${d.errors.join('; ')}` : ''));
  if (d.reply) {
    try {
      const sentId = await deps.send(jid, d.reply);
      deps.store({ id: sentId, jid, number, fromMe: true, at: ts(), text: d.reply });
      deps.log(`auto-replied to ${number}: ${JSON.stringify(d.reply)}`);
      deps.notify({ type: 'rule_reply_sent', number, text, rule: rule.name,
                    stage, nextStage: d.next, note: d.note, sentReply: d.reply });
    } catch (e) {
      deps.log(`auto-reply FAILED to ${number}: ${e.message}`);
      deps.notify({ type: 'rule_reply_failed', number, text, rule: rule.name,
                    stage, nextStage: d.next, note: d.note,
                    suggestedReply: d.reply, error: e.message });
    }
  }
  return 'notified';
}

// ---------- send queue (P0-1) ----------
function enqueueSend(number, text, queueFile = SEND_QUEUE) {
  const rec = { id: crypto.randomUUID(), at: ts(),
                number: normalizeNumber(number), text };
  appendJsonl(queueFile, rec);
  return rec;
}
/** Wait for the daemon's receipt for one queued send. */
async function waitSendResult(id, { resultsFile = SEND_RESULTS, timeoutMs = 60000, pollMs = 250 } = {}) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const hit = readJsonl(resultsFile).find((r) => r.id === id);
    if (hit) return hit;
    if (Date.now() >= deadline) return null;
    await sleep(pollMs);
  }
}
/**
 * Drain the send queue once (daemon side). Entries already in the
 * results file are skipped, so a daemon restart never re-sends.
 * `send(jid, text)` must resolve to the sent message id.
 * Returns {sent, failed, skipped, pending} - pending entries are left
 * for the next drain (e.g. socket not connected yet).
 */
async function drainSendQueue({ queueFile = SEND_QUEUE, resultsFile = SEND_RESULTS,
                                send, store, isConnected = () => true, logFn = log } = {}) {
  const done = new Set(readJsonl(resultsFile).map((r) => r.id));
  let sent = 0, failed = 0, skipped = 0, pending = 0;
  for (const rec of readJsonl(queueFile)) {
    if (done.has(rec.id)) { skipped++; continue; }
    if (!isConnected()) { pending++; continue; }
    const jid = jidOf(rec.number);
    try {
      const messageId = await send(jid, rec.text);
      if (store) store({ id: messageId, jid, number: rec.number,
                         fromMe: true, at: ts(), text: rec.text });
      appendJsonl(resultsFile, { id: rec.id, at: ts(), ok: true,
                                 number: rec.number, messageId });
      logFn(`queued send delivered to ${rec.number}: ${JSON.stringify(rec.text)}`);
      sent++;
    } catch (e) {
      appendJsonl(resultsFile, { id: rec.id, at: ts(), ok: false,
                                 number: rec.number, error: e.message });
      logFn(`queued send FAILED to ${rec.number}: ${e.message}`);
      failed++;
    }
  }
  return { sent, failed, skipped, pending };
}

// ---------- Baileys connection ----------
/**
 * Connect with in-daemon reconnect: failures back off (2s..60s) and
 * retry forever instead of rejecting/exiting (P0-3); a throttled
 * notification is queued so a stuck connection is visible.
 * onSock(sock|null, connected) tracks the current socket.
 * Resolves with the first connected socket; rejects only on loggedOut
 * before first connect.
 */
async function connect({ onMessage, onSock } = {}) {
  ensureData();
  const {
    default: makeWASocket, useMultiFileAuthState, DisconnectReason, fetchLatestBaileysVersion,
  } = require('@whiskeysockets/baileys');
  const qrcodeTerminal = require('qrcode-terminal');
  const QRCode = require('qrcode');
  let backoffMs = 2000;
  let lastErrorNotifyAt = 0;

  return new Promise((resolve, reject) => {
    let settled = false;
    const scheduleRetry = (why) => {
      const wait = backoffMs;
      backoffMs = Math.min(backoffMs * 2, 60000);
      log(`reconnecting in ${wait}ms (${why})`);
      if (Date.now() - lastErrorNotifyAt > 5 * 60 * 1000) {
        lastErrorNotifyAt = Date.now();
        notify({ type: 'connection_error',
                 text: `WhatsApp 连接异常，守护进程退避重试中：${why}` });
      }
      setTimeout(() => { attempt().catch((e) => scheduleRetry(`attempt failed: ${e.message}`)); }, wait);
    };
    async function attempt() {
      const { state: authState, saveCreds } = await useMultiFileAuthState(AUTH_DIR);
      let version;
      try { ({ version } = await fetchLatestBaileysVersion()); } catch (e) { /* default */ }
      const sock = makeWASocket({ auth: authState, version, printQRInTerminal: false });
      sock.ev.on('creds.update', saveCreds);
      sock.ev.on('connection.update', async (u) => {
        try {
          const { connection, lastDisconnect, qr } = u;
          if (qr) {
            log('QR ready: WhatsApp > Settings > Linked devices > Link a device, scan:');
            qrcodeTerminal.generate(qr, { small: true });
            try {
              await QRCode.toFile(QR_PNG, qr, { width: 512 });
              log(`QR PNG saved: ${QR_PNG}`);
            } catch (e) { log(`QR PNG save failed: ${e.message}`); }
          }
          if (connection === 'open') {
            backoffMs = 2000;
            log(`WhatsApp connected as ${sock.user ? sock.user.id : 'unknown'}`);
            if (onSock) onSock(sock, true);
            if (!settled) { settled = true; resolve(sock); }
          }
          if (connection === 'close') {
            if (onSock) onSock(null, false);
            const code = lastDisconnect && lastDisconnect.error &&
              lastDisconnect.error.output && lastDisconnect.error.output.statusCode;
            if (code === DisconnectReason.loggedOut) {
              log('Logged out. Delete data/auth and run `wa login` to scan again.');
              notify({ type: 'logged_out', text: 'WhatsApp 登录态失效（logged out），需删 data/auth 后重新 wa login 扫码。' });
              if (!settled) { settled = true; reject(new Error('logged out')); }
              else process.exit(1);
              return;
            }
            scheduleRetry(`connection closed, code=${code}`);
          }
        } catch (e) {
          log(`connection.update handler error: ${e.message}`);
        }
      });
      if (onMessage) {
        sock.ev.on('messages.upsert', ({ messages, type }) => {
          if (type !== 'notify') return;
          Promise.resolve(onMessage(sock, messages))
            .catch((e) => log(`message handling error: ${e.stack || e.message}`));
        });
      }
    }
    attempt().catch((e) => {
      if (!settled && /logged out/i.test(e.message)) { settled = true; reject(e); return; }
      scheduleRetry(`initial attempt failed: ${e.message}`);
    });
  });
}

function textOf(msg) {
  const m = msg.message || {};
  return m.conversation ||
    (m.extendedTextMessage && m.extendedTextMessage.text) ||
    (m.imageMessage && m.imageMessage.caption) || '';
}

// ---------- commands ----------
async function cmdLogin() {
  refuseIfWatchRunning('log in');
  log('login: waiting for QR scan / existing session...');
  const sock = await connect({});
  log(`logged in as ${sock.user && sock.user.id}; session persisted in ${AUTH_DIR}`);
  notify({ type: 'logged_in', text: 'WhatsApp 已登录，wa 工具可用（send/read/watch）。' });
  await sock.end(undefined);
  process.exit(0);
}

async function cmdStatus(online) {
  const creds = path.join(AUTH_DIR, 'creds.json');
  if (!fs.existsSync(creds)) {
    console.log('not logged in (no session). Run: wa login');
    return;
  }
  let me = 'unknown';
  try {
    const c = JSON.parse(fs.readFileSync(creds, 'utf8'));
    if (c.me && c.me.id) me = c.me.id;
  } catch (e) { /* ignore */ }
  console.log(`session present, account: ${me}, auth dir: ${AUTH_DIR}`);
  console.log(`stored messages: ${readStore().length}, rules: ${loadRules().length}`);
  const pid = watchPid();
  console.log(pid ? `watch daemon running (pid ${pid})` : 'watch daemon not running');
  if (online) {
    refuseIfWatchRunning('run an online status check');
    const sock = await connect({});
    console.log(`online check ok: ${sock.user && sock.user.id}`);
    await sock.end(undefined);
    process.exit(0);
  }
}

/**
 * Send via the watch daemon's queue (P0-1): never open a second
 * socket. Without a running daemon, fail loudly instead of kicking it.
 */
async function cmdSend(number, text) {
  if (!number || !text) { console.error('usage: wa send <number> <text>'); process.exit(2); }
  const pid = watchPid();
  if (!pid) {
    console.error('wa watch is not running, so there is no daemon to send through.');
    console.error('Start it first: ./run.sh start   (wa send never opens its own connection -');
    console.error('a second socket on the same session would kick the daemon and may lose messages.)');
    process.exit(3);
  }
  const rec = enqueueSend(number, text);
  console.log(`queued send ${rec.id} to ${rec.number} via watch daemon (pid ${pid}), waiting for receipt...`);
  const timeoutMs = parseInt(process.env.WA_SEND_TIMEOUT_MS, 10) || 60000;
  const result = await waitSendResult(rec.id, { timeoutMs });
  if (!result) {
    console.error(`no receipt within ${timeoutMs}ms; the message stays queued (${rec.id}) ` +
                  'and the daemon will send it when connected. Check data/wa.log.');
    process.exit(4);
  }
  if (!result.ok) {
    console.error(`send failed: ${result.error}`);
    process.exit(1);
  }
  log(`sent to ${rec.number} (message ${result.messageId}): ${JSON.stringify(text)}`);
  process.exit(0);
}

function printMessages(list) {
  if (!list.length) { console.log('(no stored messages)'); return; }
  for (const m of list) {
    console.log(`${m.at} ${m.fromMe ? '->' : '<-'} ${m.number} ${JSON.stringify(m.text || '(non-text)')}`);
  }
}
function cmdInbox(limit) { printMessages(readStore().slice(-limit)); }
function cmdRead(number, limit) {
  const n = normalizeNumber(number);
  printMessages(readStore().filter((m) => m.number === n).slice(-limit));
}

function cmdRules(sub) {
  if (sub === 'init') {
    ensureData();
    if (fs.existsSync(RULES_FILE)) { console.log(`already exists: ${RULES_FILE}`); return; }
    fs.copyFileSync(path.join(DIR, 'rules.example.json'), RULES_FILE);
    console.log(`created ${RULES_FILE} from rules.example.json (example rule, auto-reply OFF)`);
    return;
  }
  const rules = loadRules();
  if (!rules.length) { console.log(`no rules in ${RULES_FILE} (run: wa rules init)`); return; }
  for (const r of rules) {
    console.log(`${r.name} number=${normalizeNumber(r.number)} ` +
                `autoReply=${r.autoReply === true ? 'ON' : 'off'} ` +
                `stages=${Object.keys(r.stages || {}).join(',')}`);
  }
  const errors = validateRules(rules);
  for (const e of errors) console.log(`RULE ERROR: ${e}`);
}

async function cmdWatch() {
  let releaseLock;
  try {
    releaseLock = acquireWatchLock();
  } catch (e) {
    console.error(e.message);
    process.exit(3);
  }
  const cleanup = () => { try { releaseLock(); } catch (e) { /* ignore */ } };
  process.on('exit', cleanup);
  process.on('SIGINT', () => { cleanup(); process.exit(0); });
  process.on('SIGTERM', () => { cleanup(); process.exit(0); });
  // A stray rejection must not kill the daemon (P0-3): log + notify.
  process.on('unhandledRejection', (e) => {
    log(`unhandledRejection (daemon stays up): ${(e && e.stack) || e}`);
    notify({ type: 'daemon_error', text: `wa watch 内部异常（守护进程继续运行）：${(e && e.message) || e}` });
  });

  const rules = loadRules();
  const state = loadState();
  const storedIds = new Set(readStore().map((m) => m.id));
  log(`watch starting (pid ${process.pid}); ${rules.length} rule(s): ` +
      (rules.map((r) => `${r.name}(${normalizeNumber(r.number)}, autoReply=${r.autoReply === true ? 'ON' : 'off'})`).join(', ') || '(none)'));
  log('all new messages stored + notified; auto-reply only for rules with autoReply:true');
  const ruleErrors = validateRules(rules);
  for (const e of ruleErrors) {
    log(`RULE ERROR: ${e}`);
    notify({ type: 'rule_error', text: `规则配置错误：${e}` });
  }

  let currentSock = null;
  let connected = false;
  const sendViaSock = async (jid, text) => {
    if (!currentSock || !connected) throw new Error('WhatsApp not connected');
    const sent = await currentSock.sendMessage(jid, { text });
    return sent.key.id;
  };

  // Send-queue drain loop: the daemon is the only sender (P0-1).
  let draining = false;
  const drain = async () => {
    if (draining) return;
    draining = true;
    try {
      await drainSendQueue({ send: sendViaSock, store: storeMessage,
                             isConnected: () => connected && !!currentSock });
    } catch (e) {
      log(`send queue drain error: ${e.message}`);
    } finally { draining = false; }
  };
  setInterval(drain, 1000);

  await connect({
    onSock: (sock, isConnected) => {
      currentSock = sock;
      connected = isConnected;
      if (isConnected) drain(); // flush anything queued while offline
    },
    onMessage: async (sock, messages) => {
      for (const msg of messages) {
        if (!msg.message) continue;
        const jid = msg.key.remoteJid || '';
        if (jid.endsWith('@g.us') || jid === 'status@broadcast') continue;
        try {
          await handleIncoming(msg, {
            rules, state, storedIds,
            store: storeMessage, notify, log,
            saveState: () => saveState(state),
            send: sendViaSock,
          });
        } catch (e) {
          log(`message handling error: ${e.stack || e.message}`);
          notify({ type: 'daemon_error',
                   text: `消息处理异常（未标 seen，等待重投）：${e.message}` });
        }
      }
    },
  });
  log('watch running (Ctrl+C to stop)');
}

// ---------- dry-run self-test (no login, no real send) ----------
async function cmdDryRun() {
  const example = JSON.parse(fs.readFileSync(path.join(DIR, 'rules.example.json'), 'utf8'));
  const rule = example.rules[0];
  let failures = 0;
  const check = (name, cond, detail = '') => {
    console.log(`  ${cond ? 'PASS' : 'FAIL'} ${name}${detail ? ` - ${detail}` : ''}`);
    if (!cond) failures++;
  };
  console.log('=== wa dry-run: self test (no login, no real send) ===');
  console.log(`example rule: ${rule.name} number=${rule.number} autoReply=${rule.autoReply === true ? 'ON' : 'off'}`);
  check('number normalize', normalizeNumber('+20 123 456 7890') === '201234567890');
  check('rule matches its number', !!ruleForNumber(example.rules, '+20 123 456 7890'));
  check('rule does not match other numbers', !ruleForNumber(example.rules, '+1 234 567 890'));
  check('example rules have no regex errors', validateRules(example.rules).length === 0);

  console.log('\n-- P0-2: auto-reply off by default --');
  const cases = [
    ['confirm', 'Yes, 3300 EGP total, including tolls and parking. Cash after arrival. About 4 hours.'],
    ['confirm', '3300 dollars, pay deposit first'],
    ['confirm', 'Hello my friend'],
    ['bargain', 'Ok 3000, deal'],
    ['bargain', '3200 last price'],
    ['bargain', 'No, 3300 final'],
    ['bargain', '👍'],
    ['done', 'Hello?'],
  ];
  for (const [stage, text] of cases) {
    const d = decide(rule, stage, text);
    console.log(`[${stage}] ${JSON.stringify(text)} -> reply=${d.reply ? JSON.stringify(d.reply) : '(none)'} ` +
                `suggested=${d.suggestedReply ? JSON.stringify(d.suggestedReply) : '(none)'} next=${d.next} (${d.note})`);
    check(`no auto-reply without autoReply:true [${stage}]`, d.reply === null);
  }
  const confirmD = decide(rule, 'confirm', cases[0][1]);
  check('suggested reply surfaced instead', !!confirmD.suggestedReply);
  check('suggested reply contains no booking promise',
        !/we book|book with you now/i.test(confirmD.suggestedReply || ''));
  const autoRule = JSON.parse(JSON.stringify(rule));
  autoRule.autoReply = true;
  for (const st of Object.values(autoRule.stages)) {
    for (const tr of st.transitions || []) {
      if (tr.suggestedReply && !tr.reply) tr.reply = tr.suggestedReply;
    }
  }
  check('autoReply:true + reply text does auto-reply',
        decide(autoRule, 'confirm', cases[0][1]).reply !== null);
  const legacyRule = JSON.parse(JSON.stringify(autoRule));
  delete legacyRule.autoReply; // legacy reply-only rule, no switch
  const legacyD = decide(legacyRule, 'confirm', cases[0][1]);
  check('legacy reply without autoReply switch is demoted to suggestion',
        legacyD.reply === null && !!legacyD.suggestedReply);

  console.log('\n-- P0-3: regex errors surfaced, notify before seen --');
  const badRule = { name: 'bad', number: '201234567890', initialStage: 'confirm',
    stages: { confirm: { transitions: [
      { when: { any: ['[unclosed'] }, reply: null, next: 'confirm', note: 'bad regex' },
    ], default: { reply: null, next: 'confirm', note: 'default' } } } };
  check('validateRules reports bad regex', validateRules([badRule]).length === 1,
        validateRules([badRule])[0]);
  const badD = decide(badRule, 'confirm', 'hello');
  check('decide carries regex error instead of swallowing',
        badD.errors.length === 1 && badD.reply === null);

  const mkMsg = (id, text) => ({ key: { id, remoteJid: '201234567890@s.whatsapp.net',
                                        fromMe: false }, message: { conversation: text } });
  const order = [];
  const state1 = { seenIds: [], ruleStages: {}, history: [] };
  const deps1 = { rules: example.rules, state: state1, storedIds: new Set(),
    store: () => order.push('store'),
    notify: () => { order.push('notify'); return true; },
    saveState: () => order.push('saveState'),
    send: async () => { throw new Error('must not send in notify-only'); },
    log: () => {} };
  const r1 = await handleIncoming(mkMsg('m1', cases[0][1]), deps1);
  check('handleIncoming notified', r1 === 'notified');
  check('notify happens before seen/state save',
        order.indexOf('notify') >= 0 && order.indexOf('notify') < order.indexOf('saveState'),
        order.join(' -> '));
  check('message marked seen after notify', state1.seenIds.includes('m1'));
  const rDup = await handleIncoming(mkMsg('m1', cases[0][1]), deps1);
  check('duplicate delivery deduped', rDup === 'duplicate');

  const state2 = { seenIds: [], ruleStages: {}, history: [] };
  const deps2 = { ...deps1, state: state2, storedIds: new Set(),
                  notify: () => false }; // notification queue write fails
  const r2 = await handleIncoming(mkMsg('m2', cases[0][1]), deps2);
  check('notify failure leaves message unseen (at-least-once)',
        r2 === 'notify-failed' && !state2.seenIds.includes('m2'));

  let captured = null;
  const state3 = { seenIds: [], ruleStages: {}, history: [] };
  await handleIncoming(mkMsg('m3', 'hello'), { ...deps1, state: state3,
    storedIds: new Set(), rules: [badRule],
    notify: (e) => { captured = e; return true; } });
  check('rule regex error lands in notification entry',
        !!captured && Array.isArray(captured.ruleErrors) && captured.ruleErrors.length === 1);

  console.log('\n-- P0-1: send queue + watch lock (simulated, temp dir) --');
  const tmp = fs.mkdtempSync(path.join(require('os').tmpdir(), 'wa-dryrun-'));
  try {
    const queueFile = path.join(tmp, 'send-queue.jsonl');
    const resultsFile = path.join(tmp, 'send-results.jsonl');
    const rec = enqueueSend('+20 123 456 7890', 'dry-run hello', queueFile);
    check('enqueue writes queue entry', readJsonl(queueFile).length === 1);
    const fakeSent = [];
    const drain1 = await drainSendQueue({ queueFile, resultsFile,
      send: async (jid, text) => { fakeSent.push({ jid, text }); return 'fake-msg-1'; },
      store: () => {}, logFn: () => {} });
    check('daemon drain sends queued message once',
          drain1.sent === 1 && fakeSent.length === 1 && fakeSent[0].jid === '201234567890@s.whatsapp.net');
    const receipt = await waitSendResult(rec.id, { resultsFile, timeoutMs: 1000 });
    check('receipt written for sender to read', !!receipt && receipt.ok && receipt.messageId === 'fake-msg-1');
    const drain2 = await drainSendQueue({ queueFile, resultsFile,
      send: async () => { throw new Error('must not re-send'); },
      store: () => {}, logFn: () => {} });
    check('restart drain does not re-send (receipt dedup)',
          drain2.sent === 0 && drain2.skipped === 1);
    const rec2 = enqueueSend('+20 123 456 7890', 'offline hello', queueFile);
    const drain3 = await drainSendQueue({ queueFile, resultsFile,
      send: async () => 'x', store: () => {}, isConnected: () => false, logFn: () => {} });
    check('offline daemon leaves entry pending, no receipt yet',
          drain3.pending === 1 && !(await waitSendResult(rec2.id, { resultsFile, timeoutMs: 10 })));
    const drain4 = await drainSendQueue({ queueFile, resultsFile,
      send: async () => { throw new Error('boom'); }, store: () => {}, logFn: () => {} });
    const failReceipt = await waitSendResult(rec2.id, { resultsFile, timeoutMs: 1000 });
    check('send failure writes error receipt',
          drain4.failed === 1 && !!failReceipt && !failReceipt.ok && /boom/.test(failReceipt.error));

    const lockFile = path.join(tmp, 'watch.lock');
    const release = acquireWatchLock(lockFile);
    check('watch lock acquired', watchPid(lockFile) === process.pid);
    let secondThrew = false;
    try { acquireWatchLock(lockFile); } catch (e) { secondThrew = /already running/.test(e.message); }
    check('second watch refused by lock', secondThrew);
    release();
    check('lock released', watchPid(lockFile) === null && !fs.existsSync(lockFile));
    fs.writeFileSync(lockFile, '999999'); // stale lock, dead pid
    const release2 = acquireWatchLock(lockFile);
    check('stale lock stolen', watchPid(lockFile) === process.pid);
    release2();
  } finally {
    fs.rmSync(tmp, { recursive: true, force: true });
  }

  console.log(failures ? `\nDry-run FAILED: ${failures} check(s)` : '\nDry-run OK: all checks passed. No login, no real message sent.');
  if (failures) process.exit(1);
}

function usage() {
  console.log(`wa - generic WhatsApp CLI

Usage:
  wa login                     QR login (terminal + data/qr.png), persists session
                               (refused while watch is running)
  wa status [--online]         login state / account / store+rules count / watch pid
  wa send <number> <text>      queue a message for the watch daemon to send
                               (watch must be running; waits for its receipt)
  wa inbox [--limit N]         recent stored messages (default 20)
  wa read <number> [--limit N] stored messages with one number
  wa watch                     daemon: store + notify all, send queued messages,
                               auto-reply only for rules with autoReply:true
  wa rules [list|init]         list rules / init rules.json from example
  wa dry-run                   self-test (no login, no real send)
  wa --help                    this help

Data dir: $WA_HOME or ${DATA} (auth/, messages.jsonl, state.json, rules.json,
  notifications.jsonl, send-queue.jsonl, send-results.jsonl, watch.lock, wa.log)
Daemon wrapper: ./run.sh {start|stop|status}  (runs wa watch in background)`);
}

async function main() {
  const args = process.argv.slice(2);
  const cmd = args[0];
  if (args.includes('--help') || args.includes('-h')) return usage();
  const limitIdx = args.indexOf('--limit');
  const limit = limitIdx >= 0 ? parseInt(args[limitIdx + 1], 10) || 20 : 20;
  switch (cmd) {
    case 'login': return cmdLogin();
    case 'status': return cmdStatus(args.includes('--online'));
    case 'send': return cmdSend(args[1], args.slice(2).join(' '));
    case 'inbox': return cmdInbox(limit);
    case 'read': return cmdRead(args[1], limit);
    case 'watch': return cmdWatch();
    case 'rules': return cmdRules(args[1]);
    case 'dry-run': case '--dry-run': return cmdDryRun();
    case '--help': case '-h': case 'help': case undefined: return usage();
    default: console.error(`unknown command: ${cmd}`); usage(); process.exit(2);
  }
}

if (require.main === module) {
  main().catch((e) => { log(`fatal: ${e.stack || e.message}`); process.exit(1); });
}
module.exports = { decide, normalizeNumber, jidOf, ruleForNumber, extractPrice,
                   validateRules, handleIncoming, enqueueSend, waitSendResult,
                   drainSendQueue, acquireWatchLock, watchPid };
