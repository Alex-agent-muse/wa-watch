#!/usr/bin/env node
/**
 * wa - generic WhatsApp CLI (Baileys, unofficial protocol).
 *
 * Commands:
 *   wa login                 QR login (terminal + PNG), persists session
 *   wa status [--online]     login state / account
 *   wa send [--advance <msgId>] [--force] <number> <text>   (-- = literal text)
 *   wa check <number>        onWhatsApp lookup via daemon (no message sent)
 *                            enqueue a message; the running watch daemon
 *                            sends it and writes a receipt (see below).
 *                            --advance: on success, advance the rule's
 *                            pending stage (R5: advancement is explicit;
 *                            sending the exact suggestedReply also counts)
 *   wa inbox [--limit N]     recent stored messages (all chats)
 *   wa read <number> [--limit N]  (media rows show the downloaded file path)
 *   wa watch                 daemon: store all, notify via local queue
 *   wa rules [list|init]     show rules / init data/rules.json from example
 *   wa rules confirm|reset   advance pending stage / reset a rule's stage
 *   wa send --cancel <id>    cancel a queued send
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
 * Review round 2 (N1-N12): a sent queue id is remembered in memory
 * before any disk write, so a receipt-write failure can never cause a
 * resend (drain halts + alerts instead); queued sends expire after a
 * 2-minute TTL, can be cancelled, and identical number+text sends are
 * deduped; failed notifications persist to a retry file and are
 * reconciled on startup (every entry carries msgId + monotonic seq);
 * the daemon writes a heartbeat file an external hook can check;
 * notify-only rules never advance their stage until a send receipt
 * succeeds or `wa rules confirm` is run (`wa rules reset` resets);
 * a transition with any bad regex never matches and errors block
 * auto-reply; an unparseable rules.json refuses startup; disconnect
 * codes are classified (440/403 stop, no reconnect fight)
 * and connection alerts fire only after repeated failures.
 * Receipt ok:true means handed to the WhatsApp socket, not delivered.
 *
 * Review round 3 (R1-R8): disconnect code 500 is NOT proof of a bad
 * session (Baileys also uses it as the generic WebSocket/stream-error
 * code), so it is retryable; only 5 consecutive 500s stop the daemon
 * for a human check, and only 401 (loggedOut) ever advises deleting
 * data/auth and re-scanning. A rule's pending stage proposal is
 * overwritten/cleared by every newer message and advances only
 * explicitly (`wa send --advance`, sending the exact suggestedReply,
 * or `wa rules confirm`). Receipt-write failure halts draining as
 * process state: one alert per episode, backoff retry of the owed
 * receipt. Notifications that fail both disk writes are kept in an
 * in-memory retry list (periodic flush + periodic reconciliation,
 * 24h window, reconciled entries carry the original time and go
 * through the rules). Queue entries from before this daemon started
 * get expired receipts instead of being sent. Heartbeat carries
 * connected/lastConnectedAt; the hook keys off watch.lock. 515
 * immediate reconnects are capped, the failure counter clears only
 * after 60s stable, notify seq persists in its own file, rule field
 * types are validated, and terminal disconnects use distinct exit
 * codes (10 replaced/forbidden, 11 logged out, 12 repeated 500).
 *
 * Inbound media (image/video/document/audio) is stored+notified
 * first (media:pending), then streamed by the daemon to
 * data/media/<msgId>.<ext> (0600, 20MB/file cap WA_MEDIA_MAX_BYTES,
 * 500MB total stranger quota WA_MEDIA_TOTAL_MAX_BYTES, 30d retention
 * WA_MEDIA_RETENTION_DAYS; viewOnce not downloaded unless
 * WA_MEDIA_VIEWONCE=1) and a media_ready/media_failed notification
 * follows with the path. Downloads run in the background (never block
 * later messages in the batch) under a hard timeout that also covers
 * a stalled stream / hung downloader; media_update rows are skipped
 * by reconciliation; orphaned pending media (daemon died mid-download)
 * is recovered as media_failed on startup/periodically.
 * / WA_MEDIA_DIR to override; WA_MEDIA_DOWNLOAD=0 disables). Store and
 * notification records carry media:{type,path,mimetype,size} or
 * mediaError; a failed download never blocks the message. Only the
 * downloaded file persists - the raw media key is NOT stored, so media
 * received before this feature cannot be backfilled.
 *
 * Data (auth session, message store, state, rules, log) lives in
 * $WA_DATA (legacy: $WA_HOME) or <tool dir>/data - local only,
 * never commit it. WA_DATA wins: watchdog/hook define WA_HOME as
 * the install dir, so honouring WA_HOME over WA_DATA pointed a
 * watchdog-restarted daemon at the install root as its data dir
 * (empty auth, no rules; 2026-12-30 incident).
 *
 * Safety: user's own account; unofficial protocol may trigger WhatsApp
 * risk controls - keep volume low. Rules must never promise bookings,
 * pay, or send personal info.
 */
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const DIR = __dirname;
const DATA = process.env.WA_DATA || process.env.WA_HOME || path.join(DIR, 'data');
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
const SEND_CANCELS = path.join(DATA, 'send-cancels.jsonl');
const CHECK_QUEUE = path.join(DATA, 'check-queue.jsonl');
const CHECK_RESULTS = path.join(DATA, 'check-results.jsonl');
const NOTIFY_RETRY = path.join(DATA, 'notify-retry.jsonl');
const HEARTBEAT_FILE = path.join(DATA, 'heartbeat');
const TERMINAL_FILE = path.join(DATA, 'terminal-stop.json');
const NOTIFY_SEQ_FILE = path.join(DATA, 'notify-seq');
const LID_MAP_FILE = path.join(DATA, 'lid-map.json');
const MEDIA_DIR = process.env.WA_MEDIA_DIR || path.join(DATA, 'media');
const MEDIA_MAX_BYTES = parseInt(process.env.WA_MEDIA_MAX_BYTES,10) || 20*1024*1024;
const MEDIA_DOWNLOAD_TIMEOUT_MS = parseInt(process.env.WA_MEDIA_TIMEOUT_MS,10) || 60000;
const MEDIA_DOWNLOAD_ENABLED = process.env.WA_MEDIA_DOWNLOAD !== '0';
const MEDIA_TOTAL_MAX_BYTES = parseInt(process.env.WA_MEDIA_TOTAL_MAX_BYTES,10) || 500*1024*1024;
const MEDIA_RETENTION_MS = (parseInt(process.env.WA_MEDIA_RETENTION_DAYS,10) || 30) * 24*60*60*1000;
const MEDIA_VIEWONCE_DOWNLOAD = process.env.WA_MEDIA_VIEWONCE === '1';
const MEDIA_CONCURRENCY = Math.max(1,
  parseInt(process.env.WA_MEDIA_CONCURRENCY,10) || 3); // X2
// T3/T4/T6: lookup timeout + rate caps (env-tunable, 0 disables a cap)
const LOOKUP_TIMEOUT_MS = parseInt(process.env.WA_LOOKUP_TIMEOUT_MS,10) || 10000;
const CHECK_TTL_MS = parseInt(process.env.WA_CHECK_TTL_MS,10) || 2*60*1000;
const CHECK_PER_HOUR = parseInt(process.env.WA_CHECK_PER_HOUR,10) || 60;
const FIRST_CONTACT_PER_DAY = parseInt(process.env.WA_FIRST_CONTACT_PER_DAY,10) || 20;
const SEND_TTL_MS = parseInt(process.env.WA_SEND_TTL_MS, 10) || 2 * 60 * 1000;
const SEND_DEDUP_MS = parseInt(process.env.WA_SEND_DEDUP_MS, 10) || 2 * 60 * 1000;
const RECEIPT_RETRY_MS = parseInt(process.env.WA_RECEIPT_RETRY_MS, 10) || 5000;
const SEND_SOCKET_TIMEOUT_MS =
  parseInt(process.env.WA_SEND_SOCKET_TIMEOUT_MS, 10) || 30000;
const RECONCILE_WINDOW_MS = 24 * 60 * 60 * 1000;
// Distinct exit codes for terminal disconnects (R8) so a process
// supervisor can tell "do not restart" (10/11/12) from a crash (1).
const EXIT_TERMINAL = 10;       // 440 replaced / 403 forbidden
const EXIT_LOGGED_OUT = 11;     // 401: re-scan needed
const EXIT_REPEATED_500 = 12;   // 5 consecutive 500s: human check

function ensureData() {
  fs.mkdirSync(DATA, { recursive: true, mode: 0o700 });
  try { fs.chmodSync(DATA, 0o700); } catch (e) { /* best effort (N12) */ }
}
function ts() { return new Date().toISOString(); }
function log(msg) {
  const line = `[${ts()}] ${msg}`;
  console.log(line);
  try {
    ensureData();
    fs.appendFileSync(LOG_FILE, line + '\n', { mode: 0o600 }); // R8
    try { fs.chmodSync(LOG_FILE, 0o600); } catch (e) { /* best effort */ }
  } catch (e) { /* ignore */ }
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

/** Normalize a phone number to digits (international, no +). */
function normalizeNumber(raw) {
  let n = String(raw || '').replace(/[^\d]/g, '');
  if (n.startsWith('00')) n = n.slice(2);
  return n;
}
function jidOf(number) { const m=/^lid:(\d+)$/.exec(String(number||'')); return m ? m[1]+'@lid' : `${normalizeNumber(number)}@s.whatsapp.net`; }
function numberOfJid(jid) { return String(jid || '').split('@')[0]; }
const isLidJid = (jid) => String(jid||'').endsWith('@lid');
// T1/T4: persistent number<->LID mapping cache. Shape:
// { byNumber: {<phone>: <lidJid>}, byLid: {<lidDigits>: <phone>},
//   checkedAt: {<phone>: iso} }  (checkedAt = last onWhatsApp query)
function loadLidMap(file = LID_MAP_FILE) {
  try { const m = JSON.parse(fs.readFileSync(file,'utf8'));
    return { byNumber:m.byNumber||{}, byLid:m.byLid||{}, checkedAt:m.checkedAt||{}, firstContacts:m.firstContacts||[] };
  } catch(e){ return { byNumber:{}, byLid:{}, checkedAt:{}, firstContacts:[] }; }
}
function saveLidMap(map, file = LID_MAP_FILE) {
  ensureData();
  const tmp = file + '.tmp';
  fs.writeFileSync(tmp, JSON.stringify(map), { mode:0o600 });
  fs.renameSync(tmp, file);
}
function rememberMapping(map, number, lidJid) {
  const n = normalizeNumber(number);
  if (!n || !isLidJid(lidJid)) return false;
  const lid = numberOfJid(lidJid);
  if (map.byNumber[n] === lidJid && map.byLid[lid] === n) return false;
  map.byNumber[n] = lidJid; map.byLid[lid] = n; return true;
}
/** T1: resolve an incoming message to a phone number. @lid senders
 *  carry key.senderPn (Baileys decode); fall back to the mapping
 *  cache, else the LID digits with unresolved=true. Learns mappings. */
function resolveIncoming(msg, map) {
  const key = (msg && msg.key) || {};
  const jid = key.remoteJid || '';
  if (!isLidJid(jid)) return { number: numberOfJid(jid), lid: null, unresolved:false };
  const lid = numberOfJid(jid);
  const pn = key.senderPn || key.remoteJidAlt || key.participantPn || '';
  let number = pn && !isLidJid(pn) ? normalizeNumber(numberOfJid(pn)) : '';
  let learned = false;
  // U4: only learn from inbound; fromMe senderPn is our own number.
  if (number && !key.fromMe) learned = rememberMapping(map, number, jid);
  else if (!number && map.byLid[lid]) number = map.byLid[lid];
  // U3: unresolved LID is NOT a phone number; tag it lid:<digits>.
  return { number: number || ('lid:' + lid), lid, unresolved: !number, learned };
}
/** T5: only a definite exists=false is "not on WhatsApp"; empty /
 *  undefined / malformed results are 'unknown' (throttle/transient). */
function interpretOnWhatsApp(res) {
  // U1: Baileys returns [] for unregistered, undefined on failure.
  if (Array.isArray(res) && !res.length) return { status:'not_on_whatsapp', hit:null };
  if (!Array.isArray(res)) return { status:'unknown', hit:null };
  const hit = res.find((r)=>r && r.exists);
  if (hit) return { status:'exists', hit };
  if (res.some((r)=>r && r.exists === false)) return { status:'not_on_whatsapp', hit:null };
  return { status:'unknown', hit:null };
}
/** T3: bounded onWhatsApp query; timeout is NOT uncertain (no send). */
async function lookupOnWhatsApp(sock, jid, timeoutMs = LOOKUP_TIMEOUT_MS) {
  let timer;
  try {
    return await Promise.race([
      sock.onWhatsApp(jid),
      new Promise((_,reject)=>{ timer=setTimeout(()=>{
        const e=new Error(`onWhatsApp lookup timed out after ${timeoutMs}ms (query only, nothing sent; retry)`);
        e.code='lookup_timeout'; reject(e); }, timeoutMs); }),
    ]);
  } finally { clearTimeout(timer); }
}
/** T4: sliding-window rate limiter (pure, testable). */
function createRateLimiter(limit, windowMs) {
  const hits = [];
  return {
    allow(now = Date.now()) {
      if (!limit) return true;
      while (hits.length && now - hits[0] >= windowMs) hits.shift();
      return hits.length < limit;
    },
    record(now = Date.now()) { hits.push(now); },
    count(now = Date.now()) {
      while (hits.length && now - hits[0] >= windowMs) hits.shift();
      return hits.length;
    },
  };
}
/** T7: parse `wa send` args. Leading flags only; --advance REQUIRES
 *  an explicit msgId (T2); a trailing --advance/--force in the body
 *  is an error (use -- to send it literally). */
function parseSendArgs(args) {
  let i = 1, advanceMsgId = null, force = false;
  while (args[i] === '--advance' || args[i] === '--force') {
    if (args[i] === '--force') { force = true; i++; continue; }
    const id = args[i+1];
    if (!id || id.startsWith('--')) throw new Error(
      '--advance requires an explicit <msgId> (the pending proposal you saw); ' +
      'usage: wa send --advance <msgId> <number> <text>');
    advanceMsgId = id; i += 2;
  }
  let rest = args.slice(i);
  if (rest[1] === '--') rest = [rest[0], ...rest.slice(2)]; // literal body
  else if (rest.length > 1 && (rest[rest.length-1] === '--advance' ||
           rest[rest.length-1] === '--force')) throw new Error(
    `trailing ${rest[rest.length-1]} would be sent as literal text; ` +
    'flags go before the number, or use -- before the text to send it literally');
  return { number: rest[0], text: rest.slice(1).join(' '),
           advanceMsgId, force };
}

// ---------- JSONL helpers ----------
function withFileLock(lockFile, fn) {
  const deadline = Date.now() + 5000;
  for (;;) {
    try { const fd = fs.openSync(lockFile, 'wx', 0o600); fs.closeSync(fd); break; }
    catch (e) {
      if (e.code !== 'EEXIST') throw e;
      try { if (Date.now() - fs.statSync(lockFile).mtimeMs > 30000) { fs.unlinkSync(lockFile); continue; } } catch(_){}
      if (Date.now() > deadline) throw new Error(`file lock timeout: ${lockFile}`);
      const until = Date.now() + 10; while (Date.now() < until) {}
    }
  }
  try { return fn(); } finally { try { fs.unlinkSync(lockFile); } catch(_){} }
}
const LOCKED_BASENAMES = new Set(['send-queue.jsonl','send-results.jsonl','send-cancels.jsonl','check-queue.jsonl','check-results.jsonl']);
function appendJsonl(file, rec) {
  const write = () => {
    fs.mkdirSync(path.dirname(file), { recursive: true, mode: 0o700 });
    const fd = fs.openSync(file, 'a', 0o600);
    try { fs.writeSync(fd, JSON.stringify(rec) + '\n'); } finally { fs.closeSync(fd); }
  };
  // compact race fix: appends to send files take the same lock compact holds
  if (LOCKED_BASENAMES.has(path.basename(file))) {
    // U6: lock must match the compactor for THAT file group:
    // send-* -> send-queue lock, check-* -> check-queue lock.
    const base = path.basename(file).startsWith('check-')
      ? 'check-queue.jsonl' : 'send-queue.jsonl';
    return withFileLock(path.join(path.dirname(file), base) + '.compact.lock', write);
  }
  return write();
}
function readJsonl(file) {
  try {
    return fs.readFileSync(file, 'utf8').split('\n').filter(Boolean)
      .map((l) => { try { return JSON.parse(l); } catch (e) { return null; } })
      .filter(Boolean);
  } catch (e) { return []; }
}

/**
 * Local notification queue (N3/N5): append one JSON line to
 * data/notifications.jsonl; an external hook/script can poll it with a
 * watermark and wake an agent only when there are new entries.
 * Every entry carries a monotonic `seq` (consumer dedup) and, for
 * message notifications, the WhatsApp `msgId` (reconciliation).
 * If the queue append fails, the entry is persisted to
 * data/notify-retry.jsonl and re-delivered by retryPendingNotifications
 * (periodic + on startup) - WhatsApp will NOT redeliver a message just
 * because we failed to notify, so retrying is on us. Returns true iff
 * the entry is durable in the queue OR the retry file; callers must
 * not mark a message seen when this returns false.
 */
let notifySeq = null;
function seqFileFor(queueFile) {
  return queueFile === NOTIFY_QUEUE ? NOTIFY_SEQ_FILE
    : path.join(path.dirname(queueFile), 'notify-seq');
}
/**
 * Monotonic notify seq (R8): persisted in its own file on every
 * increment, so clearing/rotating notifications.jsonl and restarting
 * cannot restart seq at 1. Initialised from max(seq file, queue,
 * retry). Consumers should still dedup by msgId/seq SET, not by a
 * "seq > watermark" comparison alone.
 */
function nextNotifySeq(queueFile = NOTIFY_QUEUE, retryFile = NOTIFY_RETRY) {
  if (notifySeq === null) {
    notifySeq = 0;
    try {
      const n = parseInt(fs.readFileSync(seqFileFor(queueFile), 'utf8'), 10);
      if (n > notifySeq) notifySeq = n;
    } catch (e) { /* no seq file yet */ }
    for (const f of [queueFile, retryFile]) {
      for (const r of readJsonl(f)) {
        if (typeof r.seq === 'number' && r.seq > notifySeq) notifySeq = r.seq;
      }
    }
  }
  notifySeq++;
  try {
    const sf = seqFileFor(queueFile);
    fs.mkdirSync(path.dirname(sf), { recursive: true, mode: 0o700 });
    const tmp = `${sf}.tmp-${process.pid}`;
    fs.writeFileSync(tmp, String(notifySeq) + '\n', { mode: 0o600 });
    fs.renameSync(tmp, sf);
  } catch (e) { /* best effort; queue scan is the fallback */ }
  return notifySeq;
}
// R3: notifications that failed BOTH disk writes (e.g. disk full)
// live here and are flushed by retryPendingNotifications on the 30s
// timer. notifyTo returns 'memory' for these (accepted, not durable):
// the message is marked seen but its id is parked in
// state.pendingNotifyIds, so if the process dies before the flush,
// startup reconciliation (24h window) re-notifies it.
const pendingNotifyMemory = [];
function pendingNotifyMsgIds() {
  return new Set(pendingNotifyMemory.map((r) => r.msgId).filter(Boolean));
}
function notifyTo(entry, { queueFile = NOTIFY_QUEUE, retryFile = NOTIFY_RETRY,
                           logFn = log } = {}) {
  const rec = { at: ts(), seq: nextNotifySeq(queueFile, retryFile), ...entry };
  if (entry.seq) rec.seq = entry.seq;
  logFn(`NOTIFY: ${JSON.stringify(rec)}`);
  try { // S5 rotate oversized notification queue
    try { if (fs.statSync(queueFile).size > 5*1024*1024) fs.renameSync(queueFile, queueFile+'.1'); } catch(_){}
    appendJsonl(queueFile, rec);
    return true;
  } catch (e) {
    logFn(`notify queue append FAILED (${e.message}); persisting to retry file`);
    try {
      appendJsonl(retryFile, rec);
      return true; // durable: retry loop / startup reconcile will deliver
    } catch (e2) {
      // R3: both disk writes failed - keep in memory for the periodic
      // flush instead of dropping until a restart reconciliation.
      logFn(`notify retry persist FAILED too: ${e2.message}; queued in memory`);
      if (!pendingNotifyMemory.some((r) => r.seq === rec.seq)) {
        pendingNotifyMemory.push(rec);
      }
      return 'memory';
    }
  }
}
function notify(entry) { return notifyTo(entry); }
/**
 * Deliver persisted retry entries into the queue, skipping seqs that
 * already made it (crash between queue append and retry rewrite).
 * Remaining failures stay in the retry file. Returns counts.
 */
function retryPendingNotifications({ queueFile = NOTIFY_QUEUE,
                                     retryFile = NOTIFY_RETRY, logFn = log } = {}) {
  const deliveredMsgIds = [];
  let delivered = 0;
  // R3: flush the in-memory list first (both-disk-writes-failed case).
  if (pendingNotifyMemory.length) {
    const queuedSeqs0 = new Set(readJsonl(queueFile).map((r) => r.seq));
    for (const rec of [...pendingNotifyMemory]) { // S6: FIFO order
      const i = pendingNotifyMemory.indexOf(rec);
      if (i < 0) continue;
      if (rec.seq && queuedSeqs0.has(rec.seq)) {
        pendingNotifyMemory.splice(i, 1); delivered++;
        if (rec.msgId) deliveredMsgIds.push(rec.msgId);
        continue;
      }
      try {
        appendJsonl(queueFile, rec);
        pendingNotifyMemory.splice(i, 1); delivered++;
        if (rec.msgId) deliveredMsgIds.push(rec.msgId);
      } catch (e) {
        // Still cannot write the queue; try the retry file so the
        // entry becomes durable even if this process dies.
        try {
          appendJsonl(retryFile, rec);
          pendingNotifyMemory.splice(i, 1);
        } catch (e2) { /* stays in memory for the next flush */ }
      }
    }
  }
  const pending = readJsonl(retryFile);
  if (!pending.length) {
    if (delivered) logFn(`notify retry: delivered ${delivered}, remaining 0`);
    return { delivered, remaining: pendingNotifyMemory.length, deliveredMsgIds };
  }
  const queuedSeqs = new Set(readJsonl(queueFile).map((r) => r.seq));
  const remaining = [];
  for (const rec of pending) {
    if (rec.seq && queuedSeqs.has(rec.seq)) {
      delivered++; if (rec.msgId) deliveredMsgIds.push(rec.msgId); continue;
    }
    try {
      appendJsonl(queueFile, rec); delivered++;
      if (rec.msgId) deliveredMsgIds.push(rec.msgId);
    } catch (e) { remaining.push(rec); }
  }
  const tmp = `${retryFile}.tmp-${process.pid}`;
  fs.writeFileSync(tmp, remaining.map((r) => JSON.stringify(r)).join('\n') +
                   (remaining.length ? '\n' : ''), { mode: 0o600 });
  fs.renameSync(tmp, retryFile);
  if (delivered) logFn(`notify retry: delivered ${delivered}, remaining ${remaining.length}`);
  return { delivered, remaining: remaining.length + pendingNotifyMemory.length,
           deliveredMsgIds };
}
/**
 * Reconciliation (N3, R3/R4): stored incoming messages that were
 * never notified (no msgId in the queue) get a补发 notification.
 * Runs on startup AND periodically. Guard rails (R4): only messages
 * from the last `windowMs` (default 24h) are considered - seenIds
 * keeps only the newest 2000 and pre-upgrade notifications have no
 * msgId, so an unbounded scan would re-notify ancient history.
 * Entries carry the ORIGINAL message time in `at` plus
 * `reconciled: true`, and rule-number messages go through decide()
 * like live ones (stage/proposedNextStage/suggestedReply), parking
 * or clearing the pending proposal when `state` is supplied.
 * A seen message is still reconciled if its id is in
 * `pendingNotifyIds` (notify was memory-queued when the process
 * died, R3); ids in `skipIds` (currently in the memory retry list)
 * are left to the flush to avoid duplicates. At most `maxResent`
 * most-recent candidates per run.
 */
function reconcileNotifications({ stored, seenIds, notifications, notifyFn, lidMap = null,
                                  now = Date.now(), windowMs = RECONCILE_WINDOW_MS,
                                  rules = [], state = null, saveStateFn = null,
                                  pendingNotifyIds = [], skipIds = new Set(),
                                  maxResent = 200, onResent = null }) {
  const notifiedIds = new Set(notifications.map((n) => n.msgId).filter(Boolean));
  const seen = new Set(seenIds || []);
  const pendingNotify = new Set(pendingNotifyIds || []);
  const candidates = [];
  for (const m of stored || []) {
    // W1: media_update rows are bookkeeping for an already-notified
    // message, not new messages - never re-notify them (their empty
    // text would also clear a rule's pending proposal via decide()).
    if (m.mediaUpdateFor || String(m.id || '').endsWith(':media')) continue;
    if (!m.id || m.fromMe || notifiedIds.has(m.id) || skipIds.has(m.id)) continue;
    if (seen.has(m.id) && !pendingNotify.has(m.id)) continue;
    if (m.jid && (m.jid.endsWith('@g.us') || m.jid === 'status@broadcast')) continue;
    const atMs = Date.parse(m.at || '');
    if (!atMs || now - atMs > windowMs || atMs > now + 5 * 60 * 1000) continue;
    candidates.push(m);
  }
  let resent = 0;
  candidates.sort((a,b)=>Date.parse(a.at)-Date.parse(b.at)); // S5 oldest first
  const newestByRule = {};
  const numOf = (m) => { // T1: old stored @lid rows resolve via cache
    if (lidMap && m.jid && isLidJid(m.jid) && lidMap.byLid[numberOfJid(m.jid)])
      return lidMap.byLid[numberOfJid(m.jid)];
    if (lidMap && m.lid && lidMap.byLid[m.lid]) return lidMap.byLid[m.lid];
    return m.number; };
  for (const m of candidates) { const r=ruleForNumber(rules,numOf(m)); if(r) newestByRule[r.name]=m.id; }
  for (const m of candidates.slice(-maxResent)) {
    const mNumber = numOf(m);
    const rule = ruleForNumber(rules, mNumber);
    let entry;
    if (rule) {
      const stage = (state && state.ruleStages[rule.name]) ||
        rule.initialStage || 'confirm';
      let d; try { d = decide(rule, stage, m.text); }
      catch(e){ d={next:stage,suggestedReply:null,errors:[`decide failed: ${e.message}`],note:'decide error'}; } // S5
      entry = { type: 'rule_message', at: m.at, reconciled: true,
                ...(m.media?{media:m.media}:{}), ...(m.mediaError?{mediaError:m.mediaError}:{}),
                msgId: m.id, number: mNumber, text: m.text || '(非文本)',
                rule: rule.name, stage, proposedNextStage: d.next,
                nextStage: d.next, stageAdvanced: false,
                note: `reconciliation补发（原消息时间见 at）: ${d.note}`,
                suggestedReply: d.suggestedReply };
      if (d.errors && d.errors.length) entry.ruleErrors = d.errors;
      if (state && newestByRule[rule.name] === m.id) { // S5: older backfill must not overwrite newer pending
        if (!state.pendingStages) state.pendingStages = {};
        if (d.next !== stage) {
          state.pendingStages[rule.name] = {
            stage, proposedNextStage: d.next, msgId: m.id, at: ts(),
            suggestedReply: d.suggestedReply };
        } else {
          delete state.pendingStages[rule.name]; // R5: newer message clears
        }
      }
    } else {
      entry = { type: 'message', at: m.at, reconciled: true, msgId: m.id,
                ...(m.media?{media:m.media}:{}), ...(m.mediaError?{mediaError:m.mediaError}:{}),
                number: m.number, text: m.text || '(non-text)', rule: null,
                note: 'reconciliation补发: stored but never notified（原消息时间见 at）' };
    }
    const ok = notifyFn(entry);
    if (ok) {
      resent++;
      if (state && !state.seenIds.includes(m.id)) state.seenIds.push(m.id);
      if (state && Array.isArray(state.pendingNotifyIds)) {
        if (ok === 'memory') { if(!state.pendingNotifyIds.includes(m.id)) state.pendingNotifyIds.push(m.id); }
        else state.pendingNotifyIds = state.pendingNotifyIds.filter((x) => x !== m.id);
      }
      if (onResent) onResent(m, entry, ok);
    }
  }
  if (resent && state && saveStateFn) saveStateFn();
  return resent;
}
// ---------- heartbeat (N4) ----------
function writeHeartbeat(file = HEARTBEAT_FILE, extra = {}) {
  ensureData();
  const tmp = `${file}.tmp-${process.pid}`;
  // R7: heartbeat proves more than "process alive": it carries the
  // connection state so the hook can alert on a long disconnect too.
  fs.writeFileSync(tmp, JSON.stringify({
    at: ts(), pid: process.pid,
    connected: !!extra.connected,
    lastConnectedAt: extra.lastConnectedAt || null,
    disconnectedSince: extra.connected ? null
      : (extra.disconnectedSince || null),
  }) + '\n', { mode: 0o600 });
  fs.renameSync(tmp, file);
}
function heartbeatAgeMs(file = HEARTBEAT_FILE, now = Date.now()) {
  try { return now - fs.statSync(file).mtimeMs; } catch (e) { return Infinity; }
}
function isHeartbeatStale(file = HEARTBEAT_FILE, maxAgeMs = 5 * 60 * 1000,
                          now = Date.now()) {
  return heartbeatAgeMs(file, now) > maxAgeMs;
}
// Terminal-stop marker for watchdog.py: a daemon that stops on
// purpose (401/403/440/repeated 500/bad rules) must NOT be
// auto-restarted - restarting fights another session or hammers a
// logged-out/banned account. Only the watch daemon writes/clears
// it (login/status must not leave a marker that blocks daemon
// restart, nor clear one). Cleared on watch start and on a
// successful watch connect. Returns true if the marker landed.
// If the marker write itself fails, fall back to recording the
// terminal stop in the heartbeat file (watchdog checks both), so
// a failed marker write cannot turn into an auto-restart fight.
function writeTerminalStop(info = {}, file = TERMINAL_FILE,
                           heartbeatFile = HEARTBEAT_FILE) {
  ensureData();
  const rec = {
    at: ts(), pid: process.pid, alert: info.alert || null,
    code: info.code ?? null, reason: info.reason || null,
  };
  for (let attempt = 0; attempt < 3; attempt++) {
    try {
      const tmp = `${file}.tmp-${process.pid}`;
      fs.writeFileSync(tmp, JSON.stringify(rec) + '\n', { mode: 0o600 });
      fs.renameSync(tmp, file);
      return true;
    } catch (e) {
      try { // non-atomic direct write beats no marker at all
        fs.writeFileSync(file, JSON.stringify(rec) + '\n', { mode: 0o600 });
        return true;
      } catch (e2) { /* retry, then heartbeat fallback below */ }
    }
  }
  try {
    writeHeartbeat(heartbeatFile, { connected: false,
      disconnectedSince: rec.at });
    const hb = JSON.parse(fs.readFileSync(heartbeatFile, 'utf8'));
    hb.terminal = true;
    hb.terminalAlert = rec.alert;
    hb.terminalReason = rec.reason;
    const tmp = `${heartbeatFile}.tmp-${process.pid}`;
    fs.writeFileSync(tmp, JSON.stringify(hb) + '\n', { mode: 0o600 });
    fs.renameSync(tmp, heartbeatFile);
    log('terminal marker write failed; recorded terminal stop in heartbeat');
    return true;
  } catch (e) {
    log(`terminal marker AND heartbeat fallback write failed: ${e.message}`);
    return false;
  }
}
function clearTerminalStop(file = TERMINAL_FILE) {
  try { fs.unlinkSync(file); } catch (e) { /* already gone */ }
}

// ---------- watch process lock (P0-1, N11) ----------
function pidAlive(pid) {
  if (!pid || pid === process.pid) return !!pid;
  try { process.kill(pid, 0); return true; } catch (e) { return e.code === 'EPERM'; }
}
/** Linux /proc start-time ticks: distinguishes a reused pid (N11). */
function procStartOf(pid) {
  try {
    const stat = fs.readFileSync(`/proc/${pid}/stat`, 'utf8');
    return stat.slice(stat.lastIndexOf(')') + 2).split(' ')[19] || null;
  } catch (e) { return null; }
}
function readLockRaw(lockFile) {
  try { return fs.readFileSync(lockFile, 'utf8'); } catch (e) { return null; }
}
/** Parse lock content: JSON {pid,startedAt,procStart} or legacy bare pid. */
function parseLock(raw) {
  if (!raw) return null;
  try {
    const j = JSON.parse(raw);
    if (j && j.pid) return { pid: parseInt(j.pid, 10), procStart: j.procStart || null,
                             command: j.command || null };
  } catch (e) { /* legacy */ }
  const pid = parseInt(String(raw).trim(), 10);
  return pid ? { pid, procStart: null } : null;
}
function lockHolderAlive(lock) {
  if (!lock || !pidAlive(lock.pid)) return false;
  if (lock.procStart) {
    const now = procStartOf(lock.pid);
    if (now && String(now) !== String(lock.procStart)) return false; // pid reused
  }
  return true;
}
/** Pid of a live lock holder, or null. Stale locks count as no holder. */
function watchPid(lockFile = WATCH_LOCK) {
  const lock = parseLock(readLockRaw(lockFile));
  return lockHolderAlive(lock) ? lock.pid : null;
}
/**
 * Acquire the exclusive session lock. EVERY socket-opening command
 * (watch, login, status --online) takes this same lock (N11), so two
 * logins or login+watch cannot open two connections. Throws if a live
 * holder exists; steals a stale lock only if its content is unchanged
 * since we read it (no deleting a fresh lock someone else just made).
 */
function acquireWatchLock(lockFile = WATCH_LOCK, command = 'watch') {
  fs.mkdirSync(path.dirname(lockFile), { recursive: true, mode: 0o700 });
  for (let attempt = 0; attempt < 5; attempt++) {
    try {
      const fd = fs.openSync(lockFile, 'wx', 0o600);
      // command lets watchdog.py tell the daemon apart from a
      // login/status holder (which it must never kill/restart).
      fs.writeSync(fd, JSON.stringify({ pid: process.pid, at: ts(), command,
                                        procStart: procStartOf(process.pid) }));
      fs.closeSync(fd);
      let released = false;
      return () => {
        if (released) return; released = true;
        const lock = parseLock(readLockRaw(lockFile));
        if (lock && lock.pid === process.pid) {
          try { fs.unlinkSync(lockFile); } catch (e) { /* already gone */ }
        }
      };
    } catch (e) {
      if (e.code !== 'EEXIST') throw e;
      const raw = readLockRaw(lockFile);
      const lock = parseLock(raw);
      if (lockHolderAlive(lock)) {
        throw new Error(`another wa process already holds the WhatsApp session ` +
                        `(pid ${lock.pid}); refusing a second connection`);
      }
      if (readLockRaw(lockFile) !== raw) continue; // changed under us: re-check
      log(`removing stale watch lock (pid ${lock && lock.pid})`);
      try { fs.unlinkSync(lockFile); } catch (err) { /* raced; retry */ }
    }
  }
  throw new Error('could not acquire watch lock');
}
/** Take the session lock or exit(3) with an explanation. */
function acquireSessionLockOrExit(action, command) {
  try { return acquireWatchLock(WATCH_LOCK, command); } catch (e) {
    console.error(e.message);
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
    if (s && Array.isArray(s.seenIds) && s.ruleStages) {
      if (!s.pendingStages) s.pendingStages = {};
      if (!Array.isArray(s.history)) s.history = [];
      if (!Array.isArray(s.pendingNotifyIds)) s.pendingNotifyIds = [];
      return s;
    }
  } catch (e) { /* fresh */ }
  return { seenIds: [], ruleStages: {}, pendingStages: {}, history: [],
           pendingNotifyIds: [] };
}
function saveState(s) {
  ensureData();
  s.seenIds = s.seenIds.slice(-2000);
  const tmp = `${STATE_FILE}.tmp-${process.pid}`;
  fs.writeFileSync(tmp, JSON.stringify(s, null, 2), { mode: 0o600 }); // R8
  fs.renameSync(tmp, STATE_FILE); // atomic: no half-written state
}
/**
 * Reload state.json into the daemon's in-memory copy (N6): CLI commands
 * (`wa rules confirm/reset`) edit the file while watch runs, so watch
 * re-reads before deciding/advancing. Disk wins for stages/pending;
 * seenIds are unioned so nothing is un-seen.
 */
function reloadState(state) {
  const disk = loadState();
  state.seenIds = [...new Set([...(state.seenIds || []), ...disk.seenIds])];
  state.ruleStages = disk.ruleStages;
  state.pendingStages = disk.pendingStages;
  state.pendingNotifyIds = [...new Set([
    ...(state.pendingNotifyIds || []), ...(disk.pendingNotifyIds || [])])];
  if ((disk.history || []).length > (state.history || []).length) {
    state.history = disk.history;
  }
  return state;
}
/** Explicitly advance a rule to its pending proposed stage (N6). */
function confirmPendingStage(state, rule, expectedMsgId = null) {
  const pending = (state.pendingStages || {})[rule.name];
  if (!pending) return null;
  if (expectedMsgId && pending.msgId !== expectedMsgId) return null; // S2
  state.ruleStages[rule.name] = pending.proposedNextStage;
  delete state.pendingStages[rule.name];
  return pending.proposedNextStage;
}
/**
 * R5: a successful manual send advances the pending stage ONLY when
 * advancement was explicit: the queue entry carried --advance, or the
 * sent text is exactly the pending suggestedReply. Any other send
 * (e.g. "please wait") leaves the stage alone; use
 * `wa rules confirm` to advance explicitly.
 */
function shouldAdvanceOnSent(pending, rec) {
  if (!pending || !rec) return false;
  // T2: --advance is bound to the exact msgId the agent saw; a newer
  // pending proposal is never advanced unseen.
  if (rec.advanceMsgId) return pending.msgId === rec.advanceMsgId;
  if (rec.advance === true) return false; // legacy unbound: never advance
  return !!pending.suggestedReply && rec.text === pending.suggestedReply;
}
/** Reset a rule's stage (default: its initialStage), clearing pending (N6). */
function resetRuleStage(state, rule, stage) {
  const target = stage || rule.initialStage || 'confirm';
  state.ruleStages[rule.name] = target;
  if (state.pendingStages) delete state.pendingStages[rule.name];
  return target;
}
function loadRules(file = RULES_FILE) {
  return loadRulesStrict(file).rules;
}
/**
 * Strict rules load (N8): a missing file is fine (0 rules), but an
 * unparseable file or wrong shape is an explicit error - never a
 * silent degradation to 0 rules. Returns {rules, error, missing}.
 */
function loadRulesStrict(file = RULES_FILE) {
  let raw;
  try { raw = fs.readFileSync(file, 'utf8'); }
  catch (e) {
    if (e.code === 'ENOENT') return { rules: [], error: null, missing: true };
    return { rules: [], error: `cannot read rules file: ${e.message}` };
  }
  let parsed;
  try { parsed = JSON.parse(raw); }
  catch (e) { return { rules: [], error: `rules.json is not valid JSON: ${e.message}` }; }
  if (!parsed || !Array.isArray(parsed.rules)) {
    return { rules: [], error: 'rules.json must be an object with a "rules" array' };
  }
  return { rules: parsed.rules.filter((x) => x && x.enabled !== false), error: null };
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
    if (when[key] !== undefined && !Array.isArray(when[key])) {
      // R8: wrong field type is a reported error, never a TypeError.
      if (errors) errors.push(`when.${key} must be an array of regex strings`);
      return false;
    }
    for (const re of when[key] || []) {
      if (typeof re !== 'string') {
        if (errors) errors.push(`when.${key} entries must be strings`);
        return false;
      }
      if (!compiled.has(re)) compiled.set(re, compileRe(re, errors));
    }
  }
  if (when.priceBetween) {
    const p = extractPrice(t);
    if (p === null || p < when.priceBetween[0] || p > when.priceBetween[1]) return false;
  }
  // N7: any bad regex in this transition (incl. inside `none`, where
  // "no match" would silently disable the exclusion) => no match.
  if ([...compiled.values()].some((r) => r === null)) return false;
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
/**
 * Validate rules (N8): every regex compiles, every `next` (transitions
 * and default) and `initialStage` names an existing stage, numbers
 * look dialable. Returns a list of error strings.
 */
function validateRules(rules) {
  const errors = [];
  const seenNames = new Set();
  if (!Array.isArray(rules)) return ['rules must be an array'];
  for (const rule of rules) {
    // R8: field-type validation; a malformed rule reports which rule
    // and field is wrong instead of throwing a bare TypeError.
    try {
      if (!rule || typeof rule !== 'object' || Array.isArray(rule)) {
        errors.push('a rule is not an object'); continue;
      }
      if (!rule.name || typeof rule.name !== 'string') {
        errors.push('a rule has no (string) name');
      }
      if (rule.name && seenNames.has(rule.name)) {
        errors.push(`duplicate rule name ${rule.name}`);
      }
      seenNames.add(rule.name);
      if (rule.autoReply !== undefined && typeof rule.autoReply !== 'boolean') {
        errors.push(`rule ${rule.name}: autoReply must be a boolean`);
      }
      if (!/^\d{7,15}$/.test(normalizeNumber(rule.number))) {
        errors.push(`rule ${rule.name}: number ${JSON.stringify(rule.number)} is not 7-15 digits`);
      }
      if (!rule.stages || typeof rule.stages !== 'object' ||
          Array.isArray(rule.stages)) {
        errors.push(`rule ${rule.name}: stages must be an object`); continue;
      }
      const stageNames = Object.keys(rule.stages);
      if (!stageNames.length) errors.push(`rule ${rule.name}: no stages`);
      if (rule.initialStage !== undefined &&
          typeof rule.initialStage !== 'string') {
        errors.push(`rule ${rule.name}: initialStage must be a string`);
      } else if (rule.initialStage && !stageNames.includes(rule.initialStage)) {
        errors.push(`rule ${rule.name}: initialStage ${rule.initialStage} does not exist`);
      }
      for (const [stage, st] of Object.entries(rule.stages)) {
        if (!st || typeof st !== 'object' || Array.isArray(st)) {
          errors.push(`rule ${rule.name} stage ${stage}: stage must be an object`);
          continue;
        }
        if (st.transitions !== undefined && !Array.isArray(st.transitions)) {
          errors.push(`rule ${rule.name} stage ${stage}: transitions must be an array`);
          continue;
        }
        const entries = [...(st.transitions || []),
                         ...(st.default ? [st.default] : [])];
        for (const tr of entries) {
          if (!tr || typeof tr !== 'object' || Array.isArray(tr)) {
            errors.push(`rule ${rule.name} stage ${stage}: transition must be an object`);
            continue;
          }
          if (tr.next !== undefined && typeof tr.next !== 'string') {
            errors.push(`rule ${rule.name} stage ${stage}: next must be a string`);
          } else if (tr.next && !stageNames.includes(tr.next)) {
            errors.push(`rule ${rule.name} stage ${stage}: next stage ${tr.next} does not exist`);
          }
          for (const f of ['reply', 'suggestedReply', 'note']) {
            if (tr[f] !== undefined && tr[f] !== null &&
                typeof tr[f] !== 'string') {
              errors.push(`rule ${rule.name} stage ${stage}: ${f} must be a string or null`);
            }
          }
          if (tr.when !== undefined &&
              (!tr.when || typeof tr.when !== 'object' || Array.isArray(tr.when))) {
            errors.push(`rule ${rule.name} stage ${stage}: when must be an object`);
            continue;
          }
          const when = tr.when || {};
          for (const key of ['any', 'all', 'none', 'signals']) {
            if (when[key] !== undefined &&
                (!Array.isArray(when[key]) ||
                 when[key].some((x) => typeof x !== 'string'))) {
              errors.push(`rule ${rule.name} stage ${stage}: when.${key} must be an array of regex strings`);
            }
          }
          if (when.priceBetween !== undefined &&
              (!Array.isArray(when.priceBetween) ||
               when.priceBetween.length !== 2 ||
               when.priceBetween.some((x) => typeof x !== 'number'))) {
            errors.push(`rule ${rule.name} stage ${stage}: when.priceBetween must be [min, max] numbers`);
          }
          if (when.minSignals !== undefined &&
              typeof when.minSignals !== 'number') {
            errors.push(`rule ${rule.name} stage ${stage}: when.minSignals must be a number`);
          }
        }
        for (const tr of st.transitions || []) {
          if (!tr || typeof tr !== 'object') continue;
          const errs = [];
          matchWhen(tr.when, '', errs); // compile-only pass
          for (const e of errs) {
            const msg = `rule ${rule.name} stage ${stage}: ${e}`;
            if (!errors.includes(msg)) errors.push(msg);
          }
        }
      }
    } catch (e) {
      errors.push(`rule ${(rule && rule.name) || '(unnamed)'}: validation failed: ${e.message}`);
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
    // N7: any regex error anywhere in this stage blocks auto-reply.
    const auto = rule.autoReply === true && !!wantsReply && errors.length === 0;
    let next = entry.next || stage;
    if (next !== stage && !(rule.stages || {})[next]) {
      errors.push(`next stage ${next} does not exist; staying in ${stage}`);
      next = stage;
    }
    return {
      reply: auto ? wantsReply : null,
      suggestedReply: entry.suggestedReply || (auto ? null : wantsReply),
      next,
      note: note || entry.note || 'matched',
      errors: [...new Set(errors)],
    };
  };
  // Compile-check every transition first so `errors` is complete
  // before deciding on auto-reply (N7), then match in order.
  const transitions = Array.isArray(st.transitions) ? st.transitions : [];
  if (st.transitions !== undefined && !Array.isArray(st.transitions)) {
    errors.push('transitions must be an array');
  }
  const matches = transitions.map((tr) =>
    matchWhen(tr && typeof tr === 'object' ? tr.when : undefined, text, errors));
  const hitIdx = matches.findIndex(Boolean);
  if (hitIdx >= 0) return shape(transitions[hitIdx]);
  return shape(st.default || {}, (st.default || {}).note || 'default, no auto-reply');
}
function ruleForNumber(rules, number) {
  const n = normalizeNumber(number);
  return rules.find((r) => normalizeNumber(r.number) === n) || null;
}

// ---------- inbound media download ----------
const MEDIA_TYPES = { imageMessage:'image', videoMessage:'video',
                      documentMessage:'document', audioMessage:'audio',
                      stickerMessage:'sticker' };
const MEDIA_EXT = { 'image/jpeg':'jpg','image/png':'png','image/gif':'gif',
  'image/webp':'webp','video/mp4':'mp4','video/3gpp':'3gp',
  'video/quicktime':'mov','audio/ogg':'ogg','audio/mpeg':'mp3',
  'audio/mp4':'m4a','audio/aac':'aac','audio/wav':'wav','audio/amr':'amr',
  'application/pdf':'pdf','text/plain':'txt','application/zip':'zip',
  'application/msword':'doc',
  'application/vnd.openxmlformats-officedocument.wordprocessingml.document':'docx',
  'application/vnd.ms-excel':'xls',
  'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet':'xlsx' };
/** Unwrap ephemeral/viewOnce/documentWithCaption wrappers. */
function unwrapMessage(m) {
  let cur = m || {};
  for (let i=0;i<8;i++) {
    const inner = (cur.ephemeralMessage && cur.ephemeralMessage.message) ||
      (cur.viewOnceMessage && cur.viewOnceMessage.message) ||
      (cur.viewOnceMessageV2 && cur.viewOnceMessageV2.message) ||
      (cur.viewOnceMessageV2Extension && cur.viewOnceMessageV2Extension.message) ||
      (cur.documentWithCaptionMessage && cur.documentWithCaptionMessage.message) ||
      (cur.deviceSentMessage && cur.deviceSentMessage.message);
    if (!inner) break;
    cur = inner;
  }
  return cur;
}
/** Media descriptor for a message, or null for plain text. */
function mediaInfoOf(msg) {
  const raw = (msg && msg.message) || {};
  // W3: viewOnce wrappers can nest inside other wrappers (e.g.
  // ephemeral > viewOnce > image), so scan every layer, not just the
  // top; the media part itself can also carry viewOnce:true.
  let viewOnce = false;
  for (let cur = raw, i = 0; cur && i < 8; i++) {
    if (cur.viewOnceMessage || cur.viewOnceMessageV2 ||
        cur.viewOnceMessageV2Extension) viewOnce = true;
    const inner = (cur.ephemeralMessage && cur.ephemeralMessage.message) ||
      (cur.viewOnceMessage && cur.viewOnceMessage.message) ||
      (cur.viewOnceMessageV2 && cur.viewOnceMessageV2.message) ||
      (cur.viewOnceMessageV2Extension && cur.viewOnceMessageV2Extension.message) ||
      (cur.documentWithCaptionMessage && cur.documentWithCaptionMessage.message) ||
      (cur.deviceSentMessage && cur.deviceSentMessage.message);
    if (!inner) break;
    cur = inner;
  }
  const m = unwrapMessage(raw);
  for (const [key,type] of Object.entries(MEDIA_TYPES)) {
    const part = m[key];
    if (!part) continue;
    const mimetype = String(part.mimetype || '').split(';')[0].trim().toLowerCase();
    // fileLength may be a Long-like {low,high} or number/string
    let size = null;
    const fl = part.fileLength;
    if (typeof fl === 'number') size = fl;
    else if (fl && typeof fl.toNumber === 'function') { try{size=fl.toNumber();}catch(e){} }
    else if (fl && typeof fl.low === 'number') size = fl.low + (fl.high||0)*4294967296;
    else if (fl != null && /^\d+$/.test(String(fl))) size = parseInt(String(fl),10);
    return { type, mimetype: mimetype || null, size,
             viewOnce: viewOnce || part.viewOnce === true,
             fileName: part.fileName || null,
             caption: part.caption || '' };
  }
  return null;
}
/** Extension from a whitelisted mimetype only (never sender filename). */
function mediaExtFor(mimetype) { return MEDIA_EXT[mimetype] || 'bin'; }
/** Safe on-disk name: msgId sanitized, no separators/traversal. */
function mediaFileName(msgId, mimetype) {
  const safe = String(msgId || 'unknown').replace(/[^A-Za-z0-9_-]/g,'_').replace(/^_+|_+$/g,'').slice(0,128) || 'unknown';
  return `${safe}.${mediaExtFor(mimetype)}`;
}
/** Files this tool itself created in the media dir: <safeId>.<ext>
 * (whitelisted ext) or its .tmp-<pid>-<ts> staging variant. */
const OWN_MEDIA_RE = new RegExp('^[A-Za-z0-9_-]{1,128}\\.(' +
  [...new Set([...Object.values(MEDIA_EXT), 'bin'])].join('|') +
  ')(\\.tmp-\\d+-\\d+)?$');
function isOwnMediaFileName(name) { return OWN_MEDIA_RE.test(String(name || '')); }
/**
 * Prune media dir: delete OWN files older than retention, return
 * total own bytes remaining. Foreign files (WA_MEDIA_DIR may point
 * at a shared dir) are never deleted and never counted toward the
 * stranger quota. Stranger-media quota + retention: inbound media
 * must not fill the disk unbounded.
 */
function pruneMediaDir(dir, retentionMs = MEDIA_RETENTION_MS, now = Date.now()) {
  let total = 0;
  let names = [];
  try { names = fs.readdirSync(dir); } catch (e) { return 0; }
  for (const name of names) {
    if (!isOwnMediaFileName(name)) continue; // foreign: hands off
    const f = path.join(dir, name);
    try {
      const st = fs.statSync(f);
      if (!st.isFile()) continue;
      if (retentionMs > 0 && now - st.mtimeMs > retentionMs) {
        fs.unlinkSync(f); continue;
      }
      if (!name.includes('.tmp-')) total += st.size; // tmp: reservation covers it
    } catch (e) { /* raced deletion */ }
  }
  return total;
}
/**
 * In-flight stranger-media quota reservations per dir. Downloads run
 * in the background in parallel (W2), so the on-disk total alone
 * would let concurrent downloads each pass the quota check and
 * overshoot together; declared sizes are reserved up front and the
 * reservation grows with bytes actually written.
 */
const mediaQuotaReservations = new Map(); // dir -> Set<{bytes,seq}>
let mediaReservationSeq = 0;
/**
 * Reserved bytes of downloads started BEFORE `beforeSeq` (X1).
 * Priority by start order: counting every concurrent reservation
 * lets a batch of under-declared files each see the others at
 * their declared size while streaming, then all pass; counting
 * all at commit would discard the whole batch. Earlier starters
 * claim quota first, later ones see earlier actual bytes.
 */
function reservedMediaBytes(dir, except, beforeSeq = Infinity) {
  let n = 0;
  for (const r of mediaQuotaReservations.get(dir) || [])
    if (r !== except && r.seq < beforeSeq) n += r.bytes;
  return n;
}
/** X2: cap background media downloads (default 3, FIFO queue). */
let mediaActiveDownloads = 0;
const mediaDownloadWaiters = [];
async function acquireMediaSlot(maxConcurrent) {
  if (mediaActiveDownloads < maxConcurrent) { mediaActiveDownloads++; return; }
  await new Promise((resolve) => mediaDownloadWaiters.push(resolve));
  mediaActiveDownloads++;
}
function releaseMediaSlot() {
  mediaActiveDownloads = Math.max(0, mediaActiveDownloads - 1);
  const next = mediaDownloadWaiters.shift();
  if (next) next();
}
/** Msg ids with a media download started / in flight in this
 * process: X3 dedupes re-notify retries, X4 recovery skips them. */
const mediaStartedIds = new Set();
const mediaInFlightIds = new Set();
/**
 * Stream one inbound media message to MEDIA_DIR via injected
 * deps.download(msg)->Promise<Readable|Buffer> (daemon binds Baileys
 * downloadMediaMessage 'stream'). Chunks are counted as they arrive
 * and written to a tmp file incrementally: exceeding maxBytes or the
 * quota destroys the stream and deletes the tmp file, so a hostile
 * oversize file never loads fully into memory. The timeout is a
 * HARD deadline (W2): it races the downloader promise itself and
 * every stream read, so a downloader that never resolves or a
 * stream that stalls mid-file times out instead of hanging forever
 * (checking the clock only when a chunk arrives never fires on a
 * stalled stream). Total-dir quota (deps.totalMaxBytes, skipped
 * when deps.quotaExempt for rule/known senders) counts on-disk own
 * files plus in-flight reservations; retention pruning bounds
 * stranger media on disk. Returns {type,path,mimetype,size,...} or
 * {type,error}. Never throws: failure must not block the message.
 */
async function downloadInboundMedia(msg, info, deps = {}) {
  const dir = deps.mediaDir || MEDIA_DIR;
  const maxBytes = deps.maxBytes || MEDIA_MAX_BYTES;
  const totalMax = deps.totalMaxBytes != null ? deps.totalMaxBytes
                                               : MEDIA_TOTAL_MAX_BYTES;
  const timeoutMs = deps.timeoutMs || MEDIA_DOWNLOAD_TIMEOUT_MS;
  const base = { type: info.type, mimetype: info.mimetype };
  if (info.viewOnce) base.viewOnce = true; // W3
  if (info.fileName) base.fileName = info.fileName;
  if (info.size != null && info.size > maxBytes)
    return { ...base, error:`media too large (${info.size} bytes > ${maxBytes} cap), not downloaded` };
  if (!deps.download) return { ...base, error:'no media downloader bound (daemon offline?)' };
  let tmp = null;
  let reservation = null;
  let activeSrc = null;
  let timedOut = false;
  let timer = null;
  let timeoutPromise = null;
  // X2: queue behind the concurrency cap BEFORE starting the hard
  // timeout, so queued downloads are not killed while waiting.
  await acquireMediaSlot(deps.maxConcurrent || MEDIA_CONCURRENCY);
  try {
    timeoutPromise = new Promise((_, reject) => {
      timer = setTimeout(() => {
        timedOut = true;
        if (activeSrc && typeof activeSrc.destroy === 'function') {
          try { activeSrc.destroy(); } catch (e) {}
        }
        reject(new Error(`media download timed out after ${timeoutMs}ms`));
      }, timeoutMs);
    });
    // The race loser must not surface as an unhandled rejection.
    timeoutPromise.catch(() => {});
    fs.mkdirSync(dir, { recursive:true, mode:0o700 });
    try { fs.chmodSync(dir, 0o700); } catch(e){}
    const used = pruneMediaDir(dir, deps.retentionMs != null
      ? deps.retentionMs : MEDIA_RETENTION_MS, deps.now || Date.now());
    if (!deps.quotaExempt && totalMax > 0) {
      reservation = { bytes: Math.min(info.size || 0, maxBytes),
                      seq: ++mediaReservationSeq };
      if (used + reservedMediaBytes(dir, null, reservation.seq) +
          reservation.bytes > totalMax)
        return { ...base, error:`media quota exceeded (${used} bytes stored, ` +
          `${totalMax} total cap), not downloaded` };
      if (!mediaQuotaReservations.has(dir))
        mediaQuotaReservations.set(dir, new Set());
      mediaQuotaReservations.get(dir).add(reservation);
    }
    const file = path.join(dir, mediaFileName(msg.key && msg.key.id, info.mimetype));
    if (!path.resolve(file).startsWith(path.resolve(dir) + path.sep))
      return { ...base, error:'media path escaped media dir, refused' };
    tmp = `${file}.tmp-${process.pid}-${Date.now()}`;
    const downloadPromise = Promise.resolve().then(() => deps.download(msg));
    // If the deadline wins, destroy the stream when it finally shows.
    downloadPromise.then((src) => {
      if (timedOut && src && typeof src.destroy === 'function') {
        try { src.destroy(); } catch (e) {}
      }
    }, () => {});
    const src = await Promise.race([downloadPromise, timeoutPromise]);
    activeSrc = src;
    const fd = fs.openSync(tmp, 'w', 0o600);
    let written = 0;
    try {
      const chunks = Buffer.isBuffer(src) ? [src] : src;
      if (!chunks || (typeof chunks[Symbol.asyncIterator] !== 'function' &&
                      !Array.isArray(chunks)))
        throw new Error('media download returned no stream');
      const it = Array.isArray(chunks)
        ? chunks[Symbol.iterator]() : chunks[Symbol.asyncIterator]();
      for (;;) {
        const step = await Promise.race([
          Promise.resolve().then(() => it.next()), timeoutPromise]);
        if (step.done) break;
        const buf = Buffer.isBuffer(step.value) ? step.value
                                                : Buffer.from(step.value);
        written += buf.length;
        if (reservation) reservation.bytes = Math.max(reservation.bytes, written);
        if (written > maxBytes) {
          if (src && typeof src.destroy === 'function') src.destroy();
          throw new Error(`media too large (>${maxBytes} cap while streaming), discarded`);
        }
        if (!deps.quotaExempt && totalMax > 0 &&
            used + reservedMediaBytes(dir, reservation, reservation.seq) +
            written > totalMax) {
          if (src && typeof src.destroy === 'function') src.destroy();
          throw new Error(`media quota exceeded (${totalMax} total cap), discarded`);
        }
        fs.writeSync(fd, buf);
      }
    } finally { fs.closeSync(fd); }
    if (!written) throw new Error('media download returned no data');
    if (!deps.quotaExempt && totalMax > 0) {
      // X1: final quota gate, recomputed fresh at commit. The
      // streaming check used the stale start-of-download `used`
      // and peers' declared sizes, so a batch of under-declared
      // concurrent files could all pass and overshoot together.
      // Synchronous check+rename: no await in between, so no
      // concurrent commit can interleave. Earlier starters'
      // reservations count (priority), later ones do not.
      const usedNow = pruneMediaDir(dir, deps.retentionMs != null
        ? deps.retentionMs : MEDIA_RETENTION_MS, deps.now || Date.now());
      if (usedNow + reservedMediaBytes(dir, reservation, reservation.seq) +
          written > totalMax)
        throw new Error(`media quota exceeded (${totalMax} total cap), discarded`);
    }
    fs.renameSync(tmp, file); tmp = null;
    try { fs.chmodSync(file, 0o600); } catch(e){}
    return { ...base, path: file, size: written };
  } catch (e) {
    if (tmp) { try { fs.unlinkSync(tmp); } catch(_){} }
    const msgText = /too large|quota|timed out|no data|no stream/.test(e.message)
      ? e.message : `media download failed: ${e.message}`;
    return { ...base, error: msgText };
  } finally {
    releaseMediaSlot(); // X2
    if (timer) clearTimeout(timer);
    if (reservation && mediaQuotaReservations.has(dir)) {
      mediaQuotaReservations.get(dir).delete(reservation);
      if (!mediaQuotaReservations.get(dir).size)
        mediaQuotaReservations.delete(dir);
    }
  }
}
/**
 * Pending-media recovery: a message stored media:pending whose
 * download never landed a media_update row (daemon died / was
 * killed mid-download) would stay pending forever - the raw media
 * key is not stored, so it cannot resume. Mark it media_failed
 * (store update row + notification) so the agent/user knows to ask
 * for a resend instead of waiting. Only rows older than staleMs are
 * touched (periodic runs must not race an in-flight download, which
 * the hard timeout bounds); startup passes staleMs=0 because no
 * download from a previous process can still be running.
 * Idempotent: rows with an update row are skipped.
 */
function recoverPendingMedia({ stored, storeFn, notifyFn,
                               now = Date.now(),
                               staleMs = MEDIA_DOWNLOAD_TIMEOUT_MS + 30000,
                               inFlightIds = mediaInFlightIds,
                               logFn = log }) {
  const updated = new Set((stored || [])
    .filter((m) => m.mediaUpdateFor).map((m) => m.mediaUpdateFor));
  let recovered = 0;
  for (const m of stored || []) {
    if (!m.id || m.fromMe || m.mediaUpdateFor) continue;
    if (!m.media || m.media.status !== 'pending') continue;
    if (updated.has(m.id)) continue;
    // X4: a download still running in THIS process (queued behind
    // the concurrency cap, or started late after a slow auto-reply)
    // is not orphaned however old the store row is.
    if (inFlightIds && inFlightIds.has(m.id)) continue;
    const atMs = Date.parse(m.at || '');
    if (!atMs || now - atMs < staleMs) continue;
    const mediaError = 'media download interrupted (daemon restart or ' +
      'timeout); raw media key not stored, cannot resume - ask sender to resend';
    const media = { type: m.media.type, mimetype: m.media.mimetype || null,
                    status: 'failed',
                    ...(m.media.viewOnce ? { viewOnce: true } : {}),
                    ...(m.media.fileName ? { fileName: m.media.fileName } : {}) };
    // X4: notify FIRST. Writing the update row first made a
    // failed/false notification unrecoverable (the row marks the
    // id updated, so no later run ever re-notifies). Notify-first
    // worst case duplicates the notice if the store then fails.
    let notified;
    try {
      notified = notifyFn({ type: 'media_failed', msgId: m.id,
                 number: m.number,
                 ...(m.lid ? { lid: m.lid } : {}), media, mediaError,
                 text: m.text || `(${m.media.type})`, rule: null,
                 recovered: true,
                 note: '媒体下载中断已恢复标记失败，见 mediaError' });
    } catch (e) {
      logFn(`pending media recovery notify failed for ${m.id}: ${e.message}`);
      continue;
    }
    if (!notified) {
      logFn(`pending media recovery notify returned false for ${m.id}; will retry`);
      continue;
    }
    try {
      storeFn({ id: `${m.id}:media`, mediaUpdateFor: m.id, jid: m.jid,
                number: m.number, ...(m.lid ? { lid: m.lid } : {}),
                fromMe: false, at: ts(), text: '', media, mediaError,
                recovered: true });
    } catch (e) {
      logFn(`pending media recovery store failed for ${m.id}: ${e.message}`);
      continue;
    }
    recovered++;
  }
  return recovered;
}

// ---------- incoming message handling (at-least-once, P0-3) ----------
/**
 * Process one incoming message with injected deps (testable).
 * Order matters: store -> decide -> NOTIFY -> only then mark seen and
 * save state. Notify failure persists to the retry file (N3); only if
 * that also fails does the message stay unseen.
 * Stage advancement (N6): notify-only NEVER advances the stage - the
 * notification carries proposedNextStage and the proposal is parked in
 * state.pendingStages. The stage advances only when a send to that
 * number succeeds (daemon onSent hook) or `wa rules confirm` runs.
 * With autoReply, the stage advances only after the auto-reply send
 * itself succeeds. deps: {rules, state, store(rec), notify(entry)->bool,
 * saveState(), send(jid,text)->Promise<messageId>, log(msg)}
 * Returns 'duplicate' | 'from-me' | 'notified' | 'notify-failed'.
 */
async function handleIncoming(msg, deps) {
  const jid = msg.key.remoteJid || '';
  const id = msg.key.id;
  // T1: @lid inbound resolves to the phone number (senderPn / cache)
  const lidMap = deps.lidMap || loadLidMap();
  const resolved = resolveIncoming(msg, lidMap);
  const number = resolved.number;
  if (resolved.learned && deps.saveLidMap) { try{deps.saveLidMap(lidMap);}catch(e){} }
  else if (resolved.learned) { try{saveLidMap(lidMap);}catch(e){} }
  const text = textOf(msg);
  if (deps.state.seenIds.includes(id)) return 'duplicate';
  // Media: store+notify FIRST with media:pending, download after
  // (a crash/hang during the up-to-60s download must not lose the
  // message); completion appends a media_update store row and a
  // media_ready/media_failed notification carrying the path.
  // viewOnce media is NOT downloaded by default (sender intent):
  // recorded as received only, WA_MEDIA_VIEWONCE=1 overrides.
  const mediaInfo = mediaInfoOf(msg);
  const viewOnceBlocked = !!(mediaInfo && mediaInfo.viewOnce &&
    !MEDIA_VIEWONCE_DOWNLOAD && !deps.downloadViewOnce);
  const mediaDownloadable = !!(mediaInfo && !msg.key.fromMe &&
    MEDIA_DOWNLOAD_ENABLED && !viewOnceBlocked);
  let mediaFields = {};
  if (mediaInfo) {
    const mBase = { type: mediaInfo.type, mimetype: mediaInfo.mimetype,
                    ...(mediaInfo.viewOnce ? { viewOnce: true } : {}),
                    ...(mediaInfo.fileName ? { fileName: mediaInfo.fileName } : {}) };
    if (mediaDownloadable) mediaFields = { media: { ...mBase, status: 'pending' } };
    else mediaFields = { media: mBase,
      mediaError: msg.key.fromMe ? 'own message, not downloaded'
        : viewOnceBlocked ? 'viewOnce media received, not downloaded by default (WA_MEDIA_VIEWONCE=1 to download)'
        : 'media download disabled (WA_MEDIA_DOWNLOAD=0)' };
  }
  const finishMedia = async () => {
    if (!mediaDownloadable) return;
    const rule0 = ruleForNumber(deps.rules, number);
    const media = await downloadInboundMedia(msg, mediaInfo,
      { download: deps.downloadMedia, mediaDir: deps.mediaDir,
        maxBytes: deps.mediaMaxBytes, totalMaxBytes: deps.mediaTotalMaxBytes,
        retentionMs: deps.mediaRetentionMs, timeoutMs: deps.mediaTimeoutMs,
        quotaExempt: !!rule0 }); // known/rule senders exempt from stranger quota
    const fields = media.path
      ? { media: { type:media.type, path:media.path, mimetype:media.mimetype,
                   size:media.size, status:'ready',
                   ...(media.viewOnce?{viewOnce:true}:{}),
                   ...(media.fileName?{fileName:media.fileName}:{}) } }
      : { media: { type:media.type, mimetype:media.mimetype, status:'failed',
                   ...(media.viewOnce?{viewOnce:true}:{}),
                   ...(media.fileName?{fileName:media.fileName}:{}) },
          mediaError: media.error };
    if (media.error) deps.log(`media ${mediaInfo.type} from ${number}: ${media.error}`);
    else deps.log(`media ${mediaInfo.type} from ${number} saved: ${media.path} (${media.size} bytes)`);
    try {
      deps.store({ id: `${id}:media`, mediaUpdateFor: id, jid, number,
                   ...(resolved.lid?{lid:resolved.lid}:{}), fromMe:false,
                   at: ts(), text: '', ...fields });
    } catch (e) { deps.log(`media update store failed for ${id}: ${e.message}`); }
    try {
      deps.notify({ type: media.path ? 'media_ready' : 'media_failed',
                    msgId: id, number,
                    ...(resolved.lid?{lid:resolved.lid}:{}), ...fields,
                    text: text || `(${mediaInfo.type})`, rule: rule0 ? rule0.name : null,
                    note: media.path ? '媒体已下载，路径见 media.path'
                                     : '媒体下载失败，见 mediaError' });
    } catch (e) { deps.log(`media notify failed for ${id}: ${e.message}`); }
  };
  // W2: download in the BACKGROUND. Store+notify already happened
  // (pending), and awaiting the download here would block every
  // later message in the same upsert batch behind one slow/stalled
  // file. The promise is tracked in deps.mediaTasks when supplied
  // (tests / shutdown accounting); failures land as media_failed.
  const startMedia = () => {
    if (!mediaDownloadable) return null;
    // X3: download even when the message notification failed, but
    // only once per msg id - reconciliation re-runs handleIncoming
    // for the un-notified message and must not download twice.
    const started = deps.mediaStartedIds || mediaStartedIds;
    if (started.has(id)) return null;
    started.add(id);
    mediaInFlightIds.add(id); // X4: recovery skips in-flight
    const task = finishMedia().catch((e) => {
      try { deps.log(`media background task failed for ${id}: ${e.message}`); }
      catch (_) {}
    }).finally(() => mediaInFlightIds.delete(id));
    if (Array.isArray(deps.mediaTasks)) deps.mediaTasks.push(task);
    return task;
  };
  if (!deps.storedIds || !deps.storedIds.has(id)) {
    try {
      deps.store({ id, jid, number, ...(resolved.lid?{lid:resolved.lid}:{}), fromMe: !!msg.key.fromMe, at: ts(), text, ...mediaFields });
    } catch (e) {
      // R3: store itself failed (disk full): reconciliation cannot
      // find a message that never landed, so keep the raw message in
      // the daemon's in-memory retry queue for the periodic timer.
      deps.log(`store FAILED for incoming ${id}: ${e.message}; queued for retry`);
      if (Array.isArray(deps.retryQueue) &&
          !deps.retryQueue.some((m) => m.key && m.key.id === id)) {
        deps.retryQueue.push(msg);
      }
      return 'store-failed';
    }
    if (deps.storedIds) deps.storedIds.add(id);
  }
  const markSeen = (notifyResult) => {
    if (!deps.state.seenIds.includes(id)) deps.state.seenIds.push(id);
    if (!Array.isArray(deps.state.pendingNotifyIds)) {
      deps.state.pendingNotifyIds = [];
    }
    if (notifyResult === 'memory') {
      // R3: notification only in memory; if we die before the flush,
      // reconciliation must re-notify despite the seen mark.
      if (!deps.state.pendingNotifyIds.includes(id)) {
        deps.state.pendingNotifyIds.push(id);
      }
    } else {
      deps.state.pendingNotifyIds =
        deps.state.pendingNotifyIds.filter((x) => x !== id);
    }
    deps.saveState();
  };
  if (msg.key.fromMe) { markSeen(true); return 'from-me'; }
  deps.log(`incoming from ${number}: ${JSON.stringify(text || '(non-text)')}`);

  const rule = ruleForNumber(deps.rules, number);
  if (!rule) {
    const ok = deps.notify({ type: 'message', msgId: id, number,
                             ...(resolved.lid?{lid:resolved.lid}:{}), ...mediaFields,
                             text: text || (mediaInfo ? `(${mediaInfo.type})` : '(non-text)'), rule: null,
                             note: resolved.unresolved
                               ? '无规则匹配，仅落盘，转告用户（发送者为未映射 LID，号码未知）'
                               : '无规则匹配，仅落盘，转告用户' });
    if (!ok) { startMedia(); return 'notify-failed'; } // X3: media still downloads; stay unseen
    markSeen(ok);
    startMedia(); // W2: background, do not block the batch
    return 'notified';
  }
  const stage = deps.state.ruleStages[rule.name] || rule.initialStage || 'confirm';
  const d = decide(rule, stage, text);
  const entry = { type: 'rule_message', msgId: id, number,
                  ...(resolved.lid?{lid:resolved.lid}:{}), ...mediaFields,
                  text: text || (mediaInfo ? `(${mediaInfo.type})` : '(非文本)'), rule: rule.name, stage,
                  proposedNextStage: d.next, nextStage: d.next,
                  stageAdvanced: false, note: d.note,
                  suggestedReply: d.suggestedReply };
  if (d.errors && d.errors.length) entry.ruleErrors = d.errors;
  if (d.reply) entry.autoReplyPending = d.reply;
  // R5: EVERY newer message overwrites or clears the pending
  // proposal, so a stale proposal from an earlier message can never
  // be advanced by a later unrelated send. (In memory now; persisted
  // by markSeen below, or by the notify-failed save.)
  if (!deps.state.pendingStages) deps.state.pendingStages = {};
  if (d.next !== stage) {
    deps.state.pendingStages[rule.name] = {
      stage, proposedNextStage: d.next, msgId: id, at: ts(),
      suggestedReply: d.suggestedReply };
  } else {
    delete deps.state.pendingStages[rule.name];
  }
  const notifyResult = deps.notify(entry);
  if (!notifyResult) {
    deps.saveState(); // persist pending overwrite; message stays unseen
    startMedia(); // X3: media still downloads despite notify failure
    return 'notify-failed';
  }
  deps.state.history.push({ at: ts(), rule: rule.name, id, incoming: text,
                            note: d.note, reply: d.reply, stageBefore: stage,
                            proposedNextStage: d.next,
                            errors: d.errors && d.errors.length ? d.errors : undefined });
  markSeen(notifyResult);
  deps.log(`rule ${rule.name} stage ${stage} (proposed ->${d.next}, not advanced): ${d.note}` +
           (d.errors && d.errors.length ? ` ERRORS: ${d.errors.join('; ')}` : ''));
  if (d.reply) {
    try {
      const sentId = await deps.send(jid, d.reply);
      try {
        deps.store({ id: sentId, jid, number, fromMe: true, at: ts(), text: d.reply });
      } catch (e) { deps.log(`auto-reply store failed (message WAS sent): ${e.message}`); }
      // Send succeeded: now the stage may advance (N6).
      deps.state.ruleStages[rule.name] = d.next;
      delete deps.state.pendingStages[rule.name];
      deps.saveState();
      deps.log(`auto-replied to ${number}: ${JSON.stringify(d.reply)}`);
      deps.notify({ type: 'rule_reply_sent', msgId: id, number, text,
                    rule: rule.name, stage, nextStage: d.next,
                    stageAdvanced: true, note: d.note, sentReply: d.reply });
    } catch (e) {
      deps.log(`auto-reply FAILED to ${number}: ${e.message} (stage not advanced)`);
      deps.notify({ type: 'rule_reply_failed', msgId: id, number, text,
                    rule: rule.name, stage, proposedNextStage: d.next,
                    nextStage: d.next, stageAdvanced: false, note: d.note,
                    suggestedReply: d.reply, error: e.message });
    }
  }
  startMedia(); // W2: background, do not block the batch
  return 'notified';
}

// ---------- send queue (P0-1, N1/N2) ----------
function validateSendNumber(number) {
  // U3: lid:<digits> addresses an unmapped LID conversation directly.
  const lidM = /^lid:(\d{7,20})$/.exec(String(number||'').trim());
  if (lidM) return 'lid:' + lidM[1];
  const n = normalizeNumber(number);
  if (!/^\d{7,15}$/.test(n)) {
    throw new Error(`invalid phone number ${JSON.stringify(number)} (need 7-15 digits, international format)`);
  }
  return n;
}
function enqueueSend(number, text, queueFile = SEND_QUEUE, now = Date.now(),
                     opts = {}) {
  const rec = { id: crypto.randomUUID(), at: new Date(now).toISOString(),
                expiresAt: new Date(now + SEND_TTL_MS).toISOString(),
                number: validateSendNumber(number), text };
  if (opts.advanceMsgId) { rec.advance = true; rec.advanceMsgId = opts.advanceMsgId; } // T2 bound
  if (opts.force) rec.force = true; // S1
  appendJsonl(queueFile, rec);
  return rec;
}
/** Mark a queued send cancelled (N2): daemon writes a cancelled receipt. */
function cancelSend(id, cancelsFile = SEND_CANCELS) {
  appendJsonl(cancelsFile, { id, at: ts() });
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
// N1: ids this process has already handed to WhatsApp (or terminally
// failed), with the receipt we owe the results file. Checked before
// any send, so a receipt-write failure can NEVER cause a resend.
const inMemoryReceipts = new Map();
/**
 * R2: receipt-write halt as PROCESS state. One alert per episode;
 * while halted, drain does not retry every second - it waits out a
 * backoff, retries writing the owed receipt(s), and only resumes
 * normal draining after a receipt write succeeds.
 */
function createReceiptHaltState() {
  return { halted: false, alerted: false, nextRetryAt: 0,
           backoffMs: RECEIPT_RETRY_MS };
}
const receiptHaltState = createReceiptHaltState();
/**
 * Drain the send queue once (daemon side).
 * - Entries with a receipt are skipped (restart never re-sends).
 * - Expired (TTL, default 2 min) or cancelled entries get an
 *   ok:false receipt and are never sent (N2).
 * - Identical number+text within the dedup window: later copy gets
 *   an ok:false deduped receipt (N2).
 * - Send success is recorded in memory BEFORE store/receipt writes;
 *   each write is its own try. If the receipt cannot be written,
 *   draining HALTS and an alert notification is queued - the message
 *   is never resent (N1).
 * `send(jid,text)` resolves to the sent message id. onSent(rec) runs
 * after a successful send+receipt (stage advancement, N6).
 * Returns {sent, failed, skipped, pending, expired, cancelled,
 *          deduped, halted}.
 */
async function drainSendQueue({ queueFile = SEND_QUEUE, resultsFile = SEND_RESULTS,
                                cancelsFile = SEND_CANCELS,
                                send, store, isConnected = () => true,
                                logFn = log, notifyFn = notify, onSent = null,
                                appendResult = null, now = Date.now(),
                                memory = inMemoryReceipts,
                                haltState = receiptHaltState,
                                daemonStartedAt = null } = {}) {
  const writeResult = appendResult || ((rec) => appendJsonl(resultsFile, rec));
  const results = readJsonl(resultsFile);
  const done = new Set(results.map((r) => r.id));
  const cancelledIds = new Set(readJsonl(cancelsFile).map((r) => r.id));
  const queue = readJsonl(queueFile);
  const out = { sent: 0, failed: 0, skipped: 0, pending: 0, expired: 0,
                cancelled: 0, deduped: 0, halted: false };
  // Recent successful sends, for dedup (queue time of the original).
  const recentSent = [];
  for (const r of results) {
    if (!r.ok && !r.uncertain) continue; // S1: timed-out may have landed
    const q = queue.find((x) => x.id === r.id);
    if (q) recentSent.push({ number: q.number, text: q.text, at: Date.parse(q.at) || 0, id: q.id });
  }
  const halt = (rec, err) => {
    out.halted = true;
    haltState.halted = true;
    haltState.nextRetryAt = now + haltState.backoffMs;
    haltState.backoffMs = Math.min(haltState.backoffMs * 2, 60000);
    logFn(`RECEIPT WRITE FAILED for ${rec.id} (${err.message}); halting drain, ` +
          'message will NOT be resent');
    if (!haltState.alerted) { // R2: one alert per episode, no 1/s spam
      haltState.alerted = true;
      try {
        notifyFn({ type: 'send_receipt_failed', number: rec.number,
                   text: `发送回执写失败，drain 已停止以防重发（id=${rec.id}）：${err.message}` });
      } catch (e) { logFn(`alert notify also failed: ${e.message}`); }
    }
  };
  const receiptWritten = () => {
    haltState.halted = false;
    haltState.alerted = false;
    haltState.backoffMs = RECEIPT_RETRY_MS;
    haltState.nextRetryAt = 0;
  };
  // R2: while halted, only retry the owed receipt(s) after backoff;
  // no new sends, no repeated alerts, until a write succeeds.
  if (haltState.halted) {
    if (now < haltState.nextRetryAt) { out.halted = true; return out; }
    for (const [id, receipt] of [...memory.entries()]) {
      if (done.has(id)) { memory.delete(id); continue; }
      try { writeResult(receipt); memory.delete(id); out.skipped++;
        const qrec = queue.find((x)=>x.id===id); // S4
        if (qrec && receipt.ok && onSent) { try{await onSent(qrec,receipt);}catch(e){logFn(`onSent hook failed: ${e.message}`);} }
      }
      catch (e) { halt(receipt, e); return out; }
    }
    receiptWritten();
    logFn('receipt write recovered; resuming drain');
    // fall through to normal draining with fresh done-set below
    for (const r of readJsonl(resultsFile)) done.add(r.id);
  }
  for (const rec of queue) {
    if (done.has(rec.id)) { out.skipped++; continue; }
    if (memory.has(rec.id)) {
      // Already sent/failed in this process; only the receipt is owed.
      const owed = memory.get(rec.id);
      try { writeResult(owed); memory.delete(rec.id); out.skipped++; receiptWritten();
        if (owed.ok && onSent) { try{await onSent(rec,owed);}catch(e){logFn(`onSent hook failed: ${e.message}`);} } // S4
      }
      catch (e) { halt(rec, e); break; }
      continue;
    }
    const queuedAt = Date.parse(rec.at) || now;
    const expiresAt = rec.expiresAt ? Date.parse(rec.expiresAt) : queuedAt + SEND_TTL_MS;
    let terminal = null;
    if (cancelledIds.has(rec.id)) {
      terminal = { ok: false, cancelled: true, error: 'cancelled before send' };
      out.cancelled++;
    } else if (daemonStartedAt && queuedAt < daemonStartedAt) {
      // R6: queued before this daemon process started, no receipt:
      // the previous process may or may not have sent it (receipt
      // write failure + restart). State unknown => do not send.
      terminal = { ok: false, expired: true, staleRestart: true,
                   error: 'queued before daemon start with no receipt; ' +
                          'send state unknown, not sent (check before retrying)' };
      out.expired++;
    } else if (now > expiresAt) {
      terminal = { ok: false, expired: true,
                   error: `expired in queue (TTL ${SEND_TTL_MS}ms), not sent` };
      out.expired++;
    } else {
      const dup = rec.force ? null : recentSent.find((r) => r.number === rec.number &&
        r.text === rec.text && Math.abs(queuedAt - r.at) <= SEND_DEDUP_MS); // S1 --force bypasses
      if (dup) {
        terminal = { ok: false, deduped: true, duplicateOf: dup.id,
                     error: 'duplicate of a recent identical send, not sent again' };
        out.deduped++;
      }
    }
    if (terminal) {
      const receipt = { id: rec.id, at: ts(), number: rec.number, ...terminal };
      memory.set(rec.id, receipt);
      try { writeResult(receipt); memory.delete(rec.id); receiptWritten(); }
      catch (e) { halt(rec, e); break; }
      logFn(`queued send ${rec.id} not sent: ${terminal.error}`);
      continue;
    }
    if (!isConnected()) { out.pending++; continue; }
    const jid = jidOf(rec.number);
    let messageId;
    try {
      // T3: sender re-checks this after any lookup, before sending
      messageId = await send(jid, rec.text, { isCancelled: () =>
        Date.now() > expiresAt ||
        readJsonl(cancelsFile).some((r)=>r.id===rec.id) });
    } catch (e) {
      const receipt = { id: rec.id, at: ts(), ok: false,
                        number: rec.number, error: e.message,
                        ...(e.uncertain ? { uncertain: true } : {}),
                        ...(e.code ? { code: e.code } : {}) };
      memory.set(rec.id, receipt); // terminal in this process either way
      try { writeResult(receipt); memory.delete(rec.id); receiptWritten(); }
      catch (e2) { halt(rec, e2); break; }
      if (e.uncertain) recentSent.push({number:rec.number,text:rec.text,at:queuedAt,id:rec.id});
      logFn(`queued send FAILED to ${rec.number}: ${e.message}`);
      out.failed++;
      continue;
    }
    // Sent. Record in memory FIRST (N1): from here, no failure below
    // may ever cause this id to be sent again.
    const receipt = { id: rec.id, at: ts(), ok: true,
                      number: rec.number, messageId };
    memory.set(rec.id, receipt);
    recentSent.push({ number: rec.number, text: rec.text, at: queuedAt, id: rec.id });
    if (store) {
      try {
        store({ id: messageId, jid, number: rec.number,
                fromMe: true, at: ts(), text: rec.text });
      } catch (e) {
        logFn(`store after send FAILED (message WAS sent, not retrying): ${e.message}`);
      }
    }
    try { writeResult(receipt); memory.delete(rec.id); receiptWritten(); }
    catch (e) { halt(rec, e); break; }
    logFn(`queued send delivered to ${rec.number}: ${JSON.stringify(rec.text)}`);
    out.sent++;
    if (onSent) {
      try { await onSent(rec, receipt); }
      catch (e) { logFn(`onSent hook failed: ${e.message}`); }
    }
  }
  return out;
}
/**
 * Compact queue/results/cancels (N12): drop receipted queue entries
 * (and their receipts/cancels) older than maxAgeMs. Re-reads before
 * rewriting and merges anything appended meanwhile, so a concurrent
 * `wa send` is never lost.
 */
function compactSendFiles(opts = {}) {
  const lockBase = (opts.queueFile || SEND_QUEUE) + '.compact.lock';
  return withFileLock(lockBase, () => compactSendFilesLocked(opts));
}
function compactSendFilesLocked({ queueFile = SEND_QUEUE, resultsFile = SEND_RESULTS,
                            cancelsFile = SEND_CANCELS,
                            maxAgeMs = 24 * 60 * 60 * 1000, now = Date.now() } = {}) {
  const cutoff = now - maxAgeMs;
  const results = readJsonl(resultsFile);
  const doneOld = new Set(results
    .filter((r) => (Date.parse(r.at) || now) < cutoff).map((r) => r.id));
  if (!doneOld.size) return { dropped: 0 };
  const rewrite = (file, keep) => {
    const current = readJsonl(file); // merge concurrent appends
    const kept = current.filter(keep);
    const tmp = `${file}.tmp-${process.pid}`;
    fs.writeFileSync(tmp, kept.map((r) => JSON.stringify(r)).join('\n') +
                     (kept.length ? '\n' : ''), { mode: 0o600 });
    fs.renameSync(tmp, file);
  };
  rewrite(queueFile, (r) => !doneOld.has(r.id));
  rewrite(resultsFile, (r) => !doneOld.has(r.id));
  try { rewrite(cancelsFile, (r) => !doneOld.has(r.id)); } catch (e) { /* optional */ }
  return { dropped: doneOld.size };
}

// ---------- Baileys connection ----------
/**
 * Classify a disconnect status code (N9, R1). Baileys
 * DisconnectReason: loggedOut=401, forbidden=403,
 * connectionReplaced=440, restartRequired=515, badSession=500,
 * connectionClosed=428, connectionLost/timedOut=408,
 * unavailableService=503.
 * 440 means another process holds this session: reconnecting just
 * fights it forever, so stop. 403/loggedOut cannot heal by retrying:
 * notify and exit for a human. 515 is the normal post-pairing
 * restart: reconnect at once, no alert (capped, R8).
 * R1: 500 is NOT proof of a bad session - Baileys also emits it as
 * the generic code for WebSocket errors and unmapped stream errors,
 * i.e. ordinary network trouble. Treating it as terminal (and
 * advising "delete data/auth") once nearly destroyed a healthy
 * login. So 500 is retryable; only `streak500` >= 5 CONSECUTIVE 500s
 * stop the daemon for a human check, and even then the advice is
 * "check manually", never "delete auth". The only code that means
 * re-scan is 401.
 */
const MAX_CONSECUTIVE_500 = 5;
const MAX_500_DURATION_MS = 12 * 60 * 1000; // S3
function classifyDisconnect(code, streak500 = 0, streak500Ms = 0) {
  switch (code) {
    case 440: return { action: 'stop', alert: 'connection_replaced',
      exitCode: EXIT_TERMINAL,
      reason: 'another process connected with this session (440); stopping instead of fighting it' };
    case 403: return { action: 'stop', alert: 'forbidden',
      exitCode: EXIT_TERMINAL,
      reason: 'forbidden (403, possibly banned/restricted); stopping, human must check the account' };
    case 500:
      if (streak500 >= MAX_CONSECUTIVE_500 && streak500Ms >= MAX_500_DURATION_MS) { // S3 both
        return { action: 'stop', alert: 'repeated_500',
          exitCode: EXIT_REPEATED_500,
          reason: `${streak500} consecutive disconnects with code 500; stopping for a human check. ` +
                  'Do NOT delete data/auth on this alone - 500 is also a generic network error code; ' +
                  'only 401 means the session is really logged out' };
      }
      return { action: 'retry', alert: null,
        reason: `connection closed, code=500 (retryable; consecutive ${streak500}, ` +
                `${Math.round(streak500Ms/1000)}s/${MAX_500_DURATION_MS/1000}s before stopping)` };
    case 401: return { action: 'stop', alert: 'logged_out',
      exitCode: EXIT_LOGGED_OUT,
      reason: 'logged out (401); delete data/auth and re-scan with wa login' };
    case 515: return { action: 'restart', alert: null,
      reason: 'restart required (515, normal after pairing)' };
    default: return { action: 'retry', alert: null,
      reason: `connection closed, code=${code}` };
  }
}
/** Consecutive-500 streak: increments on 500, resets on anything else. */
function next500Streak(prev, code) {
  return code === 500 ? (prev || 0) + 1 : 0;
}
/** R8: cap immediate 515 restarts; beyond the cap, back off normally. */
const MAX_CONSECUTIVE_515 = 5;
function next515Streak(prev, code) {
  return code === 515 ? (prev || 0) + 1 : 0;
}
/** Backoff resets only after a connection stayed up >= stableMs (N9). */
function backoffAfterStable(backoffMs, connectedAt, now, stableMs = 60000) {
  return connectedAt && now - connectedAt >= stableMs ? 2000 : backoffMs;
}
/**
 * Connection alert throttling (N10): alert only after `threshold`
 * consecutive failures (routine drops that self-heal stay silent),
 * once per outage; a recovery after an alerted outage sends
 * connection_restored.
 */
function createConnectionAlerter({ threshold = 3, notifyFn = notify,
                                   stableMs = 60000 } = {}) {
  let consecutive = 0;
  let alerted = false;
  let connectedAt = null;
  const clearIfStable = (now) => {
    if (!connectedAt || now - connectedAt < stableMs) return false;
    const wasAlerted = alerted;
    consecutive = 0;
    alerted = false;
    if (wasAlerted) {
      notifyFn({ type: 'connection_restored',
                 text: 'WhatsApp 连接已恢复（稳定 60 秒）。' });
    }
    return true;
  };
  return {
    recordFailure(why) {
      connectedAt = null;
      consecutive++;
      if (consecutive >= threshold && !alerted) {
        alerted = true;
        notifyFn({ type: 'connection_error',
                   text: `WhatsApp 连接连续失败 ${consecutive} 次，守护进程退避重试中：${why}` });
        return true;
      }
      return false;
    },
    /**
     * R8: merely connecting does NOT clear the failure counter - a
     * connection that drops again after a few seconds must keep
     * counting toward the alert threshold (same 60s-stable rule as
     * backoff). Call on open; the counter clears via recordStable()
     * or a later recordSuccess() once stableMs has elapsed.
     */
    recordSuccess(now = Date.now()) {
      if (!connectedAt) connectedAt = now;
      return clearIfStable(now);
    },
    recordStable(now = Date.now()) { return clearIfStable(now); },
    get consecutive() { return consecutive; },
    get alerted() { return alerted; },
  };
}

/**
 * Connect-attempt deadline: Baileys' connectTimeoutMs only bounds
 * the WebSocket open. A handshake that stalls after that (seen
 * 2026-12-30: 428 drop, in-daemon reconnect hung, watchdog restart
 * hung the same way, only a manual restart recovered) emits
 * neither 'open' nor 'close', so without our own deadline the
 * daemon sits disconnected forever. Each attempt must produce
 * open/close (or a fresh QR while pairing) within the deadline or
 * it is terminated and retried with backoff.
 */
const DEFAULT_ATTEMPT_TIMEOUT_MS = 60000;
function attemptTimeoutMs(env = process.env) {
  const n = Number(env.WA_CONNECT_ATTEMPT_TIMEOUT_MS);
  return Number.isFinite(n) && n >= 5000 ? n : DEFAULT_ATTEMPT_TIMEOUT_MS;
}
/**
 * Benign Baileys noise: a message we hold no session for
 * fails to decrypt, Baileys fires sendRetryRequest internally and
 * the server rejects it with bad-request as an unhandled
 * rejection. It costs one undecryptable message, nothing
 * else - log it, do not raise a daemon_error notification on
 * every reconnect. Narrow on purpose: exact message + the
 * sendRetryRequest frame, so real bad-requests still notify.
 */
function isRetryRequestBadRequest(e) {
  return !!e && e.message === 'bad-request' &&
    typeof e.stack === 'string' && e.stack.includes('sendRetryRequest');
}
/**
 * Per-attempt guard: owns the deadline timer and the dead flag.
 * run() arms the deadline, and on ANY throw from the attempt body
 * marks the attempt dead and clears the timer before rethrowing -
 * otherwise a setup exception (auth state, makeWASocket) leaves a
 * live 60s timer that fires into the NEXT, already-connected
 * attempt and tears it down. onQr() clears the deadline: pairing
 * wait is governed by Baileys' own QR rotation/timeout, and the
 * 60s attempt deadline must not kill a scan in progress (re-arming
 * on each QR did not help in practice - the default window and
 * the QR lifetime race).
 */
function createAttemptGuard({ timeoutMs, onTimeout,
                              setTimer = setTimeout, clearTimer = clearTimeout } = {}) {
  let dead = false;
  let timer = null;
  const clearDeadline = () => {
    if (timer) { clearTimer(timer); timer = null; }
  };
  const armDeadline = () => {
    clearDeadline();
    timer = setTimer(() => {
      timer = null;
      if (dead) return;
      dead = true; // late events from this socket are ignored
      onTimeout();
    }, timeoutMs);
    if (timer && timer.unref) timer.unref();
  };
  return {
    get dead() { return dead; },
    markDead() { dead = true; clearDeadline(); },
    armDeadline,
    clearDeadline,
    onQr() { clearDeadline(); },
    async run(fn) {
      armDeadline();
      try { return await fn(); }
      catch (e) { dead = true; clearDeadline(); throw e; }
    },
  };
}
/**
 * Force-close a hung socket. Baileys' sock.ws is a wrapper with no
 * terminate() of its own; the raw ws WebSocket is sock.ws.socket.
 * Fall back to sock.end() when the raw socket is not reachable.
 * Returns which path was taken, for the log line.
 */
function terminateHungSocket(sock) {
  // Mark before terminating so the ws close logger can label the
  // resulting 1006 as self-inflicted, not a link failure.
  try { if (sock && sock._waMarkLocalClose) sock._waMarkLocalClose(); }
  catch (e) { /* marking must not block termination */ }
  const raw = sock && sock.ws && sock.ws.socket;
  if (raw && typeof raw.terminate === 'function') {
    raw.terminate();
    return 'ws.socket.terminate';
  }
  if (sock && typeof sock.end === 'function') {
    sock.end(undefined);
    return 'sock.end';
  }
  return null;
}
/**
 * Log the UNDERLYING WebSocket close code/reason. Baileys maps
 * every ws 'close' to Boom 428 'Connection Terminated' and drops
 * the ws close arguments, so a 428 alone cannot tell who cut the
 * connection: ws 1006 (abnormal, no close frame) points at the
 * link/egress dying mid-flight, 1000/1001 means the peer closed
 * cleanly. Attach to the RAW socket (sock.ws.socket) right
 * after makeWASocket, before 'open': Baileys' end() calls
 * ws.removeAllListeners('close') on the wrapper (sock.ws), so a
 * listener there is deleted whenever end() runs before the ws
 * close event (error-first disconnects, stream errors, 408) and
 * the close line is lost; Baileys never clears the raw socket's
 * listeners. Fall back to the wrapper only if the raw socket is
 * unreachable. Logging only; Baileys' own close handling
 * (classify/retry) is untouched. Reason/error text is
 * peer-controlled: strip control chars (incl. U+0085/U+2028/
 * U+2029 line separators) and cap length. A close we caused
 * ourselves (hung-socket terminate) is marked local so its 1006
 * is not misread as a link failure.
 */
function sanitizeLogText(s, cap = 120) {
  return String(s == null ? '' : s)
    .replace(/[\x00-\x1f\x7f\u0085\u2028\u2029]/g, ' ').slice(0, cap);
}
function formatWsClose(code, reason, local = false) {
  let r = '';
  try { r = reason ? reason.toString() : ''; } catch (e) { r = ''; }
  return `ws close code=${code} reason="${sanitizeLogText(r)}"` +
    (local ? ' local=self-terminated' : '');
}
function attachWsCloseLogger(sock, logFn = log) {
  const raw = sock && sock.ws && sock.ws.socket;
  const ws = (raw && typeof raw.on === 'function') ? raw
    : (sock && sock.ws);
  if (!ws || typeof ws.on !== 'function') return false;
  let logged = false;
  let errors = 0;
  let local = false;
  try { sock._waMarkLocalClose = () => { local = true; }; }
  catch (e) { /* frozen sock: close line just lacks the marker */ }
  ws.on('close', (code, reason) => {
    if (logged) return; // one line per attempt, never a flood
    logged = true;
    try { logFn(formatWsClose(code, reason, local)); } catch (e) { /* log must not break close handling */ }
  });
  ws.on('error', (e) => {
    // The error preceding a 1006 (ECONNRESET etc.) is the other
    // half of the evidence. Baileys also handles this event;
    // an extra listener does not consume it. Cap at 2 lines.
    if (++errors > 2) return;
    try {
      logFn(`ws error: ${sanitizeLogText((e && (e.code || e.message)) || 'unknown')}`);
    } catch (err) { /* ignore */ }
  });
  return true;
}
/**
 * Connect with in-daemon reconnect: transient failures back off
 * (2s..60s, reset only after 60s stable - N9) and retry; terminal
 * codes (440/403/loggedOut, repeated 500) notify and stop (N9/R1).
 * onSock(sock|null, connected) tracks the current socket.
 * Resolves with the first connected socket; rejects if a terminal
 * disconnect happens before first connect, exits(1) after it
 * (heartbeat then goes stale and the hook alerts - N4).
 */
async function connect({ onMessage, onSock, terminalMarker = false } = {}) {
  ensureData();
  const {
    default: makeWASocket, useMultiFileAuthState, fetchLatestBaileysVersion,
  } = require('@whiskeysockets/baileys');
  const qrcodeTerminal = require('qrcode-terminal');
  const QRCode = require('qrcode');
  let backoffMs = 2000;
  let connectedAt = null;
  let stableTimer = null;
  let streak500 = 0; let first500At = null; // R1/S3
  let streak515 = 0; // R8
  const alerter = createConnectionAlerter({});

  return new Promise((resolve, reject) => {
    let settled = false;
    let retryTimer = null;
    const scheduleRetry = (why, immediate = false) => {
      if (retryTimer) return; // one pending retry, never two attempts
      const wait = immediate ? 0 : backoffMs;
      if (!immediate) backoffMs = Math.min(backoffMs * 2, 60000);
      log(`reconnecting in ${wait}ms (${why})`);
      retryTimer = setTimeout(() => {
        retryTimer = null;
        attempt().catch((e) => {
          alerter.recordFailure(`attempt failed: ${e.message}`);
          scheduleRetry(`attempt failed: ${e.message}`);
        });
      }, wait);
      if (retryTimer.unref) retryTimer.unref();
    };
    async function attempt() {
      // Deadline covers setup too: a hung auth/version fetch must
      // not wedge the daemon before a socket even exists. The
      // guard clears the timer if the attempt body throws, so a
      // stale deadline can never fire into a later attempt.
      let sock = null;
      const timeoutMs = attemptTimeoutMs();
      const guard = createAttemptGuard({
        timeoutMs,
        onTimeout: () => {
          const why = `connect attempt produced no open/close within ${timeoutMs}ms, terminating hung socket`;
          log(why);
          alerter.recordFailure(why);
          if (onSock) onSock(null, false);
          let how = null;
          try { how = terminateHungSocket(sock); }
          catch (e) { /* already gone */ }
          log(`hung socket termination via ${how || 'no socket to terminate'}`);
          scheduleRetry(why);
        },
      });
      return guard.run(async () => {
      const { state: authState, saveCreds } = await useMultiFileAuthState(AUTH_DIR);
      let version;
      try {
        ({ version } = await Promise.race([
          fetchLatestBaileysVersion(),
          new Promise((_, rej) => setTimeout(
            () => rej(new Error('version fetch timeout')), 10000)),
        ]));
      } catch (e) { /* default version */ }
      if (guard.dead) return; // deadline fired during setup; retry already queued
      sock = makeWASocket({ auth: authState, version, printQRInTerminal: false,
                            connectTimeoutMs: 20000 });
      attachWsCloseLogger(sock); // raw ws close code, see above
      sock.ev.on('creds.update', saveCreds);
      sock.ev.on('connection.update', async (u) => {
        if (guard.dead) return;
        try {
          const { connection, lastDisconnect, qr } = u;
          if (qr) {
            guard.onQr(); // pairing: QR rotation governs, deadline off
            log('QR ready: WhatsApp > Settings > Linked devices > Link a device, scan:');
            qrcodeTerminal.generate(qr, { small: true });
            try {
              await QRCode.toFile(QR_PNG, qr, { width: 512 });
              log(`QR PNG saved: ${QR_PNG}`);
            } catch (e) { log(`QR PNG save failed: ${e.message}`); }
          }
          if (connection === 'open') {
            guard.clearDeadline();
            connectedAt = Date.now();
            if (terminalMarker) clearTerminalStop(); // connected: superseded
            streak500 = 0; first500At = null;
            streak515 = 0;
            log(`WhatsApp connected as ${sock.user ? sock.user.id : 'unknown'}`);
            alerter.recordSuccess(); // R8: does not clear until stable
            if (stableTimer) clearTimeout(stableTimer);
            stableTimer = setTimeout(() => {
              backoffMs = backoffAfterStable(backoffMs, connectedAt, Date.now());
              alerter.recordStable();
            }, 60000);
            if (stableTimer.unref) stableTimer.unref();
            if (onSock) onSock(sock, true);
            if (!settled) { settled = true; resolve(sock); }
          }
          if (connection === 'close') {
            guard.markDead(); // duplicate close must not double-retry
            if (onSock) onSock(null, false);
            if (stableTimer) { clearTimeout(stableTimer); stableTimer = null; }
            backoffMs = backoffAfterStable(backoffMs, connectedAt, Date.now());
            connectedAt = null;
            const code = lastDisconnect && lastDisconnect.error &&
              lastDisconnect.error.output && lastDisconnect.error.output.statusCode;
            if (code === 500 && !first500At) first500At = Date.now();
            if (code !== 500) first500At = null;
            streak500 = next500Streak(streak500, code);
            streak515 = next515Streak(streak515, code);
            const cls = classifyDisconnect(code, streak500, first500At ? Date.now()-first500At : 0);
            if (cls.action === 'stop') {
              log(`terminal disconnect: ${cls.reason}`);
              // Only the watch daemon marks terminal stops; a
              // login/status terminal disconnect must not block
              // daemon auto-restart. writeTerminalStop falls back
              // to the heartbeat record if the marker write fails.
              let markerOk = true;
              if (terminalMarker) {
                markerOk = writeTerminalStop({ alert: cls.alert, code,
                                               reason: cls.reason });
              }
              notify({ type: cls.alert,
                       text: `WhatsApp 连接终止：${cls.reason}` +
                             (markerOk ? '' : '（terminal 标记写入失败，watchdog 可能自动重启，请人工检查）') });
              if (!settled) {
                settled = true;
                const err = new Error(cls.reason);
                err.exitCode = cls.exitCode || 1; // R8
                reject(err);
              } else process.exit(cls.exitCode || 1); // R8
              return;
            }
            if (cls.action === 'restart') {
              if (streak515 <= MAX_CONSECUTIVE_515) {
                scheduleRetry(cls.reason, true);
              } else {
                // R8: server keeps answering 515 - stop the
                // zero-interval loop and back off like a failure.
                alerter.recordFailure(
                  `515 restart loop (${streak515} consecutive), backing off`);
                scheduleRetry(`515 restart loop (${streak515} consecutive)`);
              }
              return;
            }
            alerter.recordFailure(cls.reason);
            scheduleRetry(cls.reason);
          }
        } catch (e) {
          log(`connection.update handler error: ${e.message}`);
        }
      });
      if (onMessage) {
        sock.ev.on('messages.upsert', ({ messages, type }) => {
          if (guard.dead || type !== 'notify') return;
          Promise.resolve(onMessage(sock, messages))
            .catch((e) => log(`message handling error: ${e.stack || e.message}`));
        });
      }
      });
    }
    attempt().catch((e) => {
      alerter.recordFailure(`initial attempt failed: ${e.message}`);
      scheduleRetry(`initial attempt failed: ${e.message}`);
    });
  });
}

function textOf(msg) {
  const m = msg.message || {};
  const u = unwrapMessage(m);
  return u.conversation ||
    (u.extendedTextMessage && u.extendedTextMessage.text) ||
    (u.imageMessage && u.imageMessage.caption) ||
    (u.videoMessage && u.videoMessage.caption) ||
    (u.documentMessage && u.documentMessage.caption) || '';
}

// ---------- commands ----------
async function cmdLogin() {
  const release = acquireSessionLockOrExit('log in', 'login'); // N11: hold, not just check
  try {
    log('login: waiting for QR scan / existing session...');
    const sock = await connect({});
    log(`logged in as ${sock.user && sock.user.id}; session persisted in ${AUTH_DIR}`);
    notify({ type: 'logged_in', text: 'WhatsApp 已登录，wa 工具可用（send/read/watch）。' });
    await sock.end(undefined);
  } finally { release(); }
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
    const release = acquireSessionLockOrExit('run an online status check', 'status');
    try {
      const sock = await connect({});
      console.log(`online check ok: ${sock.user && sock.user.id}`);
      await sock.end(undefined);
    } finally { release(); }
    process.exit(0);
  }
}

/**
 * Send via the watch daemon's queue (P0-1): never open a second
 * socket. Without a running daemon, fail loudly instead of kicking it.
 */
async function cmdSend(number, text, opts = {}) {
  if (number === '--cancel') {
    if (!text) { console.error('usage: wa send --cancel <queue-id>'); process.exit(2); }
    cancelSend(text.trim());
    console.log(`cancel requested for queued send ${text.trim()} ` +
                '(daemon writes a cancelled receipt if not yet sent)');
    return;
  }
  if (!number || !text) {
    console.error('usage: wa send [--advance <msgId>] [--force] <number> <text>');
    process.exit(2);
  }
  try { validateSendNumber(number); } catch (e) {
    console.error(e.message); process.exit(2);
  }
  const pid = watchPid();
  if (!pid) {
    console.error('wa watch is not running, so there is no daemon to send through.');
    console.error('Start it first: ./run.sh start   (wa send never opens its own connection -');
    console.error('a second socket on the same session would kick the daemon and may lose messages.)');
    process.exit(3);
  }
  // T2: --advance must name the pending proposal msgId the agent saw;
  // no pending / mismatched msgId refuses enqueue (nothing sent).
  const advanceMsgId = opts.advanceMsgId || null;
  if (advanceMsgId) {
    const rule = ruleForNumber(loadRules(), number);
    const pending = rule && (loadState().pendingStages || {})[rule.name];
    if (!pending) {
      console.error(`--advance ${advanceMsgId}: no pending proposal for ${number}; refusing to enqueue`);
      process.exit(2);
    }
    if (pending.msgId !== advanceMsgId) {
      console.error(`--advance ${advanceMsgId}: pending proposal is ${pending.msgId} ` +
        '(a newer message arrived); re-read it before advancing. Refusing to enqueue.');
      process.exit(2);
    }
  }
  const rec = enqueueSend(number, text, SEND_QUEUE, Date.now(),
                          { advanceMsgId, force: !!opts.force });
  console.log(`queued send ${rec.id} to ${rec.number} via watch daemon (pid ${pid}), waiting for receipt...`);
  const timeoutMs = parseInt(process.env.WA_SEND_TIMEOUT_MS, 10) || 60000;
  const result = await waitSendResult(rec.id, { timeoutMs });
  if (!result) {
    // N2: cancel on timeout so a later retry cannot double-send.
    cancelSend(rec.id);
    console.error(`no receipt within ${timeoutMs}ms; queued send ${rec.id} marked ` +
                  'cancelled (it will not be sent late; if it was already in ' +
                  'flight it may still land - check data/wa.log before retrying).');
    process.exit(4);
  }
  if (!result.ok) {
    console.error(`send failed: ${result.error}`);
    process.exit(1);
  }
  log(`sent to ${rec.number} (message ${result.messageId}): ${JSON.stringify(text)}`);
  process.exit(0);
}

async function cmdCheck(number) {
  if (!number) { console.error('usage: wa check <number>'); process.exit(2); }
  try { validateSendNumber(number); } catch(e){ console.error(e.message); process.exit(2); }
  const pid = watchPid();
  if (!pid) { console.error('wa watch is not running'); process.exit(3); }
  const rec = { id: crypto.randomUUID(), at: ts(), number: validateSendNumber(number) };
  appendJsonl(CHECK_QUEUE, rec);
  const result = await waitSendResult(rec.id, { resultsFile: CHECK_RESULTS, timeoutMs: 30000 });
  if (!result) { console.error('no check result within 30s'); process.exit(4); }
  console.log(JSON.stringify(result));
  // T5/T6: exists=0, definite not-on-WhatsApp=1, unknown/error=5
  process.exit(result.exists ? 0 : (result.exists === false ? 1 : 5));
}
function printMessages(list) {
  // Merge media_update rows into their original message (pending ->
  // ready/failed with path); update rows themselves are not printed.
  const byId = new Map(list.filter((m)=>!m.mediaUpdateFor).map((m)=>[m.id,m]));
  for (const u of list) if (u.mediaUpdateFor && byId.has(u.mediaUpdateFor)) {
    const orig = byId.get(u.mediaUpdateFor);
    orig.media = u.media; orig.mediaError = u.mediaError;
  }
  list = list.filter((m)=>!m.mediaUpdateFor);
  if (!list.length) { console.log('(no stored messages)'); return; }
  for (const m of list) {
    const mediaNote = m.media
      ? ` [media:${m.media.type}${m.media.path ? ' ' + m.media.path : ''}]` +
        (m.mediaError ? ` [mediaError: ${m.mediaError}]` : '')
      : '';
    console.log(`${m.at} ${m.fromMe ? '->' : '<-'} ${m.number} ${JSON.stringify(m.text || '(non-text)')}${mediaNote}`);
  }
}
function cmdInbox(limit) { printMessages(readStore().slice(-limit)); }
function cmdRead(number, limit) {
  const lidArg = /^lid:(\d+)$/.exec(String(number||'').trim());
  const n = lidArg ? lidArg[1] : normalizeNumber(number);
  const map = loadLidMap(); // T1: phone <-> LID both find the thread
  const phone = map.byLid[n] || n;
  const lid = map.byNumber[phone] ? numberOfJid(map.byNumber[phone]) : null;
  printMessages(readStore().filter((m) =>
    m.number === phone || m.number === n || m.number === 'lid:' + n ||
    (lid && (m.lid === lid || m.number === lid))).slice(-limit));
}

function cmdRules(sub, arg, arg2) {
  if (sub === 'init') {
    ensureData();
    if (fs.existsSync(RULES_FILE)) { console.log(`already exists: ${RULES_FILE}`); return; }
    fs.copyFileSync(path.join(DIR, 'rules.example.json'), RULES_FILE);
    console.log(`created ${RULES_FILE} from rules.example.json (example rule, auto-reply OFF)`);
    return;
  }
  const { rules, error } = loadRulesStrict();
  if (error) { // N8: loud, never silent 0 rules
    console.error(`RULES ERROR: ${error}`);
    process.exit(1);
  }
  if (sub === 'confirm' || sub === 'reset') {
    const rule = rules.find((r) => r.name === arg);
    if (!rule) {
      console.error(`no rule named ${JSON.stringify(arg)}; known: ` +
                    (rules.map((r) => r.name).join(', ') || '(none)'));
      process.exit(2);
    }
    const state = loadState();
    if (sub === 'confirm') {
      const pending0 = (state.pendingStages || {})[rule.name];
      const stage = confirmPendingStage(state, rule, arg2 || null); // T2 msgId-bound
      if (!stage) {
        console.log(pending0 && arg2 && pending0.msgId !== arg2
          ? `rule ${rule.name}: pending proposal is ${pending0.msgId}, not ${arg2}; NOT advanced (re-read first)`
          : `rule ${rule.name}: no pending proposed stage to confirm ` +
            `(current: ${state.ruleStages[rule.name] || rule.initialStage})`);
        if (pending0 && arg2 && pending0.msgId !== arg2) process.exit(2);
        return;
      }
      saveState(state);
      console.log(`rule ${rule.name}: stage advanced to ${stage}`);
    } else {
      if (arg2 && !(rule.stages || {})[arg2]) {
        console.error(`rule ${rule.name} has no stage ${JSON.stringify(arg2)}; ` +
                      `stages: ${Object.keys(rule.stages || {}).join(', ')}`);
        process.exit(2);
      }
      const stage = resetRuleStage(state, rule, arg2);
      saveState(state);
      console.log(`rule ${rule.name}: stage reset to ${stage} (pending proposal cleared)`);
    }
    return;
  }
  if (!rules.length) { console.log(`no rules in ${RULES_FILE} (run: wa rules init)`); return; }
  const state = loadState();
  for (const r of rules) {
    const pending = (state.pendingStages || {})[r.name];
    console.log(`${r.name} number=${normalizeNumber(r.number)} ` +
                `autoReply=${r.autoReply === true ? 'ON' : 'off'} ` +
                `stage=${state.ruleStages[r.name] || r.initialStage || 'confirm'}` +
                (pending ? ` pending->${pending.proposedNextStage}` : '') +
                ` stages=${Object.keys(r.stages || {}).join(',')}`);
  }
  const errors = validateRules(rules);
  for (const e of errors) console.log(`RULE ERROR: ${e}`);
}

/** T6: drop check queue/results older than maxAgeMs. */
function compactCheckFiles(opts = {}) { // U6 same lock discipline as send files
  const lockBase = (opts.queueFile || CHECK_QUEUE) + '.compact.lock';
  return withFileLock(lockBase, () => compactCheckFilesLocked(opts));
}
function compactCheckFilesLocked({ queueFile = CHECK_QUEUE, resultsFile = CHECK_RESULTS,
                             maxAgeMs = 24*60*60*1000, now = Date.now() } = {}) {
  let dropped = 0;
  for (const file of [queueFile, resultsFile]) {
    const rows = readJsonl(file);
    const keep = rows.filter((r)=> now - (Date.parse(r.at)||now) <= maxAgeMs);
    if (keep.length !== rows.length) {
      dropped += rows.length - keep.length;
      fs.writeFileSync(file, keep.map((r)=>JSON.stringify(r)).join('\n') +
        (keep.length ? '\n' : ''), { mode:0o600 });
    }
  }
  return { dropped };
}

async function cmdWatch() {
  const daemonStartedAt = Date.now(); // S6/R6 at process start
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
    if (isRetryRequestBadRequest(e)) {
      // Message with no session: Baileys' internal retry
      // request was rejected. One undecryptable message, daemon
      // unaffected - log only, no daemon_error spam per reconnect.
      log('ignored sendRetryRequest bad-request (message without session, retry request rejected)');
      return;
    }
    log(`unhandledRejection (daemon stays up): ${(e && e.stack) || e}`);
    notify({ type: 'daemon_error', text: `wa watch 内部异常（守护进程继续运行）：${(e && e.message) || e}` });
  });
  // Uncaught exception: state is unknown - notify and exit so the
  // heartbeat goes stale and the hook alerts (N4) instead of limping.
  process.on('uncaughtException', (e) => {
    log(`uncaughtException, exiting: ${(e && e.stack) || e}`);
    try {
      notify({ type: 'daemon_error',
               text: `wa watch 未捕获异常已退出，需重启：${(e && e.message) || e}` });
    } catch (err) { /* heartbeat staleness is the backstop */ }
    cleanup();
    process.exit(1);
  });

  // N8: unparseable rules.json refuses startup (loud, not 0 rules).
  clearTerminalStop(); // fresh start supersedes an old terminal stop
  const { rules, error: rulesError } = loadRulesStrict();
  if (rulesError) {
    log(`RULES ERROR, refusing to start: ${rulesError}`);
    const markerOk = writeTerminalStop({ alert: 'rule_error',
                                         reason: rulesError });
    notify({ type: 'rule_error',
             text: `rules.json 解析失败，watch 拒绝启动：${rulesError}` +
                   (markerOk ? '' : '（terminal 标记写入失败，watchdog 可能自动重启，请人工检查）') });
    cleanup();
    process.exit(1);
  }
  const state = loadState();
  const stored = readStore();
  const storedIds = new Set(stored.map((m) => m.id));
  log(`watch starting (pid ${process.pid}); ${rules.length} rule(s): ` +
      (rules.map((r) => `${r.name}(${normalizeNumber(r.number)}, autoReply=${r.autoReply === true ? 'ON' : 'off'})`).join(', ') || '(none)'));
  log('all new messages stored + notified; auto-reply only for rules with autoReply:true');
  const ruleErrors = validateRules(rules);
  for (const e of ruleErrors) {
    log(`RULE ERROR: ${e}`);
    notify({ type: 'rule_error', text: `规则配置错误：${e}` });
  }

  const incomingRetryQueue = []; // R3: store-failed raw messages
  const lidMap = loadLidMap(); // T1/T4 mapping+lookup cache
  const persistLidMap = () => { try { saveLidMap(lidMap); }
    catch(e){ log(`lid-map save failed: ${e.message}`); } };
  // Seed cache from stored @lid rows that already resolved + sent rows
  for (const m of stored) if (!m.fromMe && m.lid && m.number && m.number !== m.lid && !String(m.number).startsWith('lid:'))
    rememberMapping(lidMap, m.number, m.lid + '@lid');
  const checkLimiter = createRateLimiter(CHECK_PER_HOUR, 60*60*1000); // T4
  const firstContactLimiter = createRateLimiter(FIRST_CONTACT_PER_DAY, 24*60*60*1000);
  // U2: persisted across restarts (lid-map firstContacts timestamps)
  for (const t of (lidMap.firstContacts||[])) if (Date.now()-t < 24*60*60*1000) firstContactLimiter.record(t);
  const recordFirstContact = () => { const now=Date.now(); firstContactLimiter.record(now);
    lidMap.firstContacts = [...(lidMap.firstContacts||[]), now].filter((t)=>now-t<24*60*60*1000); persistLidMap(); };
  const knownNumbers = new Set(stored.map((m)=>m.number).filter((n)=>n && !String(n).startsWith('lid:')));
  const knownLids = new Set(stored.flatMap((m)=>[m.lid,
    String(m.number||'').startsWith('lid:') ? m.number.slice(4) : null]).filter(Boolean));
  let currentSock = null;
  let connected = false;
  let lastConnectedAt = null;
  let disconnectedSince = ts();

  const clearDeliveredPendingNotify = (deliveredMsgIds) => {
    if (!deliveredMsgIds || !deliveredMsgIds.length) return;
    const before = (state.pendingNotifyIds || []).length;
    state.pendingNotifyIds = (state.pendingNotifyIds || [])
      .filter((x) => !deliveredMsgIds.includes(x));
    if (state.pendingNotifyIds.length !== before) saveState(state);
  };
  const runReconcile = (label) => {
    reloadState(state);
    const resent = reconcileNotifications({
      stored: readStore(), seenIds: state.seenIds,
      notifications: readJsonl(NOTIFY_QUEUE), notifyFn: notify,
      rules, state, saveStateFn: () => saveState(state),
      pendingNotifyIds: state.pendingNotifyIds, lidMap,
      skipIds: pendingNotifyMsgIds() });
    if (resent) log(`${label} reconciliation re-notified ${resent} message(s)`);
    return resent;
  };
  const runMediaRecovery = (label, staleMs) => {
    const n = recoverPendingMedia({ stored: readStore(),
      storeFn: storeMessage, notifyFn: notify, staleMs, logFn: log });
    if (n) log(`${label} pending-media recovery marked ${n} download(s) failed`);
    return n;
  };

  // N3/R3/R4: deliver persisted+memory notify retries, then reconcile
  // stored-but-never-notified messages (24h window), before connecting.
  try {
    const r = retryPendingNotifications({});
    clearDeliveredPendingNotify(r.deliveredMsgIds);
    if (r.delivered || r.remaining) {
      log(`notify retry on startup: delivered=${r.delivered} remaining=${r.remaining}`);
    }
    runReconcile('startup');
    // No download from a previous process can still be running.
    runMediaRecovery('startup', 0);
  } catch (e) { log(`startup notify reconciliation failed: ${e.message}`); }
  try { compactSendFiles({}); } catch (e) { log(`send file compaction failed: ${e.message}`); }

  // N4/R7: heartbeat carries connection state for the external hook.
  const beat = () => { try {
    writeHeartbeat(HEARTBEAT_FILE, { connected, lastConnectedAt,
                                     disconnectedSince });
  } catch (e) { log(`heartbeat write failed: ${e.message}`); } };
  beat();
  setInterval(beat, 30000);
  // R3: periodic notify flush + incoming retry + reconciliation,
  // not only at startup (a long-running daemon must self-heal).
  setInterval(async () => {
    try {
      const r = retryPendingNotifications({});
      clearDeliveredPendingNotify(r.deliveredMsgIds);
    } catch (e) { log(`notify retry failed: ${e.message}`); }
    if (incomingRetryQueue.length) {
      const batch = incomingRetryQueue.splice(0, incomingRetryQueue.length);
      for (const msg of batch) {
        try {
          await handleIncoming(msg, {
            rules, state, storedIds, store: storeMessage, notify, log,
            saveState: () => saveState(state), send: sendViaSock,
            lidMap, saveLidMap: persistLidMap, downloadMedia: downloadMediaViaSock,
            retryQueue: incomingRetryQueue });
        } catch (e) {
          log(`incoming retry failed: ${e.message}`);
          if (!incomingRetryQueue.some((m) => m.key.id === msg.key.id)) {
            incomingRetryQueue.push(msg);
          }
        }
      }
    }
    try { runReconcile('periodic'); }
    catch (e) { log(`periodic reconciliation failed: ${e.message}`); }
    try { runMediaRecovery('periodic'); } // stale pending only
    catch (e) { log(`periodic pending-media recovery failed: ${e.message}`); }
  }, 30000);
  setInterval(() => {
    try { compactSendFiles({}); } catch (e) {
      log(`send file compaction failed: ${e.message}`); }
  }, 60 * 60 * 1000);

  // Media download via Baileys; reuploadRequest lets WhatsApp
  // re-upload expired media. Timeout race: a hung download must not
  // wedge message handling (failure is recorded, message proceeds).
  // Stream (never buffer): downloadInboundMedia counts chunks and
  // destroys the stream past the cap. ctx.logger is REQUIRED by
  // Baileys on the re-upload path (ctx.logger.info) - omitting it
  // crashed expired-media downloads.
  const mediaLogger = { info:(o,m)=>log(`media: ${m||''}`),
    warn:(o,m)=>log(`media warn: ${m||''}`),
    error:(o,m)=>log(`media error: ${m||''}`),
    debug:()=>{}, trace:()=>{}, fatal:(o,m)=>log(`media fatal: ${m||''}`),
    child:()=>mediaLogger };
  const downloadMediaViaSock = async (msg) => {
    if (!currentSock) throw new Error('WhatsApp not connected');
    const { downloadMediaMessage } = require('@whiskeysockets/baileys');
    return downloadMediaMessage(msg, 'stream', {},
      { reuploadRequest: currentSock.updateMediaMessage,
        logger: mediaLogger });
  };
  const sendViaSock = async (jid, text, opts = {}) => {
    if (!currentSock || !connected) throw new Error('WhatsApp not connected');
    // First-contact: resolve via onWhatsApp (exists + jid/lid); blind
    // PN-jid sends get server 400 for LID-addressed numbers.
    // T4: cached mapping skips the query; T3: 10s lookup timeout and
    // cancel/TTL re-check before the actual send; T5: unknown != absent.
    let targetJid = jid;
    const number = numberOfJid(jid);
    // U2: first-contact cap applies on cache hits too (no bypass).
    // lid: sends count too: an unmapped LID we have never stored a
    // message from is a first contact, not a cap bypass.
    const firstContact = (jid.endsWith('@s.whatsapp.net') && !knownNumbers.has(number)) ||
      (jid.endsWith('@lid') && !knownLids.has(number));
    if (firstContact && !firstContactLimiter.allow()) {
      const err = new Error(`first-contact rate limit (${FIRST_CONTACT_PER_DAY}/day) reached; not sent`);
      err.code = 'rate_limited'; throw err;
    }
    // U7: mapping cache expires after 30d -> re-query.
    const cacheFresh = lidMap.checkedAt[number] &&
      Date.now() - Date.parse(lidMap.checkedAt[number]) < 30*24*60*60*1000;
    if (jid.endsWith('@s.whatsapp.net') && lidMap.byNumber[number] && cacheFresh) {
      targetJid = lidMap.byNumber[number]; // T4 cache hit, no query
      if (firstContact) recordFirstContact();
    } else if (jid.endsWith('@s.whatsapp.net') && currentSock.onWhatsApp) {
      let res;
      try { res = await lookupOnWhatsApp(currentSock, jid); }
      catch (e) { if (!e.code) e.code='lookup_failed'; throw e; }
      lidMap.checkedAt[number] = ts(); persistLidMap();
      const { status, hit } = interpretOnWhatsApp(res);
      if (status === 'not_on_whatsapp') {
        const err=new Error(`number ${number} is not on WhatsApp (onWhatsApp: no account)`);
        err.code='not_on_whatsapp'; throw err;
      }
      if (status === 'unknown') {
        const err=new Error(`onWhatsApp lookup for ${number} returned no result ` +
          '(throttled/transient, NOT proof of no account); not sent, retry later');
        err.code='lookup_unknown'; throw err;
      }
      targetJid = hit.lid || hit.jid || jid;
      if (hit.lid && rememberMapping(lidMap, number, hit.lid)) persistLidMap();
      if (firstContact) recordFirstContact();
      log(`onWhatsApp ${number} exists, sending to ${targetJid}`);
    }
    // T3: a cancel/TTL expiry during lookup must stop the send.
    if (opts.isCancelled && opts.isCancelled()) {
      const err = new Error('cancelled/expired during lookup; not sent');
      err.code = 'cancelled'; throw err;
    }
    // R7: a hung sendMessage must not wedge drain forever. Timeout
    // does not cancel the underlying send - it may still land, so
    // the error says so and dedup guards an immediate identical retry.
    let timer;
    try {
      const sent = await Promise.race([
        currentSock.sendMessage(targetJid, { text }),
        new Promise((_, reject) => {
          timer = setTimeout(() => { const e=new Error(
            `sendMessage timed out after ${SEND_SOCKET_TIMEOUT_MS}ms ` +
            '(message may still have landed; check before retrying)');
            e.uncertain = true; reject(e); }, SEND_SOCKET_TIMEOUT_MS);
        }),
      ]);
      if (jid.endsWith('@s.whatsapp.net')) knownNumbers.add(number); // U7 after success
      if (jid.endsWith('@lid')) { knownLids.add(number);
        if (firstContact) recordFirstContact(); }
      return sent.key.id;
    } catch (e) {
      if (/bad-request/i.test(e.message||'')) {
        const err = new Error(`WhatsApp server rejected send (400 bad-request) to ${targetJid}: ` +
          'number may not accept first contact from this account, or addressing (LID) mismatch');
        err.code = 'bad_request'; throw err;
      }
      throw e;
    } finally { clearTimeout(timer); }
  };
  // R5: a successful manual send advances the pending stage ONLY
  // when explicit (--advance or exact suggestedReply text).
  const onSent = async (rec) => {
    const rule = ruleForNumber(rules, rec.number);
    if (!rule) return;
    reloadState(state);
    const pending = (state.pendingStages || {})[rule.name];
    if (!shouldAdvanceOnSent(pending, rec)) {
      if (rec.advanceMsgId) { // T2: mismatch is loud, never silent
        log(`rule ${rule.name}: --advance ${rec.advanceMsgId} did NOT advance ` +
            `(pending=${pending ? pending.msgId : 'none'})`);
        notify({ type:'advance_mismatch', number: rec.number, rule: rule.name,
                 msgId: rec.advanceMsgId,
                 text:`规则 ${rule.name} 推进未生效：--advance ${rec.advanceMsgId} 与当前 pending ` +
                      `${pending ? pending.msgId : '(无)'} 不一致，阶段未推进` });
      } else if (pending) {
        log(`rule ${rule.name}: send succeeded but stage NOT advanced ` +
            '(not --advance and text != suggestedReply; use wa rules confirm)');
      }
      return;
    }
    const stage = confirmPendingStage(state, rule);
    if (stage) {
      saveState(state);
      log(`rule ${rule.name}: stage advanced to ${stage} after explicit send`);
      notify({ type: 'stage_advanced', number: rec.number, rule: rule.name,
               nextStage: stage, stageAdvanced: true,
               text: `规则 ${rule.name} 阶段已推进到 ${stage}（显式 send 推进）` });
    }
  };

  // Send-queue drain loop: the daemon is the only sender (P0-1).
  let draining = false;
  const drain = async () => {
    if (draining) return;
    draining = true;
    try {
      await drainSendQueue({ send: sendViaSock, store: storeMessage,
                             isConnected: () => connected && !!currentSock,
                             onSent, daemonStartedAt });
    } catch (e) {
      log(`send queue drain error: ${e.message}`);
    } finally { draining = false; }
  };
  setInterval(drain, 1000);
  let checking = false; // T6: no re-entry while a query is outstanding
  const checkAttempts = new Map(); const abandonedChecks = new Set(); // U5
  const drainChecks = async () => {
    if (!currentSock || !connected || checking) return;
    checking = true;
    try {
      const done = new Set(readJsonl(CHECK_RESULTS).map((r)=>r.id));
      for (const rec of readJsonl(CHECK_QUEUE)) {
        if (done.has(rec.id) || abandonedChecks.has(rec.id)) continue; // U5 truly give up
        const queuedAt = Date.parse(rec.at) || Date.now();
        let out;
        if (Date.now() - queuedAt > CHECK_TTL_MS) { // T6 TTL
          out = { id:rec.id, at:ts(), number:rec.number, exists:null,
                  error:'check expired in queue (TTL), not queried' };
        } else if (lidMap.byNumber[rec.number] && lidMap.checkedAt[rec.number] && Date.now()-Date.parse(lidMap.checkedAt[rec.number])<30*24*60*60*1000) { // T4 cache, U7 30d expiry
          out = { id:rec.id, at:ts(), number:rec.number, exists:true,
                  jid:jidOf(rec.number), lid:lidMap.byNumber[rec.number],
                  cached:true };
        } else if (!checkLimiter.allow()) { // T4 rate cap
          out = { id:rec.id, at:ts(), number:rec.number, exists:null,
                  error:`wa check rate limit (${CHECK_PER_HOUR}/hour) reached; retry later` };
        } else {
          checkLimiter.record();
          try {
            const res = await lookupOnWhatsApp(currentSock, jidOf(rec.number));
            lidMap.checkedAt[rec.number] = ts(); persistLidMap();
            const { status, hit } = interpretOnWhatsApp(res); // T5
            if (status === 'exists') {
              if (hit.lid && rememberMapping(lidMap, rec.number, hit.lid)) persistLidMap();
              out = { id:rec.id, at:ts(), number:rec.number, exists:true,
                      jid:hit.jid||jidOf(rec.number), lid:hit.lid||null };
            } else if (status === 'not_on_whatsapp') {
              out = { id:rec.id, at:ts(), number:rec.number, exists:false,
                      jid:jidOf(rec.number), lid:null };
            } else {
              out = { id:rec.id, at:ts(), number:rec.number, exists:null,
                      error:'lookup returned no result (throttled/transient); retry later' };
            }
          } catch (e) {
            out = { id:rec.id, at:ts(), number:rec.number, exists:null, error:e.message };
          }
        }
        try { appendJsonl(CHECK_RESULTS, out); checkAttempts.delete(rec.id); }
        catch(e){ // T6: bounded retry, then give up loudly
          const n = (checkAttempts.get(rec.id)||0) + 1;
          checkAttempts.set(rec.id, n);
          log(`check result write failed (${n}/5): ${e.message}`);
          if (n >= 5) { checkAttempts.delete(rec.id); abandonedChecks.add(rec.id);
            notify({ type:'daemon_error',
                     text:`wa check 结果写失败 5 次已放弃（id=${rec.id}）：${e.message}` }); }
          break;
        }
      }
      // T6: prune queue/results older than a day
      try { compactCheckFiles({}); } catch(e){ log(`check compaction failed: ${e.message}`); }
    } finally { checking = false; }
  };
  setInterval(()=>{ drainChecks().catch((e)=>log(`check drain error: ${e.message}`)); }, 1000);

  await connect({
    terminalMarker: true,
    onSock: (sock, isConnected) => {
      currentSock = sock;
      connected = isConnected;
      if (isConnected) {
        lastConnectedAt = ts();
        disconnectedSince = null;
        drain(); // flush anything queued while offline
      } else if (!disconnectedSince) {
        disconnectedSince = ts();
      }
      beat(); // R7: heartbeat reflects connection state immediately
    },
    onMessage: async (sock, messages) => {
      reloadState(state); // pick up CLI confirm/reset edits (N6)
      for (const msg of messages) {
        if (!msg.message) continue;
        const jid = msg.key.remoteJid || '';
        if (jid.endsWith('@g.us') || jid === 'status@broadcast') continue;
        try {
          await handleIncoming(msg, {
            rules, state, storedIds,
            store: storeMessage, notify, log,
            saveState: () => saveState(state),
            send: sendViaSock, retryQueue: incomingRetryQueue,
            lidMap, saveLidMap: persistLidMap, downloadMedia: downloadMediaViaSock,
          });
        } catch (e) {
          log(`message handling error: ${e.stack || e.message}`);
          notify({ type: 'daemon_error',
                   text: `消息处理异常（未标 seen，对账会补发）：${e.message}` });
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
    try { acquireWatchLock(lockFile); } catch (e) { secondThrew = /already (running|holds)/.test(e.message); }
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


  console.log('\n-- N1/N2: receipt failure never resends; TTL/cancel/dedup --');
  const tmp2 = fs.mkdtempSync(path.join(require('os').tmpdir(), 'wa-dryrun2-'));
  try {
    const q2 = path.join(tmp2, 'q.jsonl'), r2f = path.join(tmp2, 'r.jsonl');
    const c2 = path.join(tmp2, 'c.jsonl');
    const mem = new Map();
    const haltSt = createReceiptHaltState();
    let sendCount = 0, alerts = 0;
    const recA = enqueueSend('+20 123 456 7890', 'receipt-fail hello', q2);
    const dA = await drainSendQueue({ queueFile: q2, resultsFile: r2f, cancelsFile: c2,
      memory: mem, haltState: haltSt, logFn: () => {},
      notifyFn: () => { alerts++; return true; },
      send: async () => { sendCount++; return 'mA'; },
      store: () => { throw new Error('store boom'); }, // store fail must not resend
      appendResult: () => { throw new Error('disk full'); } });
    check('N1 receipt write failure halts drain + alerts',
          dA.halted && alerts === 1 && sendCount === 1);
    // R2: immediate re-drain is halted (backoff), no second alert
    const dAhalt = await drainSendQueue({ queueFile: q2, resultsFile: r2f,
      cancelsFile: c2, memory: mem, haltState: haltSt, logFn: () => {},
      notifyFn: () => { alerts++; return true; },
      send: async () => { sendCount++; return 'mAx'; }, store: () => {},
      appendResult: () => { throw new Error('still full'); } });
    check('R2 halted drain backs off, alerts only once, never resends',
          dAhalt.halted && alerts === 1 && sendCount === 1);
    const dA2 = await drainSendQueue({ queueFile: q2, resultsFile: r2f, cancelsFile: c2,
      memory: mem, haltState: haltSt, now: Date.now() + RECEIPT_RETRY_MS + 1000,
      logFn: () => {}, notifyFn: () => true,
      send: async () => { sendCount++; return 'mA2'; }, store: () => {} });
    check('N1 next drain writes owed receipt, never resends',
          sendCount === 1 && dA2.sent === 0 &&
          readJsonl(r2f).some((r) => r.id === recA.id && r.ok));

    const old = enqueueSend('+20 123 456 7890', 'stale hello', q2,
                            Date.now() - SEND_TTL_MS - 1000);
    const dOld = await drainSendQueue({ queueFile: q2, resultsFile: r2f, cancelsFile: c2,
      memory: mem, haltState: haltSt, logFn: () => {}, notifyFn: () => true,
      send: async () => { sendCount++; return 'x'; }, store: () => {} });
    const oldReceipt = readJsonl(r2f).find((r) => r.id === old.id);
    check('N2 expired queue entry not sent, expired receipt written',
          dOld.expired === 1 && sendCount === 1 &&
          !!oldReceipt && !oldReceipt.ok && oldReceipt.expired);

    const recC = enqueueSend('+20 123 456 7890', 'cancel me', q2);
    cancelSend(recC.id, c2);
    const dC = await drainSendQueue({ queueFile: q2, resultsFile: r2f, cancelsFile: c2,
      memory: mem, haltState: haltSt, logFn: () => {}, notifyFn: () => true,
      send: async () => { sendCount++; return 'x'; }, store: () => {} });
    check('N2 cancelled entry not sent',
          dC.cancelled === 1 && sendCount === 1 &&
          readJsonl(r2f).some((r) => r.id === recC.id && r.cancelled));

    const dup1 = enqueueSend('+20 123 456 7890', 'same text', q2);
    const dup2 = enqueueSend('+20 123 456 7890', 'same text', q2);
    const dDup = await drainSendQueue({ queueFile: q2, resultsFile: r2f, cancelsFile: c2,
      memory: mem, haltState: haltSt, logFn: () => {}, notifyFn: () => true,
      send: async () => { sendCount++; return 'mDup'; }, store: () => {} });
    check('N2 identical number+text deduped within window',
          dDup.sent === 1 && dDup.deduped === 1 &&
          readJsonl(r2f).some((r) => r.id === dup2.id && r.deduped));

    let numberThrew = false;
    try { enqueueSend('', 'hi', q2); } catch (e) { numberThrew = /invalid phone/.test(e.message); }
    check('N12 empty/invalid number rejected at enqueue', numberThrew);

    // N12 compaction drops old receipted entries, keeps recent
    const q3 = path.join(tmp2, 'q3.jsonl'), r3 = path.join(tmp2, 'r3.jsonl');
    const c3 = path.join(tmp2, 'c3.jsonl');
    const oldRec = enqueueSend('+20 123 456 7890', 'ancient', q3, Date.now() - 48 * 3600e3);
    appendJsonl(r3, { id: oldRec.id, at: new Date(Date.now() - 48 * 3600e3).toISOString(), ok: true });
    const newRec = enqueueSend('+20 123 456 7890', 'recent', q3);
    const comp = compactSendFiles({ queueFile: q3, resultsFile: r3, cancelsFile: c3 });
    check('N12 compaction drops old receipted, keeps recent pending',
          comp.dropped === 1 && readJsonl(q3).length === 1 &&
          readJsonl(q3)[0].id === newRec.id && readJsonl(r3).length === 0);
  } finally { fs.rmSync(tmp2, { recursive: true, force: true }); }

  console.log('\n-- N3/N5: notify retry persistence, seq/msgId, reconcile --');
  const tmp3 = fs.mkdtempSync(path.join(require('os').tmpdir(), 'wa-dryrun3-'));
  try {
    const nq = path.join(tmp3, 'notifications.jsonl');
    const nr = path.join(tmp3, 'notify-retry.jsonl');
    const blockedQueue = path.join(tmp3, 'blocked'); // a directory: append fails
    fs.mkdirSync(blockedQueue);
    const okRetry = notifyTo({ type: 'message', msgId: 'mm1', number: '201234567890',
                               text: 'hi' },
                             { queueFile: blockedQueue, retryFile: nr, logFn: () => {} });
    check('N3 notify queue failure persists to retry file (durable)',
          okRetry && readJsonl(nr).length === 1);
    const retryRec = readJsonl(nr)[0];
    check('N5 retry entry carries msgId + seq',
          retryRec.msgId === 'mm1' && typeof retryRec.seq === 'number');
    const delivered = retryPendingNotifications({ queueFile: nq, retryFile: nr, logFn: () => {} });
    check('N3 retry delivers into queue and clears retry file',
          delivered.delivered === 1 && delivered.remaining === 0 &&
          readJsonl(nq).length === 1 && readJsonl(nr).length === 0);
    notifyTo({ type: 'message', msgId: 'mm2', text: 'two' },
             { queueFile: nq, retryFile: nr, logFn: () => {} });
    const seqs = readJsonl(nq).map((r) => r.seq);
    check('N5 seq is monotonic', seqs.length === 2 && seqs[1] > seqs[0],
          seqs.join(','));
    const resentList = [];
    const nowIso = new Date().toISOString();
    const oldIso = new Date(Date.now() - 48 * 3600e3).toISOString();
    const resent = reconcileNotifications({
      stored: [{ id: 'a', number: '1', text: 'lost', fromMe: false, at: nowIso },
               { id: 'b', number: '1', text: 'seen', fromMe: false, at: nowIso },
               { id: 'c', number: '1', text: 'notified', fromMe: false, at: nowIso },
               { id: 'd', number: '1', text: 'mine', fromMe: true, at: nowIso },
               { id: 'e', number: '1', text: 'ancient', fromMe: false, at: oldIso }],
      seenIds: ['b'],
      notifications: [{ msgId: 'c' }],
      notifyFn: (e) => { resentList.push(e); return true; } });
    check('N3/R4 reconcile only recent stored+unseen+unnotified, original time kept',
          resent === 1 && resentList[0].msgId === 'a' &&
          resentList[0].at === nowIso && resentList[0].reconciled === true);
  } finally { fs.rmSync(tmp3, { recursive: true, force: true }); }

  console.log('\n-- N4: heartbeat --');
  const tmp4 = fs.mkdtempSync(path.join(require('os').tmpdir(), 'wa-dryrun4-'));
  try {
    const hb = path.join(tmp4, 'heartbeat');
    check('N4 missing heartbeat is stale', isHeartbeatStale(hb));
    writeHeartbeat(hb);
    check('N4 fresh heartbeat is not stale', !isHeartbeatStale(hb));
    check('N4 old heartbeat is stale',
          isHeartbeatStale(hb, 5 * 60 * 1000, Date.now() + 6 * 60 * 1000));
    const term = path.join(tmp4, 'terminal-stop.json');
    check('watchdog terminal marker write returns true',
          writeTerminalStop({ alert: 'logged_out', code: 401,
                              reason: 'test' }, term) === true);
    const termRec = JSON.parse(fs.readFileSync(term, 'utf8'));
    check('watchdog terminal marker written',
          termRec.alert === 'logged_out' && termRec.code === 401 && !!termRec.at);
    clearTerminalStop(term);
    check('watchdog terminal marker cleared', !fs.existsSync(term));
    // Marker path unwritable (parent is a file): must fall back to
    // recording the terminal stop in the heartbeat, not lose it.
    const blocker = path.join(tmp4, 'blocker');
    fs.writeFileSync(blocker, 'x');
    const hb2 = path.join(tmp4, 'heartbeat2');
    check('watchdog terminal marker write failure falls back to heartbeat',
          writeTerminalStop({ alert: 'connection_replaced', code: 440,
                              reason: 'test' },
                            path.join(blocker, 'terminal-stop.json'),
                            hb2) === true &&
          JSON.parse(fs.readFileSync(hb2, 'utf8')).terminal === true);
    // Both marker and heartbeat unwritable: returns false so the
    // caller can say so in its alert instead of exiting silently.
    check('watchdog terminal marker+heartbeat failure returns false',
          writeTerminalStop({ alert: 'x', reason: 'test' },
                            path.join(blocker, 'terminal-stop.json'),
                            path.join(blocker, 'heartbeat')) === false);
  } finally { fs.rmSync(tmp4, { recursive: true, force: true }); }

  console.log('\n-- N6: notify-only stage does not auto-advance --');
  const state6 = { seenIds: [], ruleStages: {}, pendingStages: {}, history: [] };
  let entry6 = null;
  await handleIncoming(mkMsg('m6', cases[0][1]), { ...deps1, state: state6,
    storedIds: new Set(), notify: (e) => { entry6 = e; return true; } });
  check('N6 notification carries proposedNextStage, stageAdvanced=false',
        entry6.proposedNextStage === 'bargain' && entry6.stageAdvanced === false &&
        entry6.msgId === 'm6');
  check('N6 stage NOT advanced in notify-only',
        !state6.ruleStages[rule.name] &&
        state6.pendingStages[rule.name].proposedNextStage === 'bargain');
  check('N6 confirm advances to pending stage',
        confirmPendingStage(state6, rule) === 'bargain' &&
        state6.ruleStages[rule.name] === 'bargain');
  check('N6 reset returns to initial stage',
        resetRuleStage(state6, rule) === 'confirm' &&
        state6.ruleStages[rule.name] === 'confirm');
  const state6b = { seenIds: [], ruleStages: {}, pendingStages: {}, history: [] };
  await handleIncoming(mkMsg('m6b', cases[0][1]), { ...deps1, state: state6b,
    storedIds: new Set(), rules: [autoRule], notify: () => true,
    send: async () => 'sent6' });
  check('N6 auto-reply send success advances stage',
        state6b.ruleStages[rule.name] === 'bargain');
  const state6c = { seenIds: [], ruleStages: {}, pendingStages: {}, history: [] };
  await handleIncoming(mkMsg('m6c', cases[0][1]), { ...deps1, state: state6c,
    storedIds: new Set(), rules: [autoRule], notify: () => true,
    send: async () => { throw new Error('send boom'); } });
  check('N6 auto-reply send failure does NOT advance stage',
        !state6c.ruleStages[rule.name]);

  console.log('\n-- N7/N8: bad regex, rules parse failure, next validation --');
  const noneBad = { name: 'nonebad', number: '201234567890', autoReply: true,
    initialStage: 'confirm',
    stages: { confirm: { transitions: [
      { when: { any: ['hello'], none: ['[unclosed'] }, reply: 'auto!',
        next: 'done', note: 'bad none' },
    ], default: { reply: null, next: 'confirm', note: 'default' } },
    done: { transitions: [], default: { reply: null, next: 'done' } } } };
  const noneD = decide(noneBad, 'confirm', 'hello there');
  check('N7 bad regex in none => transition does not match, no auto-reply',
        noneD.next === 'confirm' && noneD.reply === null && noneD.errors.length >= 1);
  const errAuto = { name: 'errauto', number: '201234567890', autoReply: true,
    initialStage: 'confirm',
    stages: { confirm: { transitions: [
      { when: { any: ['[unclosed'] }, reply: 'x', next: 'done', note: 'bad' },
      { when: { any: ['hello'] }, reply: 'auto!', next: 'done', note: 'good' },
    ], default: { reply: null, next: 'confirm', note: 'default' } },
    done: { transitions: [], default: { reply: null, next: 'done' } } } };
  const errD = decide(errAuto, 'confirm', 'hello');
  check('N7 errors non-empty => never auto-reply (demoted to suggestion)',
        errD.reply === null && errD.suggestedReply === 'auto!' && errD.errors.length >= 1);
  const tmp5 = fs.mkdtempSync(path.join(require('os').tmpdir(), 'wa-dryrun5-'));
  try {
    const badJson = path.join(tmp5, 'rules.json');
    fs.writeFileSync(badJson, '{not json');
    const strict = loadRulesStrict(badJson);
    check('N8 unparseable rules.json is an explicit error, not 0 silent rules',
          !!strict.error && strict.rules.length === 0);
    const missing = loadRulesStrict(path.join(tmp5, 'nope.json'));
    check('N8 missing rules.json is fine (0 rules, no error)',
          !missing.error && missing.missing);
    const badNext = { name: 'badnext', number: '201234567890', initialStage: 'confirm',
      stages: { confirm: { transitions: [
        { when: { any: ['hi'] }, reply: null, next: 'nowhere', note: 'x' }],
        default: { reply: null, next: 'alsonowhere' } } } };
    const vErrs = validateRules([badNext]);
    check('N8 validateRules flags nonexistent next stages',
          vErrs.some((e) => /nowhere/.test(e)) && vErrs.some((e) => /alsonowhere/.test(e)),
          vErrs.join('; '));
  } finally { fs.rmSync(tmp5, { recursive: true, force: true }); }

  console.log('\n-- N9/N10: disconnect classification, backoff, alert throttle --');
  check('N9 440 stops (no reconnect fight)',
        classifyDisconnect(440).action === 'stop');
  check('N9/R1 403 and 401 stop; single 500 is retryable',
        classifyDisconnect(403).action === 'stop' &&
        classifyDisconnect(401).action === 'stop' &&
        classifyDisconnect(500, 1).action === 'retry');
  check('R1 five consecutive 500s stop, advice is human check not delete auth',
        classifyDisconnect(500, 5, 13*60*1000).action === 'stop' &&
        classifyDisconnect(500, 5, 30000).action === 'retry' &&
        /Do NOT delete data\/auth/.test(classifyDisconnect(500, 5, 13*60*1000).reason) &&
        classifyDisconnect(500, 4).action === 'retry');
  check('R1 only 401 advises delete auth + re-scan',
        /delete data\/auth/.test(classifyDisconnect(401).reason) &&
        !/delete data\/auth/.test(classifyDisconnect(403).reason) &&
        !/delete data\/auth/.test(classifyDisconnect(440).reason));
  check('R8 terminal exit codes distinct',
        classifyDisconnect(440).exitCode === 10 &&
        classifyDisconnect(403).exitCode === 10 &&
        classifyDisconnect(401).exitCode === 11 &&
        classifyDisconnect(500, 5, 13*60*1000).exitCode === 12);
  check('R1/R8 streak counters',
        next500Streak(2, 500) === 3 && next500Streak(2, 428) === 0 &&
        next515Streak(2, 515) === 3 && next515Streak(2, 500) === 0);
  check('N9 515 restarts immediately, others retry',
        classifyDisconnect(515).action === 'restart' &&
        classifyDisconnect(428).action === 'retry');
  check('N9 backoff resets only after 60s stable',
        backoffAfterStable(30000, 1000, 1000 + 30000) === 30000 &&
        backoffAfterStable(30000, 1000, 1000 + 61000) === 2000);
  const alertLog = [];
  const alerter = createConnectionAlerter({ threshold: 3,
    notifyFn: (e) => alertLog.push(e.type) });
  alerter.recordFailure('drop1');
  alerter.recordFailure('drop2');
  check('N10 no alert before threshold', alertLog.length === 0);
  alerter.recordFailure('drop3');
  alerter.recordFailure('drop4');
  check('N10 one alert at threshold, no spam after',
        alertLog.length === 1 && alertLog[0] === 'connection_error');
  alerter.recordSuccess(); // R8: connecting alone does not clear
  check('R8 failure counter not cleared before 60s stable',
        alerter.consecutive === 4 && alertLog.length === 1);
  alerter.recordStable(Date.now() + 61000);
  check('N10 stable recovery sends connection_restored + clears',
        alertLog.length === 2 && alertLog[1] === 'connection_restored' &&
        alerter.consecutive === 0);

  console.log('\n-- reconnect hang deadline + bad-request noise --');
  check('attempt deadline default 60s, env override, junk falls back',
        attemptTimeoutMs({}) === 60000 &&
        attemptTimeoutMs({ WA_CONNECT_ATTEMPT_TIMEOUT_MS: '15000' }) === 15000 &&
        attemptTimeoutMs({ WA_CONNECT_ATTEMPT_TIMEOUT_MS: 'junk' }) === 60000 &&
        attemptTimeoutMs({ WA_CONNECT_ATTEMPT_TIMEOUT_MS: '100' }) === 60000);
  const retryErr = new Error('bad-request');
  retryErr.stack = 'Error: bad-request\n    at async sendRetryRequest (messages-recv.js:100:27)';
  const sendErr = new Error('bad-request');
  sendErr.stack = 'Error: bad-request\n    at async relayMessage (messages-send.js:288:9)';
  check('sendRetryRequest bad-request is benign noise, other bad-requests are not',
        isRetryRequestBadRequest(retryErr) === true &&
        isRetryRequestBadRequest(sendErr) === false &&
        isRetryRequestBadRequest(new Error('boom')) === false &&
        isRetryRequestBadRequest(null) === false);
  {
    // Guard: a throw after arming must clear the timer and mark
    // dead, so the stale deadline cannot fire into the next attempt.
    let cb = null; let cleared = 0; let timeouts = 0;
    const fakeSet = (fn) => { cb = fn; return { unref() {} }; };
    const fakeClear = () => { cleared++; cb = null; };
    const g1 = createAttemptGuard({ timeoutMs: 60000,
      onTimeout: () => { timeouts++; }, setTimer: fakeSet, clearTimer: fakeClear });
    let threw = false; let staleCb = null;
    try { await g1.run(async () => { staleCb = cb; throw new Error('setup boom'); }); }
    catch (e) { threw = e.message === 'setup boom'; }
    staleCb(); // even if the cleared timer somehow still fires
    check('attempt guard: throw clears deadline, marks dead, stale timer is inert',
          threw && cleared >= 1 && g1.dead === true && timeouts === 0);
    // Guard: QR appearance clears the deadline (pairing wait).
    cb = null; cleared = 0; timeouts = 0;
    const g2 = createAttemptGuard({ timeoutMs: 60000,
      onTimeout: () => { timeouts++; }, setTimer: fakeSet, clearTimer: fakeClear });
    const p2 = g2.run(async () => { g2.onQr(); return 'paired-wait'; });
    check('attempt guard: QR clears deadline',
          (await p2) === 'paired-wait' && cleared >= 1 && g2.dead === false);
    check('attempt guard: no live deadline callback after QR', cb === null && timeouts === 0);
    // Terminate: raw ws socket preferred, sock.end fallback.
    let terminated = 0; let ended = 0;
    const how1 = terminateHungSocket({ ws: { socket: { terminate() { terminated++; } } },
                                       end() { ended++; } });
    const how2 = terminateHungSocket({ ws: {}, end() { ended++; } });
    const how3 = terminateHungSocket(null);
    check('terminateHungSocket prefers ws.socket.terminate, falls back to sock.end',
          how1 === 'ws.socket.terminate' && terminated === 1 &&
          how2 === 'sock.end' && ended === 1 && how3 === null);
    // Raw ws close logging: code/reason survive, reason sanitised,
    // one line per attempt even if close fires twice.
    check('formatWsClose keeps code and reason',
          formatWsClose(1006, Buffer.from('')) === 'ws close code=1006 reason=""' &&
          formatWsClose(1000, Buffer.from('bye')) === 'ws close code=1000 reason="bye"' &&
          formatWsClose(1001, null) === 'ws close code=1001 reason=""');
    check('formatWsClose strips control chars and caps reason',
          !/[\x00-\x1f]/.test(formatWsClose(1006, Buffer.from('a\nb\x07c'))) &&
          formatWsClose(1006, Buffer.alloc(300, 0x61)).length < 160);
    check('formatWsClose strips U+0085/U+2028/U+2029, marks local',
          formatWsClose(1006, 'a\u0085b\u2028c\u2029d') ===
            'ws close code=1006 reason="a b c d"' &&
          formatWsClose(1006, '', true) ===
            'ws close code=1006 reason="" local=self-terminated');
    const { EventEmitter } = require('events');
    const fakeWs = new EventEmitter();
    const lines = [];
    const attached = attachWsCloseLogger({ ws: fakeWs }, (s) => lines.push(s));
    fakeWs.emit('error', Object.assign(new Error('read ECONNRESET'), { code: 'ECONNRESET' }));
    fakeWs.emit('error', new Error('second\nline\u2028here'));
    fakeWs.emit('error', new Error('third must be capped'));
    fakeWs.emit('close', 1006, Buffer.from(''));
    fakeWs.emit('close', 1006, Buffer.from('dup'));
    check('attachWsCloseLogger logs capped sanitised errors + one close line',
          attached === true && lines.length === 3 &&
          lines[0] === 'ws error: ECONNRESET' &&
          lines[1] === 'ws error: second line here' &&
          lines[2] === 'ws close code=1006 reason=""');
    // Baileys end() removeAllListeners('close') on the WRAPPER:
    // logger on the raw socket must survive it (error-first and
    // stream-error disconnects), and hung-terminate marks local.
    const rawSock = new EventEmitter();
    rawSock.terminate = () => rawSock.emit('close', 1006, Buffer.from(''));
    const wrapper = new EventEmitter();
    wrapper.socket = rawSock;
    const lines2 = [];
    const sock2 = { ws: wrapper };
    attachWsCloseLogger(sock2, (s) => lines2.push(s));
    wrapper.removeAllListeners('close'); // Baileys end()
    terminateHungSocket(sock2);
    check('close logger survives wrapper removeAllListeners, marks local',
          lines2.length === 1 &&
          lines2[0] === 'ws close code=1006 reason="" local=self-terminated');
    check('attachWsCloseLogger tolerates missing ws',
          attachWsCloseLogger(null) === false &&
          attachWsCloseLogger({}) === false &&
          attachWsCloseLogger({ ws: {} }) === false);
  }
  alerter.recordFailure('blip');
  alerter.recordSuccess();
  alerter.recordStable(Date.now() + 61000);
  check('N10 self-healed blip stays silent', alertLog.length === 2);

  console.log('\n-- N11: lock format / pid reuse --');
  const tmp6 = fs.mkdtempSync(path.join(require('os').tmpdir(), 'wa-dryrun6-'));
  try {
    const lf = path.join(tmp6, 'watch.lock');
    fs.writeFileSync(lf, JSON.stringify({ pid: process.pid, procStart: 'bogus-start' }));
    check('N11 lock with mismatched procStart (reused pid) counts as stale',
          watchPid(lf) === null);
    const rel = acquireWatchLock(lf);
    const held = parseLock(readLockRaw(lf));
    check('N11 lock records pid + procStart',
          held.pid === process.pid && !!held.procStart);
    rel();
  } finally { fs.rmSync(tmp6, { recursive: true, force: true }); }


  console.log('\n-- R2-R8: pending overwrite, explicit advance, memory notify, R6, seq file, types --');
  // R5: newer message clears stale pending; advance is explicit
  const stateR5 = { seenIds: [], ruleStages: {}, pendingStages: {}, history: [] };
  const depsR5 = { ...deps1, state: stateR5, storedIds: new Set(),
                   notify: () => true };
  await handleIncoming(mkMsg('r5a', cases[0][1]), depsR5);
  const pend1 = stateR5.pendingStages[rule.name];
  check('R5 pending parked with suggestedReply',
        !!pend1 && pend1.proposedNextStage === 'bargain' && !!pend1.suggestedReply);
  check('R5 unrelated send does not advance',
        !shouldAdvanceOnSent(pend1, { text: 'Please wait' }));
  check('R5 exact suggestedReply send advances',
        shouldAdvanceOnSent(pend1, { text: pend1.suggestedReply }));
  check('T2 --advance <msgId> matching pending advances',
        shouldAdvanceOnSent(pend1, { text: 'anything', advanceMsgId: pend1.msgId }));
  check('T2 unbound legacy --advance never advances',
        !shouldAdvanceOnSent(pend1, { text: 'anything', advance: true }));
  await handleIncoming(mkMsg('r5b', 'Hello my friend'), depsR5); // default, next=stage
  check('R5 newer default message clears stale pending',
        !stateR5.pendingStages[rule.name]);

  // R3: both notify writes fail -> memory queue -> periodic flush
  const tmpR = fs.mkdtempSync(path.join(require('os').tmpdir(), 'wa-dryrunR-'));
  try {
    const blockedQ = path.join(tmpR, 'blockedq'); fs.mkdirSync(blockedQ);
    const blockedR = path.join(tmpR, 'blockedr'); fs.mkdirSync(blockedR);
    const memResult = notifyTo({ type: 'message', msgId: 'mem1', text: 'hi' },
      { queueFile: blockedQ, retryFile: blockedR, logFn: () => {} });
    check('R3 double notify failure queues in memory',
          memResult === 'memory' && pendingNotifyMsgIds().has('mem1'));
    const nqR = path.join(tmpR, 'notifications.jsonl');
    const nrR = path.join(tmpR, 'notify-retry.jsonl');
    const flush = retryPendingNotifications({ queueFile: nqR, retryFile: nrR,
                                              logFn: () => {} });
    check('R3 memory notify flushed by retry, deliveredMsgIds reported',
          flush.delivered >= 1 && flush.deliveredMsgIds.includes('mem1') &&
          !pendingNotifyMsgIds().has('mem1') &&
          readJsonl(nqR).some((r) => r.msgId === 'mem1'));
    // R8: seq persists in its own file across queue clearing
    const seqBefore = readJsonl(nqR).map((r) => r.seq).pop();
    fs.writeFileSync(nqR, ''); // simulate rotation/clearing
    notifySeq = null; // simulate restart
    notifyTo({ type: 'message', msgId: 'mem2', text: 'two' },
             { queueFile: nqR, retryFile: nrR, logFn: () => {} });
    const seqAfter = readJsonl(nqR)[0].seq;
    check('R8 seq survives queue clearing via seq file',
          seqAfter > seqBefore, `${seqBefore} -> ${seqAfter}`);
    notifySeq = null; // restore for any later use

    // R6: pre-daemon-start queue entry expires, never sent
    const qR = path.join(tmpR, 'q.jsonl'), rR = path.join(tmpR, 'r.jsonl');
    const cR = path.join(tmpR, 'c.jsonl');
    const preRec = enqueueSend('+20 123 456 7890', 'pre-start', qR,
                               Date.now() - 10000);
    let r6Sent = 0;
    const dR6 = await drainSendQueue({ queueFile: qR, resultsFile: rR,
      cancelsFile: cR, memory: new Map(), haltState: createReceiptHaltState(),
      daemonStartedAt: Date.now(), logFn: () => {}, notifyFn: () => true,
      send: async () => { r6Sent++; return 'x'; }, store: () => {} });
    const r6Receipt = readJsonl(rR).find((r) => r.id === preRec.id);
    check('R6 pre-start unreceipted entry expired, not sent',
          r6Sent === 0 && dR6.expired === 1 && !!r6Receipt &&
          r6Receipt.expired && r6Receipt.staleRestart);
    // R7: heartbeat carries connection state
    const hbR = path.join(tmpR, 'heartbeat');
    writeHeartbeat(hbR, { connected: false,
                          lastConnectedAt: '2026-12-29T00:00:00.000Z',
                          disconnectedSince: '2026-12-29T00:01:00.000Z' });
    const hbObj = JSON.parse(fs.readFileSync(hbR, 'utf8'));
    check('R7 heartbeat carries connected/lastConnectedAt',
          hbObj.connected === false &&
          hbObj.lastConnectedAt === '2026-12-29T00:00:00.000Z' &&
          hbObj.disconnectedSince === '2026-12-29T00:01:00.000Z');
  } finally { fs.rmSync(tmpR, { recursive: true, force: true }); }

  // R3: store failure keeps raw message in retry queue
  const retryQ = [];
  const stateSF = { seenIds: [], ruleStages: {}, pendingStages: {}, history: [] };
  const rSF = await handleIncoming(mkMsg('sf1', 'hello'), {
    ...deps1, state: stateSF, storedIds: new Set(), retryQueue: retryQ,
    store: () => { throw new Error('disk full'); }, notify: () => true });
  check('R3 store failure queues raw message for retry, not seen',
        rSF === 'store-failed' && retryQ.length === 1 &&
        !stateSF.seenIds.includes('sf1'));

  // S1/S2/S3 checks
  check('S2 advance bound to msgId',
        shouldAdvanceOnSent({msgId:'a',suggestedReply:'x'},{advance:true,advanceMsgId:'b',text:'y'})===false &&
        shouldAdvanceOnSent({msgId:'a',suggestedReply:'x'},{advance:true,advanceMsgId:'a',text:'y'})===true);
  check('S3 500 stop needs duration', classifyDisconnect(500,9,60000).action==='retry' &&
        classifyDisconnect(500,5,13*60*1000).action==='stop');
  const tmpS = fs.mkdtempSync(path.join(require('os').tmpdir(), 'wa-dryrunS-'));
  try {
    const qS=path.join(tmpS,'send-queue.jsonl'), rS=path.join(tmpS,'send-results.jsonl'), cS=path.join(tmpS,'send-cancels.jsonl');
    let calls=0;
    const sendUncertain=async()=>{calls++; const e=new Error('timed out'); e.uncertain=true; throw e;};
    enqueueSend('201234567890','hello',qS);
    await drainSendQueue({queueFile:qS,resultsFile:rS,cancelsFile:cS,memory:new Map(),haltState:createReceiptHaltState(),logFn:()=>{},notifyFn:()=>true,send:sendUncertain,store:()=>{}});
    enqueueSend('201234567890','hello',qS);
    const d2=await drainSendQueue({queueFile:qS,resultsFile:rS,cancelsFile:cS,memory:new Map(),haltState:createReceiptHaltState(),logFn:()=>{},notifyFn:()=>true,send:sendUncertain,store:()=>{}});
    check('S1 uncertain receipt dedups retry', calls===1 && d2.deduped===1);
    enqueueSend('201234567890','hello',qS,Date.now(),{force:true});
    await drainSendQueue({queueFile:qS,resultsFile:rS,cancelsFile:cS,memory:new Map(),haltState:createReceiptHaltState(),logFn:()=>{},notifyFn:()=>true,send:sendUncertain,store:()=>{}});
    check('S1 --force bypasses dedup', calls===2);
    // compact race: append during compact lock held externally must wait then land
    const oldRec=enqueueSend('201234567890','old',qS,Date.now()-48*3600*1000);
    fs.appendFileSync(rS, JSON.stringify({id:oldRec.id,at:new Date(Date.now()-48*3600*1000).toISOString(),ok:true})+'\n');
    const comp=compactSendFiles({queueFile:qS,resultsFile:rS,cancelsFile:cS});
    enqueueSend('201234567890','after-compact',qS);
    check('compact drops old, later append lands', comp.dropped>=1 &&
          readJsonl(qS).some((r)=>r.text==='after-compact') &&
          !readJsonl(qS).some((r)=>r.id===oldRec.id));
  } finally { fs.rmSync(tmpS,{recursive:true,force:true}); }

  // R4: reconcile goes through rules + pendingNotifyIds seen exception
  const recEntries = [];
  const stateRec = { seenIds: ['x1'], ruleStages: {}, pendingStages: {},
                     history: [], pendingNotifyIds: ['x1'] };
  const resentR = reconcileNotifications({
    stored: [{ id: 'x1', number: rule.number, text: cases[0][1],
               fromMe: false, at: new Date().toISOString() }],
    seenIds: stateRec.seenIds, notifications: [], rules: example.rules,
    state: stateRec, pendingNotifyIds: stateRec.pendingNotifyIds,
    notifyFn: (e) => { recEntries.push(e); return true; } });
  check('R4 reconcile rule message: decide applied, reconciled flag, pending parked',
        resentR === 1 && recEntries[0].type === 'rule_message' &&
        recEntries[0].reconciled === true &&
        recEntries[0].proposedNextStage === 'bargain' &&
        !!recEntries[0].suggestedReply &&
        stateRec.pendingStages[rule.name].proposedNextStage === 'bargain' &&
        stateRec.pendingNotifyIds.length === 0);

  // R8: rule field types validated, never throws
  const typeBad = { name: 'typebad', number: '201234567890',
    initialStage: 'confirm',
    stages: { confirm: { transitions: [
      { when: { any: 'hello' }, reply: 42, next: 'done' }],
      default: { reply: null, next: 'confirm' } },
    done: { transitions: 'nope', default: { reply: null, next: 'done' } } } };
  let typeErrs = null, typeThrew = false;
  try { typeErrs = validateRules([typeBad]); } catch (e) { typeThrew = true; }
  check('R8 validateRules reports field types without throwing',
        !typeThrew && typeErrs.some((e) => /when\.any must be an array/.test(e)) &&
        typeErrs.some((e) => /reply must be a string/.test(e)) &&
        typeErrs.some((e) => /transitions must be an array/.test(e)),
        (typeErrs || []).join('; '));
  const typeD = decide(typeBad, 'confirm', 'hello');
  check('R8 decide survives wrong field types, no auto-reply',
        typeD.reply === null && typeD.errors.length >= 1);

  
  console.log('\n-- T1-T7: LID inbound, bound advance, lookup, rate, parse --');
  { // T1 senderPn resolution + cache learning + rule match by phone
    const map = { byNumber:{}, byLid:{}, checkedAt:{} };
    const lidMsg = { key:{ id:'t1a', remoteJid:'999888777@lid', fromMe:false,
                           senderPn:'201234567890@s.whatsapp.net' },
                     message:{ conversation: cases[0][1] } };
    const r1 = resolveIncoming(lidMsg, map);
    check('T1 @lid + senderPn resolves to phone', r1.number==='201234567890' && r1.lid==='999888777');
    check('T1 mapping learned both ways',
          map.byNumber['201234567890']==='999888777@lid' && map.byLid['999888777']==='201234567890');
    const r2 = resolveIncoming({ key:{ id:'t1b', remoteJid:'999888777@lid' } }, map);
    check('T1 cached LID resolves without senderPn', r2.number==='201234567890');
    const r3 = resolveIncoming({ key:{ id:'t1c', remoteJid:'111222333@lid' } }, map);
    check('U3 unknown LID unresolved, lid: tagged', r3.unresolved && r3.number==='lid:111222333');
    const stT = { seenIds:[], ruleStages:{}, pendingStages:{}, history:[] };
    let entryT=null, storedT=null;
    await handleIncoming(lidMsg, { ...deps1, state:stT, storedIds:new Set(),
      lidMap:map, saveLidMap:()=>{}, store:(r)=>{storedT=r;},
      notify:(e)=>{entryT=e; return true;} });
    check('T1 rule matches resolved phone, store+notify carry phone+lid',
          entryT && entryT.rule===rule.name && entryT.number==='201234567890' &&
          entryT.lid==='999888777' && storedT.number==='201234567890');
  }
  check('U1 empty array = unregistered, undefined = unknown',
        interpretOnWhatsApp([]).status==='not_on_whatsapp' &&
        interpretOnWhatsApp(undefined).status==='unknown');
  { const m2={byNumber:{},byLid:{},checkedAt:{}};
    const rf=resolveIncoming({key:{id:'u4',remoteJid:'555@lid',fromMe:true,senderPn:'201111111111@s.whatsapp.net'}},m2);
    check('U4 fromMe does not learn mapping', !rf.learned && !m2.byLid['555']);
    check('U3 lid: send target', validateSendNumber('lid:111222333')==='lid:111222333' && jidOf('lid:111222333')==='111222333@lid'); }
  check('T5 definite exists=false is not_on_whatsapp',
        interpretOnWhatsApp([{exists:false,jid:'x'}]).status==='not_on_whatsapp');
  check('T5 exists hit wins',
        interpretOnWhatsApp([{exists:true,lid:'1@lid'}]).status==='exists');
  { let threw=null;
    try { await lookupOnWhatsApp({ onWhatsApp:()=>new Promise(()=>{}) }, 'x', 30); }
    catch(e){ threw=e; }
    check('T3 lookup timeout bounded, code lookup_timeout',
          !!threw && threw.code==='lookup_timeout' && !threw.uncertain);
  }
  { const lim = createRateLimiter(2, 1000);
    lim.record(0); lim.record(100);
    check('T4 rate limiter caps then recovers',
          !lim.allow(200) && lim.allow(1200));
  }
  { const a = parseSendArgs(['send','--advance','m123','201234567890','hi there']);
    check('T2 parse --advance <msgId>', a.advanceMsgId==='m123' && a.text==='hi there');
    let e1=null; try{ parseSendArgs(['send','--advance','201234567890','hi']); }catch(e){e1=e;}
    // note: 201234567890 is consumed as msgId, then no text -> cmdSend usage;
    // explicit missing-id form must throw:
    let e2=null; try{ parseSendArgs(['send','--advance']); }catch(e){e2=e;}
    check('T2 --advance without msgId throws', !!e2);
    let e3=null; try{ parseSendArgs(['send','201234567890','hello','--advance']); }catch(e){e3=e;}
    check('T7 trailing --advance in body throws', !!e3);
    const lit = parseSendArgs(['send','201234567890','--','hello','--advance']);
    check('T7 -- sends trailing flag literally', lit.text==='hello --advance');
  }
  { const tmpT = fs.mkdtempSync(path.join(require('os').tmpdir(),'wa-dryrunT-'));
    try {
      const q=path.join(tmpT,'cq.jsonl'), r=path.join(tmpT,'cr.jsonl');
      fs.writeFileSync(q, JSON.stringify({id:'old',at:new Date(Date.now()-9e7).toISOString()})+'\n'+
                          JSON.stringify({id:'new',at:ts()})+'\n');
      const c = compactCheckFiles({queueFile:q, resultsFile:r});
      check('T6 check files compacted', c.dropped===1 &&
            fs.readFileSync(q,'utf8').includes('new'));
    } finally { fs.rmSync(tmpT,{recursive:true,force:true}); }
  }


  console.log('\n-- media download --');
  { const img = { key:{id:'IMG1',remoteJid:'201234567890@s.whatsapp.net'},
      message:{ imageMessage:{ mimetype:'image/jpeg', fileLength:12345, caption:'car' } } };
    const info = mediaInfoOf(img);
    check('media image detected', info && info.type==='image' && info.size===12345);
    check('media caption is text', textOf(img)==='car');
    const wrapped = { message:{ ephemeralMessage:{ message:{
      videoMessage:{ mimetype:'video/mp4; codecs=x', fileLength:{low:99,high:0} } } } } };
    const wi = mediaInfoOf(wrapped);
    check('media ephemeral video unwrapped', wi && wi.type==='video' && wi.mimetype==='video/mp4' && wi.size===99);
    check('media text message is null', mediaInfoOf(mkMsg('t1','hi'))===null);
    check('media filename sanitized', mediaFileName('../../etc/passwd','image/jpeg')==='etc_passwd.jpg');
    check('media unknown mimetype bin', mediaExtFor('application/x-evil')==='bin');
    const tmpM = fs.mkdtempSync(path.join(require('os').tmpdir(),'wa-dryrunM-'));
    try {
      const ok = await downloadInboundMedia(img, info,
        { mediaDir:tmpM, download: async()=>Buffer.from('fakejpeg') });
      check('media downloaded to msgId file', !!ok.path && ok.path.endsWith('IMG1.jpg') &&
            fs.readFileSync(ok.path,'utf8')==='fakejpeg' && ok.size===8);
      check('media file 0600', (fs.statSync(ok.path).mode & 0o777)===0o600);
      const big = await downloadInboundMedia(img, {...info,size:21*1024*1024},
        { mediaDir:tmpM, download: async()=>{ throw new Error('must not download'); } });
      check('media oversize pre-check skipped', !!big.error && /too large/.test(big.error));
      const bigBuf = await downloadInboundMedia(img, info,
        { mediaDir:tmpM, maxBytes:4, download: async()=>Buffer.from('12345') });
      check('media oversize buffer discarded', !!bigBuf.error && /too large/.test(bigBuf.error));
      const fail = await downloadInboundMedia(img, info,
        { mediaDir:tmpM, download: async()=>{ throw new Error('gone'); } });
      check('media failure recorded not thrown', !!fail.error && /gone/.test(fail.error));
      // end-to-end handleIncoming carries media path in store+notify
      const storedM=[], notifiedM=[], tasksM=[];
      const stM={seenIds:[],pendingNotifyIds:[],ruleStages:{},pendingStages:{},history:[]};
      const rM = await handleIncoming(img, { rules:[], state:stM, storedIds:new Set(),
        store:(r)=>storedM.push(r), notify:(e)=>{notifiedM.push(e);return true;},
        saveState:()=>{}, send:async()=>'x', log:()=>{}, lidMap:loadLidMap(path.join(tmpM,'lid.json')),
        mediaDir:tmpM, mediaTasks:tasksM, downloadMedia: async()=>Buffer.from('fakejpeg') });
      await Promise.all(tasksM); // W2: download is background now
      check('media pending first, then media_ready with path', rM==='notified' &&
            storedM[0].media.status==='pending' && !storedM[0].media.path &&
            notifiedM[0].media.status==='pending' &&
            notifiedM[0].text==='car' &&
            notifiedM[1].type==='media_ready' &&
            notifiedM[1].media.path.endsWith('IMG1.jpg') &&
            storedM[1].mediaUpdateFor==='IMG1' &&
            storedM[1].media.path===notifiedM[1].media.path);
      const img2 = { key:{id:'IMG2',remoteJid:'201234567890@s.whatsapp.net'},
        message:{ imageMessage:{ mimetype:'image/png' } } };
      const stored2=[], notified2=[], tasks2=[];
      const st2={seenIds:[],pendingNotifyIds:[],ruleStages:{},pendingStages:{},history:[]};
      const r2 = await handleIncoming(img2, { rules:[], state:st2, storedIds:new Set(),
        store:(r)=>stored2.push(r), notify:(e)=>{notified2.push(e);return true;},
        saveState:()=>{}, send:async()=>'x', log:()=>{}, lidMap:loadLidMap(path.join(tmpM,'lid.json')),
        mediaDir:tmpM, mediaTasks:tasks2, downloadMedia: async()=>{ throw new Error('expired'); } });
      await Promise.all(tasks2);
      check('media download failure does not block message', r2==='notified' &&
            stored2[0].media.status==='pending' &&
            notified2[0].text==='(image)' &&
            notified2[1].type==='media_failed' &&
            /expired/.test(notified2[1].mediaError));
      // streaming cap: oversize stream destroyed, tmp removed
      const { Readable } = require('stream');
      let destroyed=false;
      const bigStream = new Readable({ read(){ this.push(Buffer.alloc(10)); } });
      bigStream.on('close',()=>{destroyed=true;});
      const bs = await downloadInboundMedia(img, {...info,size:null},
        { mediaDir:tmpM, maxBytes:25, download: async()=>bigStream });
      await new Promise((r)=>setTimeout(r,20));
      check('media stream oversize destroyed+discarded', !!bs.error &&
            /too large/.test(bs.error) && (destroyed || bigStream.destroyed) &&
            !fs.readdirSync(tmpM).some((f)=>f.includes('.tmp-')));
      const okStream = await downloadInboundMedia(img, info,
        { mediaDir:tmpM, download: async()=>Readable.from([Buffer.from('ab'),Buffer.from('cd')]) });
      check('media stream downloaded', okStream.size===4 &&
            fs.readFileSync(okStream.path,'utf8')==='abcd');
      // stranger total quota + retention prune
      const quota = await downloadInboundMedia(img, {...info,size:100},
        { mediaDir:tmpM, totalMaxBytes:10, download: async()=>Buffer.from('x') });
      check('media stranger quota blocks', !!quota.error && /quota/.test(quota.error));
      const oldF = path.join(tmpM,'old.jpg');
      fs.writeFileSync(oldF,'old'); const past=new Date(Date.now()-40*864e5);
      fs.utimesSync(oldF,past,past);
      pruneMediaDir(tmpM, 30*864e5);
      check('media retention prunes old files', !fs.existsSync(oldF));
      // viewOnce: recorded, not downloaded by default
      const vo = { key:{id:'VO1',remoteJid:'201234567890@s.whatsapp.net'},
        message:{ viewOnceMessage:{ message:{
          imageMessage:{ mimetype:'image/jpeg' } } } } };
      check('media viewOnce detected', mediaInfoOf(vo).viewOnce===true);
      const storedV=[], notifiedV=[];
      const stV={seenIds:[],pendingNotifyIds:[],ruleStages:{},pendingStages:{},history:[]};
      await handleIncoming(vo, { rules:[], state:stV, storedIds:new Set(),
        store:(r)=>storedV.push(r), notify:(e)=>{notifiedV.push(e);return true;},
        saveState:()=>{}, send:async()=>'x', log:()=>{},
        lidMap:loadLidMap(path.join(tmpM,'lid.json')), mediaDir:tmpM,
        downloadMedia: async()=>{ throw new Error('must not download viewOnce'); } });
      check('media viewOnce not downloaded by default',
            /viewOnce/.test(storedV[0].mediaError) && notifiedV.length===1);
      // W3: nested viewOnce (ephemeral > viewOnce) + part-level flag
      const voNested = { key:{id:'VO2',remoteJid:'201234567890@s.whatsapp.net'},
        message:{ ephemeralMessage:{ message:{ viewOnceMessage:{ message:{
          imageMessage:{ mimetype:'image/jpeg' } } } } } } };
      check('W3 nested viewOnce detected', mediaInfoOf(voNested).viewOnce===true);
      const voFlag = { key:{id:'VO3',remoteJid:'201234567890@s.whatsapp.net'},
        message:{ imageMessage:{ mimetype:'image/jpeg', viewOnce:true } } };
      check('W3 part viewOnce flag detected', mediaInfoOf(voFlag).viewOnce===true);
      const storedVN=[], notifiedVN=[];
      const stVN={seenIds:[],pendingNotifyIds:[],ruleStages:{},pendingStages:{},history:[]};
      await handleIncoming(voNested, { rules:[], state:stVN, storedIds:new Set(),
        store:(r)=>storedVN.push(r), notify:(e)=>{notifiedVN.push(e);return true;},
        saveState:()=>{}, send:async()=>'x', log:()=>{},
        lidMap:loadLidMap(path.join(tmpM,'lid.json')), mediaDir:tmpM,
        downloadMedia: async()=>{ throw new Error('must not download nested viewOnce'); } });
      check('W3 nested viewOnce stored+notified as viewOnce, not downloaded',
            storedVN[0].media.viewOnce===true &&
            notifiedVN[0].media.viewOnce===true &&
            /viewOnce/.test(storedVN[0].mediaError) && notifiedVN.length===1);
      // W1: reconcile must skip media_update rows (no dup notify,
      // no pending clear from their empty text)
      { const notifiedW=[]; const stW={seenIds:['IMG1'],pendingNotifyIds:[],
          ruleStages:{},pendingStages:{[rule.name]:{stage:'confirm',
            proposedNextStage:'bargain',msgId:'keepme',at:ts(),suggestedReply:'x'}},
          history:[]};
        const resentW = reconcileNotifications({
          stored:[{id:'IMG1',number:rule.number,text:'car',at:ts(),
                   media:{type:'image',status:'pending'}},
                  {id:'IMG1:media',mediaUpdateFor:'IMG1',number:rule.number,
                   text:'',at:ts(),media:{type:'image',status:'ready',path:'/x/IMG1.jpg'}}],
          seenIds:['IMG1'],
          notifications:[{msgId:'IMG1',type:'rule_message'}],
          notifyFn:(e)=>{notifiedW.push(e);return true;},
          rules:example.rules, state:stW, saveStateFn:()=>{} });
        check('W1 reconcile skips :media rows, pending untouched',
              resentW===0 && notifiedW.length===0 &&
              !!stW.pendingStages[rule.name]); }
      // W2: hard timeout - downloader never resolves
      const hangDl = await downloadInboundMedia(img, {...info,size:null},
        { mediaDir:tmpM, timeoutMs:50, download: ()=>new Promise(()=>{}) });
      check('W2 hung downloader times out', !!hangDl.error &&
            /timed out/.test(hangDl.error));
      // W2: hard timeout - stream stalls after one chunk
      let stallDestroyed=false;
      const stall = new Readable({ read(){ if(!this._sent){this._sent=true;
        this.push(Buffer.from('ab')); } } });
      stall.on('close',()=>{stallDestroyed=true;});
      const stallRes = await downloadInboundMedia(img, {...info,size:null},
        { mediaDir:tmpM, timeoutMs:60, download: async()=>stall });
      await new Promise((r)=>setTimeout(r,20));
      check('W2 stalled stream times out+destroyed, tmp gone',
            !!stallRes.error && /timed out/.test(stallRes.error) &&
            (stallDestroyed || stall.destroyed) &&
            !fs.readdirSync(tmpM).some((f)=>f.includes('.tmp-')));
      // W2: handleIncoming does not block on a slow download;
      // the next message in the batch is processed first
      { const order=[]; const tasksW=[];
        const stW2={seenIds:[],pendingNotifyIds:[],ruleStages:{},pendingStages:{},history:[]};
        const slowImg = { key:{id:'SLOW1',remoteJid:'201234567890@s.whatsapp.net'},
          message:{ imageMessage:{ mimetype:'image/jpeg', caption:'slow' } } };
        const depsW = { rules:[], state:stW2, storedIds:new Set(),
          store:()=>{}, notify:(e)=>{order.push(e.type+':'+e.msgId);return true;},
          saveState:()=>{}, send:async()=>'x', log:()=>{},
          lidMap:loadLidMap(path.join(tmpM,'lid.json')), mediaDir:tmpM,
          mediaTasks:tasksW, mediaTimeoutMs:80,
          downloadMedia: ()=>new Promise(()=>{}) };
        const rSlow = await handleIncoming(slowImg, depsW);
        const rNext = await handleIncoming(
          { key:{id:'NEXT1',remoteJid:'201234567890@s.whatsapp.net'},
            message:{ conversation:'next please' } }, depsW);
        check('W2 slow media does not block next message',
              rSlow==='notified' && rNext==='notified' &&
              order.join(',')==='message:SLOW1,message:NEXT1');
        await Promise.all(tasksW);
        check('W2 background download later reports media_failed',
              order[2]==='media_failed:SLOW1'); }
      // quota: concurrent downloads reserve declared size
      { const tmpQ = fs.mkdtempSync(path.join(require('os').tmpdir(),'wa-dryrunQ-'));
        try {
          let releaseFirst; const gate=new Promise((r)=>{releaseFirst=r;});
          const first = downloadInboundMedia({key:{id:'Q1'}}, {...info,size:60},
            { mediaDir:tmpQ, totalMaxBytes:100,
              download: async()=>{ await gate; return Buffer.from('x'.repeat(60)); } });
          await new Promise((r)=>setTimeout(r,20));
          const second = await downloadInboundMedia({key:{id:'Q2'}}, {...info,size:60},
            { mediaDir:tmpQ, totalMaxBytes:100,
              download: async()=>Buffer.from('y'.repeat(60)) });
          releaseFirst(); const firstRes = await first;
          check('quota reservation blocks second concurrent download',
                !!firstRes.path && !!second.error && /quota/.test(second.error));
        } finally { fs.rmSync(tmpQ,{recursive:true,force:true}); } }
      // retention: foreign files untouched + uncounted
      { const foreign = path.join(tmpM,'family photo.jpg');
        fs.writeFileSync(foreign,'keep'); const past=new Date(Date.now()-40*864e5);
        fs.utimesSync(foreign,past,past);
        const totalBefore = pruneMediaDir(tmpM, 30*864e5);
        check('retention leaves foreign files, does not count them',
              fs.existsSync(foreign) && isOwnMediaFileName('IMG1.jpg') &&
              !isOwnMediaFileName('family photo.jpg') &&
              isOwnMediaFileName('IMG1.jpg.tmp-123-456')); }
      // pending recovery: orphaned pending -> media_failed, idempotent
      { const storedP=[{id:'P1',number:'201234567890',jid:'201234567890@s.whatsapp.net',
            text:'pic',at:new Date(Date.now()-3600e3).toISOString(),
            media:{type:'image',mimetype:'image/jpeg',status:'pending',viewOnce:true}},
          {id:'P2',number:'201234567890',text:'fresh',at:ts(),
            media:{type:'image',status:'pending'}},
          {id:'P3',number:'201234567890',text:'done',
            at:new Date(Date.now()-3600e3).toISOString(),
            media:{type:'image',status:'pending'}},
          {id:'P3:media',mediaUpdateFor:'P3',number:'201234567890',text:'',at:ts(),
            media:{type:'image',status:'ready',path:'/x/P3.jpg'}}];
        const addedP=[], notifiedP=[];
        const nP = recoverPendingMedia({ stored:storedP,
          storeFn:(r)=>addedP.push(r),
          notifyFn:(e)=>{notifiedP.push(e);return true;}, logFn:()=>{} });
        check('pending recovery marks orphan failed, skips fresh/done',
              nP===1 && addedP[0].mediaUpdateFor==='P1' &&
              addedP[0].media.status==='failed' &&
              addedP[0].media.viewOnce===true &&
              notifiedP[0].type==='media_failed' && notifiedP[0].msgId==='P1');
        const nP2 = recoverPendingMedia({ stored:[...storedP,...addedP],
          storeFn:(r)=>addedP.push(r),
          notifyFn:(e)=>{notifiedP.push(e);return true;}, logFn:()=>{} });
        check('pending recovery idempotent', nP2===0); }
      // X1: concurrent under-declared downloads cannot overshoot
      // the stranger quota (declared 1, actual 80, cap 100, x5)
      { const tmpX = fs.mkdtempSync(path.join(require('os').tmpdir(),'wa-dryrunX-'));
        try {
          const rs = await Promise.all([0,1,2,3,4].map((i) =>
            downloadInboundMedia({key:{id:'X'+i}}, {...info,size:1},
              { mediaDir:tmpX, totalMaxBytes:100, maxConcurrent:5,
                download: async()=>Buffer.from('z'.repeat(80)) })));
          const onDisk = pruneMediaDir(tmpX, 30*864e5);
          check('X1 under-declared concurrent downloads respect quota',
                rs.filter((r)=>r.path).length===1 && onDisk===80 &&
                rs.filter((r)=>/quota/.test(r.error||'')).length===4);
        } finally { fs.rmSync(tmpX,{recursive:true,force:true}); } }
      // X2: background download concurrency cap
      { let active=0, peak=0;
        const rs = await Promise.all([0,1,2,3,4,5].map((i) =>
          downloadInboundMedia({key:{id:'C'+i}}, {...info,size:1},
            { mediaDir:tmpM, quotaExempt:true, maxConcurrent:2,
              download: async()=>{ active++; peak=Math.max(peak,active);
                await new Promise((r)=>setTimeout(r,30)); active--;
                return Buffer.from('q'); } })));
        check('X2 media download concurrency capped',
              peak===2 && rs.every((r)=>r.path)); }
      // X3: notify failure still downloads, exactly once across
      // the reconciliation re-run
      { const storedX=[], notifiedX=[], tasksX=[]; let dlCalls=0;
        const stX={seenIds:[],pendingNotifyIds:[],ruleStages:{},pendingStages:{},history:[]};
        const imgX = { key:{id:'IMGX',remoteJid:'201234567890@s.whatsapp.net'},
          message:{ imageMessage:{ mimetype:'image/jpeg', caption:'x3' } } };
        const depsX = { rules:[], state:stX, storedIds:new Set(),
          store:(r)=>storedX.push(r),
          notify:(e)=>{notifiedX.push(e); return e.type!=='message';},
          saveState:()=>{}, send:async()=>'x', log:()=>{},
          lidMap:loadLidMap(path.join(tmpM,'lid.json')), mediaDir:tmpM,
          mediaTasks:tasksX, mediaStartedIds:new Set(),
          downloadMedia: async()=>{ dlCalls++; return Buffer.from('x3jpeg'); } };
        const rX1 = await handleIncoming(imgX, depsX);
        const rX2 = await handleIncoming(imgX, depsX); // reconcile re-run
        await Promise.all(tasksX);
        check('X3 notify-failed media downloads once',
              rX1==='notify-failed' && rX2==='notify-failed' &&
              dlCalls===1 &&
              notifiedX.some((e)=>e.type==='media_ready') &&
              storedX.some((r)=>r.mediaUpdateFor==='IMGX' &&
                                 r.media.status==='ready')); }
      // X4: recovery notify=false retries later, in-flight skipped
      { const storedR=[{id:'R1',number:'201234567890',text:'pic',
            at:new Date(Date.now()-3600e3).toISOString(),
            media:{type:'image',mimetype:'image/jpeg',status:'pending'}},
          {id:'R2',number:'201234567890',text:'pic2',
            at:new Date(Date.now()-3600e3).toISOString(),
            media:{type:'image',mimetype:'image/jpeg',status:'pending'}}];
        const addedR=[];
        const nR1 = recoverPendingMedia({ stored:storedR,
          storeFn:(r)=>addedR.push(r), notifyFn:()=>false, logFn:()=>{},
          inFlightIds:new Set(['R2']) });
        check('X4 recovery notify=false writes nothing, in-flight skipped',
              nR1===0 && addedR.length===0);
        const notifiedR=[];
        const nR2 = recoverPendingMedia({ stored:storedR,
          storeFn:(r)=>addedR.push(r),
          notifyFn:(e)=>{notifiedR.push(e);return true;}, logFn:()=>{},
          inFlightIds:new Set(['R2']) });
        check('X4 recovery retries after notify succeeds',
              nR2===1 && addedR[0].mediaUpdateFor==='R1' &&
              notifiedR[0].msgId==='R1'); }
    } finally { fs.rmSync(tmpM,{recursive:true,force:true}); }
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
  wa send [--advance <msgId>] [--force] [--] <number> <text>
                               queue a message for the watch daemon to send
                               (watch must be running; waits for its receipt;
                               2-min TTL, timeout cancels, duplicates deduped;
                               --advance <msgId> advances that exact pending
                               proposal on success - otherwise only sending
                               the exact suggestedReply does)
  wa send --cancel <queue-id>  cancel a queued send before the daemon sends it
  wa inbox [--limit N]         recent stored messages (default 20)
  wa read <number> [--limit N] stored messages with one number
  wa watch                     daemon: store + notify all, send queued messages,
                               auto-reply only for rules with autoReply:true
  wa rules [list|init]         list rules (+stage/pending) / init from example
  wa rules confirm <name> [msgId]  advance pending stage (msgId-bound if given)
  wa check <number>            onWhatsApp lookup via daemon (exit 0 exists / 1 not / 5 unknown)
  wa rules reset <name> [stage] reset a rule's stage (default: initialStage)
  wa dry-run                   self-test (no login, no real send)
  wa --help                    this help

Data dir: $WA_DATA (legacy $WA_HOME) or ${DATA} (auth/, messages.jsonl, state.json, rules.json,
  notifications.jsonl, notify-retry.jsonl, notify-seq, media/, send-queue.jsonl,
  send-results.jsonl, send-cancels.jsonl, watch.lock, heartbeat, wa.log)
Receipt ok:true = handed to the WhatsApp socket, not delivery-confirmed.
Terminal disconnect exit codes: 10 replaced/forbidden, 11 logged out
(re-scan), 12 five consecutive code-500 disconnects (human check -
do NOT delete data/auth for 500; only 401 means logged out).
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
    case 'send': {
      let parsed;
      try { parsed = parseSendArgs(args); } // T2/T7
      catch (e) { console.error(e.message); process.exit(2); }
      return cmdSend(parsed.number, parsed.text,
                     { advanceMsgId: parsed.advanceMsgId, force: parsed.force });
    }
    case 'check': return cmdCheck(args[1]);
    case 'inbox': return cmdInbox(limit);
    case 'read': return cmdRead(args[1], limit);
    case 'watch': return cmdWatch();
    case 'rules': return cmdRules(args[1], args[2], args[3]);
    case 'dry-run': case '--dry-run': return cmdDryRun();
    case '--help': case '-h': case 'help': case undefined: return usage();
    default: console.error(`unknown command: ${cmd}`); usage(); process.exit(2);
  }
}

if (require.main === module) {
  main().catch((e) => {
    log(`fatal: ${e.stack || e.message}`);
    process.exit(e.exitCode || 1); // R8 terminal-disconnect codes
  });
}
module.exports = { dataDir: DATA, decide, normalizeNumber, jidOf, ruleForNumber, extractPrice,
                   validateRules, loadRulesStrict, handleIncoming, enqueueSend,
                   cancelSend, waitSendResult, drainSendQueue, compactSendFiles,
                   acquireWatchLock, watchPid, parseLock, readLockRaw,
                   notifyTo, retryPendingNotifications, reconcileNotifications,
                   pendingNotifyMsgIds, createReceiptHaltState,
                   writeHeartbeat, isHeartbeatStale, confirmPendingStage,
                   writeTerminalStop, clearTerminalStop,
                   resetRuleStage, shouldAdvanceOnSent,
                   classifyDisconnect, next500Streak, next515Streak,
                   formatWsClose, attachWsCloseLogger,
                   backoffAfterStable,
                   createConnectionAlerter, validateSendNumber, withFileLock,
                   resolveIncoming, rememberMapping, loadLidMap, saveLidMap,
                   interpretOnWhatsApp, lookupOnWhatsApp, createRateLimiter,
                   parseSendArgs, compactCheckFiles, isLidJid, mediaInfoOf,
                   mediaFileName, mediaExtFor, downloadInboundMedia, pruneMediaDir, unwrapMessage,
                   isOwnMediaFileName, recoverPendingMedia };
