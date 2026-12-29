#!/usr/bin/env node
/**
 * wa - generic WhatsApp CLI for Muse (Baileys, unofficial protocol).
 *
 * Commands:
 *   wa login                 QR login (terminal + PNG), persists session
 *   wa status [--online]     login state / account
 *   wa send <number> <text>  send a message
 *   wa inbox [--limit N]     recent stored messages (all chats)
 *   wa read <number> [--limit N]
 *   wa watch                 daemon: store all, notify via local queue (hook wakes agent)
 *   wa rules [list|init]     show rules / init data/rules.json from example
 *   wa dry-run               self-test rule engine (no login, no send)
 *
 * Data (auth session, message store, state, rules, log) lives in
 * $WA_HOME or <tool dir>/data - local only, never commit it.
 *
 * Safety: user's own account; unofficial protocol may trigger WhatsApp
 * risk controls - keep volume low. Auto-reply only for numbers in
 * rules.json; everything else is stored, never replied to.
 * Rules must never promise bookings, pay, or send personal info.
 */
const fs = require('fs');
const path = require('path');

const DIR = __dirname;
const DATA = process.env.WA_HOME || path.join(DIR, 'data');
const AUTH_DIR = path.join(DATA, 'auth');
const STORE = path.join(DATA, 'messages.jsonl');
const STATE_FILE = path.join(DATA, 'state.json');
const RULES_FILE = path.join(DATA, 'rules.json');
const LOG_FILE = path.join(DATA, 'wa.log');
const QR_PNG = path.join(DATA, 'qr.png');
const NOTIFY_QUEUE = path.join(DATA, 'notifications.jsonl');

function ensureData() { fs.mkdirSync(DATA, { recursive: true }); }
function ts() { return new Date().toISOString(); }
function log(msg) {
  const line = `[${ts()}] ${msg}`;
  console.log(line);
  try { ensureData(); fs.appendFileSync(LOG_FILE, line + '\n'); } catch (e) { /* ignore */ }
}

/** Normalize a phone number to digits (international, no +). */
function normalizeNumber(raw) {
  let n = String(raw || '').replace(/[^\d]/g, '');
  if (n.startsWith('00')) n = n.slice(2);
  return n;
}
function jidOf(number) { return `${normalizeNumber(number)}@s.whatsapp.net`; }
function numberOfJid(jid) { return String(jid || '').split('@')[0]; }

/**
 * Local notification queue: append one JSON line to
 * data/notifications.jsonl; an external hook/script can poll it with a
 * watermark and wake an agent only when there are new entries.
 * entry: {type, number, text, rule, stage, nextStage, note, suggestedReply}
 */
function notify(entry) {
  const rec = { at: ts(), ...entry };
  log(`NOTIFY: ${JSON.stringify(rec)}`);
  try {
    ensureData();
    fs.appendFileSync(NOTIFY_QUEUE, JSON.stringify(rec) + '\n');
  } catch (e) { log(`notify queue append failed: ${e.message}`); }
}

// ---------- store ----------
function storeMessage(rec) {
  ensureData();
  fs.appendFileSync(STORE, JSON.stringify(rec) + '\n');
}
function readStore() {
  try {
    return fs.readFileSync(STORE, 'utf8').trim().split('\n')
      .filter(Boolean).map((l) => { try { return JSON.parse(l); } catch (e) { return null; } })
      .filter(Boolean);
  } catch (e) { return []; }
}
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
  fs.writeFileSync(STATE_FILE, JSON.stringify(s, null, 2));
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
function matchWhen(when, text) {
  if (!when) return true;
  const t = String(text || '');
  if (when.priceBetween) {
    const p = extractPrice(t);
    if (p === null || p < when.priceBetween[0] || p > when.priceBetween[1]) return false;
  }
  if (when.any && !when.any.some((re) => new RegExp(re, 'i').test(t))) return false;
  if (when.all && !when.all.every((re) => new RegExp(re, 'i').test(t))) return false;
  if (when.none && when.none.some((re) => new RegExp(re, 'i').test(t))) return false;
  if (when.signals) {
    const hits = when.signals.filter((re) => new RegExp(re, 'i').test(t)).length;
    if (hits < (when.minSignals || 1)) return false;
  }
  return true;
}
/** Decide for one rule+stage+incoming text. Returns {reply,next,note}. */
function decide(rule, stage, text) {
  const st = (rule.stages || {})[stage];
  if (!st) return { reply: null, next: stage, note: `unknown stage ${stage}, no auto-reply` };
  if (!String(text || '').trim()) {
    return { reply: null, next: stage, note: 'empty/non-text message, ignored' };
  }
  for (const tr of st.transitions || []) {
    if (matchWhen(tr.when, text)) {
      return { reply: tr.reply || null, suggestedReply: tr.suggestedReply || null, next: tr.next || stage, note: tr.note || 'transition matched' };
    }
  }
  const d = st.default || {};
  return { reply: d.reply || null, suggestedReply: d.suggestedReply || null, next: d.next || stage, note: d.note || 'default, no auto-reply' };
}
function ruleForNumber(rules, number) {
  const n = normalizeNumber(number);
  return rules.find((r) => normalizeNumber(r.number) === n) || null;
}

// ---------- Baileys connection ----------
async function connect({ onMessage, exitOnOpen } = {}) {
  ensureData();
  const {
    default: makeWASocket, useMultiFileAuthState, DisconnectReason, fetchLatestBaileysVersion,
  } = require('@whiskeysockets/baileys');
  const qrcodeTerminal = require('qrcode-terminal');
  const QRCode = require('qrcode');
  let backoffMs = 2000;

  return new Promise((resolve, reject) => {
    let settled = false;
    async function attempt() {
      const { state: authState, saveCreds } = await useMultiFileAuthState(AUTH_DIR);
      let version;
      try { ({ version } = await fetchLatestBaileysVersion()); } catch (e) { /* default */ }
      const sock = makeWASocket({ auth: authState, version, printQRInTerminal: false });
      sock.ev.on('creds.update', saveCreds);
      sock.ev.on('connection.update', async (u) => {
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
          const me = sock.user ? sock.user.id : 'unknown';
          log(`WhatsApp connected as ${me}`);
          if (!settled) { settled = true; resolve(sock); }
          if (exitOnOpen) { /* caller closes */ }
        }
        if (connection === 'close') {
          const code = lastDisconnect && lastDisconnect.error &&
            lastDisconnect.error.output && lastDisconnect.error.output.statusCode;
          if (code === DisconnectReason.loggedOut) {
            log('Logged out. Delete data/auth and run `wa login` to scan again.');
            notify({ type: 'logged_out', text: 'WhatsApp 登录态失效（logged out），需删 data/auth 后重新 wa login 扫码。' });
            if (!settled) { settled = true; reject(new Error('logged out')); }
            else process.exit(1);
            return;
          }
          log(`Connection closed (code=${code}), reconnecting in ${backoffMs}ms...`);
          setTimeout(attempt, backoffMs);
          backoffMs = Math.min(backoffMs * 2, 60000);
        }
      });
      if (onMessage) {
        sock.ev.on('messages.upsert', ({ messages, type }) => {
          if (type === 'notify') onMessage(sock, messages);
        });
      }
    }
    attempt().catch(reject);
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
  if (online) {
    const sock = await connect({});
    console.log(`online check ok: ${sock.user && sock.user.id}`);
    await sock.end(undefined);
    process.exit(0);
  }
}

async function cmdSend(number, text) {
  if (!number || !text) { console.error('usage: wa send <number> <text>'); process.exit(2); }
  const jid = jidOf(number);
  const sock = await connect({});
  const sent = await sock.sendMessage(jid, { text });
  storeMessage({ id: sent.key.id, jid, number: normalizeNumber(number),
                 fromMe: true, at: ts(), text });
  log(`sent to ${jid}: ${JSON.stringify(text)}`);
  await sock.end(undefined);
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
    console.log(`created ${RULES_FILE} from rules.example.json (example rule)`);
    return;
  }
  const rules = loadRules();
  if (!rules.length) { console.log(`no rules in ${RULES_FILE} (run: wa rules init)`); return; }
  for (const r of rules) {
    console.log(`${r.name} number=${normalizeNumber(r.number)} stages=${Object.keys(r.stages || {}).join(',')}`);
  }
}

async function cmdWatch() {
  const rules = loadRules();
  const state = loadState();
  log(`watch starting; ${rules.length} auto-reply rule(s): ` +
      rules.map((r) => `${r.name}(${normalizeNumber(r.number)})`).join(', ') || '(none)');
  log('all new messages stored; auto-reply only for rule numbers');

  await connect({
    onMessage: async (sock, messages) => {
      for (const msg of messages) {
        try {
          if (!msg.message) continue;
          const jid = msg.key.remoteJid || '';
          if (jid.endsWith('@g.us') || jid === 'status@broadcast') continue;
          const id = msg.key.id;
          const number = numberOfJid(jid);
          const text = textOf(msg);
          if (!state.seenIds.includes(id)) {
            state.seenIds.push(id);
            storeMessage({ id, jid, number, fromMe: !!msg.key.fromMe, at: ts(), text });
          } else {
            continue; // dedup: process each message once
          }
          if (msg.key.fromMe) { saveState(state); continue; }
          log(`incoming from ${number}: ${JSON.stringify(text || '(non-text)')}`);

          const rule = ruleForNumber(rules, number);
          if (!rule) {
            saveState(state);
            notify({ type: 'message', number, text: text || '(非文本)', rule: null,
                     note: '无规则匹配，仅落盘，转告用户' });
            continue;
          }
          const stage = state.ruleStages[rule.name] || rule.initialStage || 'confirm';
          const d = decide(rule, stage, text);
          state.ruleStages[rule.name] = d.next;
          state.history.push({ at: ts(), rule: rule.name, id, incoming: text,
                               note: d.note, reply: d.reply, stageBefore: stage });
          saveState(state);
          log(`rule ${rule.name} stage ${stage}->${d.next}: ${d.note}`);
          if (d.reply) {
            const sent = await sock.sendMessage(jid, { text: d.reply });
            storeMessage({ id: sent.key.id, jid, number, fromMe: true, at: ts(), text: d.reply });
            log(`auto-replied to ${number}: ${JSON.stringify(d.reply)}`);
            notify({ type: 'rule_reply_sent', number, text, rule: rule.name,
                     stage, nextStage: d.next, note: d.note, sentReply: d.reply,
                     suggestedReply: d.suggestedReply });
          } else {
            notify({ type: 'rule_message', number, text: text || '(非文本)',
                     rule: rule.name, stage, nextStage: d.next, note: d.note,
                     suggestedReply: d.suggestedReply });
          }
        } catch (e) { log(`message handling error: ${e.message}`); }
      }
    },
  });
  log('watch running (Ctrl+C to stop)');
}

function cmdDryRun() {
  const example = JSON.parse(fs.readFileSync(path.join(DIR, 'rules.example.json'), 'utf8'));
  const rule = example.rules[0];
  console.log('=== wa dry-run: rule engine self test (no login, no send) ===');
  console.log(`rule: ${rule.name} number=${rule.number}`);
  console.log(`number normalize: "+20 123 456 7890" -> ${normalizeNumber('+20 123 456 7890')}, jid=${jidOf('+20 123 456 7890')}`);
  console.log(`rule match for +201234567890: ${!!ruleForNumber(example.rules, '+20 123 456 7890')}`);
  console.log(`rule match for +1234567890: ${!!ruleForNumber(example.rules, '+1 234 567 890')}`);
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
    console.log(`\n[${stage}] incoming: ${JSON.stringify(text)}`);
    console.log(`  note:  ${d.note}`);
    console.log(`  reply: ${d.reply ? JSON.stringify(d.reply) : '(none)'}`);
    console.log(`  next:  ${d.next}`);
  }
  console.log('\nDry-run only: no login, no message sent.');
}

function usage() {
  console.log(`wa - generic WhatsApp CLI for Muse

Usage:
  wa login                     QR login (terminal + data/qr.png), persists session
  wa status [--online]         login state / account / store+rules count
  wa send <number> <text>      send message (number any intl format, e.g. +20 123 456 7890)
  wa inbox [--limit N]         recent stored messages (default 20)
  wa read <number> [--limit N] stored messages with one number
  wa watch                     daemon: store all, auto-reply per data/rules.json
  wa rules [list|init]         list rules / init rules.json from example
  wa dry-run                   self-test rule engine (no login, no send)
  wa --help                    this help

Data dir: $WA_HOME or ${DATA} (auth/, messages.jsonl, state.json, rules.json, wa.log)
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
module.exports = { decide, normalizeNumber, jidOf, ruleForNumber, extractPrice };
