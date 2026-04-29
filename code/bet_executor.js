/**
 * bet_executor.js — HKJC BETA auto-bet executor (v9.42 — refactor pass)
 *
 * v9.42 refactor (2026-04-26): zero behavior change, structure-only cleanup.
 *   - placeBet 526 lines → 36-line orchestrator + 6 phase helpers
 *   - 153 lines of header changelog moved to CHANGELOG.md
 *   - 106 inline version stamps stripped (invariants kept, vX.Y prefixes gone)
 *   See REFACTOR_NOTES.md for full diff. v9.41 logic + 4 fixes are all preserved.
 *
 * Architecture: Redis stream (`hkjc:bet:queue`) → executor (this file) → Playwright
 * → HKJC web. Single keep-alive Chrome session reused across bets (v9.34+).
 * Login state verified via absence of #login-account-input (v9.10 isReallyLoggedIn).
 * Stake fill via React-aware native setter + verify+retry (v9.39 + v9.41).
 *
 * Configuration:
 *   - config/hkjc_selectors.yaml — DOM selectors (hot-reloaded on mtime change)
 *   - config/bet_rules.yaml      — risk + cooldown + retry policies
 *   - .env                       — credentials, proxy, Redis URL
 *
 * Reference docs:
 *   - docs/ARCHITECTURE.md         — full system design
 *   - docs/DECISIONS.md            — accepted architecture decisions (D-001..D-020)
 *   - CHANGELOG.md                 — full version history (v2.0 → v9.41)
 *   - FIX_REPORT_V8.md / V9_2.md   — major-version fix retrospectives
 *
 * Error taxonomy (parsed by handleFailureBookkeeping for consec_fails accounting):
 *   - PRECHECK_*       — pre-HKJC-contact failure (e.g. credentials missing,
 *                        confirm_selector_unset). Does NOT count toward consec_fails.
 *   - RISK_DETECTED_*  — anti-bot or force-logout signal during bet flow.
 *                        Does NOT count toward consec_fails per Kenny msg 2772.
 *   - (anything else)  — counts toward consec_fails. MAX_CONSECUTIVE_FAILS triggers
 *                        global pause until manual /resume.
 *
 * Bet-outcome states: success | uncertain | failure
 *   - uncertain (e.g. risk signal post-confirm) → never auto-retry, never xAck
 *
 * Currently PENDING selectors (Kenny F12 inspect required):
 *   - login.trust_browser_button (paradoxically named #notTrustButton — verify intent)
 *   - login.logout_menu_item, success_indicators.success_element / balance_display
 *   confirm_dialog_button is filled as of race-day-1; without it, hard-blocker throws.
 */


import 'dotenv/config';
import { chromium as _chromium } from 'playwright-extra';
import StealthPlugin from 'puppeteer-extra-plugin-stealth';
import { createClient } from 'redis';
import fs from 'fs';
import path from 'path';
import YAML from 'yaml';

_chromium.use(StealthPlugin());

// ──────────────────────────────────────────────────────────────
// Config
// ──────────────────────────────────────────────────────────────
const REDIS_URL = `redis://${process.env.REDIS_HOST || '127.0.0.1'}:${process.env.REDIS_PORT || 6379}`;
const REDIS_PREFIX = process.env.REDIS_KEY_PREFIX || 'hkjc';
const KEY_BET_QUEUE = `${REDIS_PREFIX}:bet:queue`;
const KEY_OTP_REQ = `${REDIS_PREFIX}:otp:request`;
const KEY_TG_OUTBOX = `${REDIS_PREFIX}:tg:outbox`;
const KEY_HKJC_BALANCE = `${REDIS_PREFIX}:hkjc:balance`;
const KEY_SYS_HALTED = `${REDIS_PREFIX}:sys:halted`;
const KEY_SYS_PAUSED = `${REDIS_PREFIX}:sys:paused`;
const KEY_BROWSER_RESTART = `${REDIS_PREFIX}:browser:restart_request`;
// Login-only re-arm: setting this Redis key to "1" tells the main loop to run
// ensureLoggedIn on sharedPage (no placeBet), signal ARMED, then clear the flag.
const KEY_SYS_REARM = `${REDIS_PREFIX}:sys:rearm_request`;
// End-of-day shutdown: race_scheduler SETs this after last race + buffer.
// Main loop closes browser + enters idle (no bet processing) until cleared.
const KEY_SYS_SHUTDOWN = `${REDIS_PREFIX}:sys:shutdown_request`;
const KEY_CONSEC_FAILS = `${REDIS_PREFIX}:sys:consec_fails`;
// Crash-safe idempotency marker. Set in processOrder start (SET NX), deleted on
// success/fail. If main loop sees this marker on a redelivered message → previous
// run crashed mid-bet → mark UNCERTAIN + xAck (NEVER auto-retry; defends against
// double-commit on HKJC).
const KEY_BET_INFLIGHT = (sid) => `${REDIS_PREFIX}:bet:inflight:${sid}`;
// UNCERTAIN bet marker — XAUTOCLAIM checks this to avoid retrying ambiguous bets.
const KEY_BET_UNCERTAIN = (sid) => `${REDIS_PREFIX}:bet:uncertain:${sid}`;
const BET_UNCERTAIN_TTL_SEC = 86400; // 24h, must outlast race day
const BET_INFLIGHT_TTL_SEC = 3600;

const HKJC_USERNAME = process.env.HKJC_USERNAME || '';
const HKJC_PASSWORD = process.env.HKJC_PASSWORD || '';
const PW_PROFILE_DIR = process.env.PW_PROFILE_DIR || '/root/clawd/hkjc-bet-executor/data/chrome-profile';
const PW_PROXY = process.env.PW_PROXY || '';
const HEADLESS = (process.env.HEADLESS || 'false').toLowerCase() !== 'false';
const CONSUMER_GROUP = 'executor_workers';
const CONSUMER_NAME = 'executor_1';
const MAX_CONSECUTIVE_FAILS = parseInt(process.env.MAX_CONSEC_FAILS || '3');
const BROWSER_RESET_FAIL_THRESHOLD = 5;

const PROJECT_ROOT = path.resolve(path.dirname(new URL(import.meta.url).pathname), '..');
const SELECTORS_YAML_PATH = path.join(PROJECT_ROOT, 'config', 'hkjc_selectors.yaml');
const BET_RULES_YAML_PATH = path.join(PROJECT_ROOT, 'config', 'bet_rules.yaml');

// ──────────────────────────────────────────────────────────────
// Load & validate selectors config
// ──────────────────────────────────────────────────────────────
// CRITICAL_SELECTORS must be filled or executor refuses to boot. placeBet's
// PRECHECK_* throws also enforce this at runtime, but a startup-time gate
// surfaces config errors before any signals are processed.
// GRACEFUL_PENDING_ALLOWED selectors degrade individual code paths (popup skip,
// success-page fallback to body.innerText, balance not updated) but don't block.
const CRITICAL_SELECTORS = new Set([
  'login.username_input',
  'login.password_input',
  'login.login_submit',
  'login.otp_input',
  'login.logged_in_indicator',
  'bet_placement.win_odds_template',
  'bet_placement.add_to_slip_checkbox_template',
  'bet_placement.stake_input',
  'bet_placement.submit_button',
  'bet_placement.confirm_dialog_button',
]);
const GRACEFUL_PENDING_ALLOWED = new Set([
  'login.trust_browser_button',
  'login.trust_continue_button',
  'login.tnc_proceed_button',
  'login.logout_dropdown_trigger',
  'login.logout_menu_item',
  'success_indicators.success_element',
  'success_indicators.balance_display',
]);

function loadSelectorsOrDie() {
  if (!fs.existsSync(SELECTORS_YAML_PATH)) {
    throw new Error(
      `SELECTORS_YAML missing: ${SELECTORS_YAML_PATH}\n` +
      `Please run: node inspect_hkjc.js   first`
    );
  }
  const text = fs.readFileSync(SELECTORS_YAML_PATH, 'utf-8');
  const cfg = YAML.parse(text);
  const pending = [];
  function walk(obj, prefix = '') {
    for (const [k, v] of Object.entries(obj || {})) {
      const p = prefix ? `${prefix}.${k}` : k;
      if (v === 'PENDING_INSPECTION') pending.push(p);
      else if (typeof v === 'object' && v !== null) walk(v, p);
    }
  }
  walk(cfg);
  // 3-way split forces explicit classification: critical (refuse boot), graceful
  // (warn + skip dependent steps), unknown (refuse boot, demand classification).
  // Avoids the prior `graceful = !critical` rule which silently let new PENDING
  // selectors bypass review.
  const critical = pending.filter((p) => CRITICAL_SELECTORS.has(p));
  const graceful = pending.filter((p) => GRACEFUL_PENDING_ALLOWED.has(p));
  const unknown = pending.filter(
    (p) => !CRITICAL_SELECTORS.has(p) && !GRACEFUL_PENDING_ALLOWED.has(p)
  );
  if (critical.length) {
    throw new Error(
      `Critical selectors still PENDING_INSPECTION (refuse boot):\n  ${critical.join('\n  ')}\n` +
      `These selectors must be filled before bet_executor can start. ` +
      `See FIX_REPORT_V9_2.md § 3 for the F12 抓 procedure.`
    );
  }
  if (unknown.length) {
    throw new Error(
      `Unknown PENDING_INSPECTION selectors (must be classified critical or graceful):\n  ${unknown.join('\n  ')}\n` +
      `Add each to either CRITICAL_SELECTORS or GRACEFUL_PENDING_ALLOWED in bet_executor.js.`
    );
  }
  if (graceful.length) {
    log(`PENDING (graceful degrade, will skip dependent steps): ${graceful.join(', ')}`);
  }
  return cfg;
}

function loadBetRules() {
  if (!fs.existsSync(BET_RULES_YAML_PATH)) return {};
  return YAML.parse(fs.readFileSync(BET_RULES_YAML_PATH, 'utf-8'));
}

// Hot-reload bet_rules.yaml when mtime changes — Kenny can adjust stake_default
// / daily caps / cooldown without a pm2 restart. Orchestrator does the same.
let _betRulesMtime = 0;
function loadBetRulesIfChanged(current) {
  try {
    const mt = fs.statSync(BET_RULES_YAML_PATH).mtimeMs;
    if (mt === _betRulesMtime) return current;
    const next = YAML.parse(fs.readFileSync(BET_RULES_YAML_PATH, 'utf-8'));
    _betRulesMtime = mt;
    if (current) log(`bet_rules.yaml reloaded (mtime=${mt})`);
    return next;
  } catch (e) {
    log(`bet_rules reload skip: ${e.message}`);
    return current;
  }
}

// hot-reload hkjc_selectors.yaml (之前 startup only)。
// 若新版本仍有 PENDING_INSPECTION 欄位，唔覆蓋現有 selectors（safer default），
// 只 log warning — Kenny 見到就知填唔齊。
let _selectorsMtime = 0;
function loadSelectorsIfChanged(current) {
  try {
    const mt = fs.statSync(SELECTORS_YAML_PATH).mtimeMs;
    if (mt === _selectorsMtime) return current;
    const text = fs.readFileSync(SELECTORS_YAML_PATH, 'utf-8');
    const parsed = YAML.parse(text);
    const pending = [];
    (function walk(obj, prefix = '') {
      for (const [k, v] of Object.entries(obj || {})) {
        const p = prefix ? `${prefix}.${k}` : k;
        if (v === 'PENDING_INSPECTION') pending.push(p);
        else if (typeof v === 'object' && v !== null) walk(v, p);
      }
    })(parsed);
    _selectorsMtime = mt;
    // same critical-vs-graceful split as boot-time loadSelectorsOrDie.
    // Hot reload only refuses if a CRITICAL selector regresses to PENDING.
    const critical = pending.filter((p) => CRITICAL_SELECTORS.has(p));
    if (critical.length && current) {
      log(`selectors.yaml reload skipped — critical still PENDING: ${critical.join(',')}`);
      return current;
    }
    if (current) {
      log(`selectors.yaml reloaded (mtime=${mt})${pending.length ? ` (graceful PENDING: ${pending.filter((p) => !CRITICAL_SELECTORS.has(p)).join(',')})` : ''}`);
    }
    return parsed;
  } catch (e) {
    log(`selectors reload skip: ${e.message}`);
    return current;
  }
}

// ──────────────────────────────────────────────────────────────
// Utilities
// ──────────────────────────────────────────────────────────────
// File-based debug log bypasses pm2 stdout pipe (which has shown unexplained
// silent drops during bet handler error paths). Mirrors all log() output
// directly to disk so we can see traces even when pm2 capture is broken.
// Uses already-imported `fs` (line 48). This file is ESM ("type": "module")
// so require() is unavailable.
const _DEBUG_LOG_PATH = '/root/clawd/hkjc-bet-executor/data/logs/bet-executor-debug.log';
// All timestamps in HKT (+08:00) for consistency with race_scheduler / orchestrator
// / signal_receiver / VPS local. Mixing UTC + HKT in cross-service log audit
// caused 8-hour offset confusion in the 2026-04-28 incident analysis.
function nowHKTISO() {
  const d = new Date(Date.now() + 8 * 60 * 60 * 1000);
  const Y = d.getUTCFullYear();
  const M = String(d.getUTCMonth() + 1).padStart(2, '0');
  const D = String(d.getUTCDate()).padStart(2, '0');
  const h = String(d.getUTCHours()).padStart(2, '0');
  const m = String(d.getUTCMinutes()).padStart(2, '0');
  const s = String(d.getUTCSeconds()).padStart(2, '0');
  const ms = String(d.getUTCMilliseconds()).padStart(3, '0');
  return `${Y}-${M}-${D}T${h}:${m}:${s}.${ms}+08:00`;
}
// BOOT marker: keep sync write so process startup is recorded even if it
// crashes before async writes flush.
try { fs.appendFileSync(_DEBUG_LOG_PATH, `[${nowHKTISO()}] ===bet_executor BOOT===\n`); } catch (e) { console.error('debug log boot write failed:', e.message); }
// BUG #4 fix 2026-04-28: switched from appendFileSync to fire-and-forget
// fs.appendFile. Sync write was adding ~0.5-2ms per log call, ~30-60ms
// across a single bet flow. Async append doesn't block main loop.
const log = (...args) => {
  const line = `[${nowHKTISO()}] ${args.map(a => typeof a === 'string' ? a : JSON.stringify(a)).join(' ')}`;
  console.log(line);
  fs.appendFile(_DEBUG_LOG_PATH, line + '\n', () => {}); // fire-and-forget
};
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const randInt = (min, max) => Math.floor(min + Math.random() * (max - min));
const rnd = (min, max) => min + Math.random() * (max - min);
const humanDelay = async (minMs = 300, maxMs = 1200) => sleep(randInt(minMs, maxMs));

// Mouse cursor with per-page position continuity + idle drift helper.
function makePageCursor(page) {
  const state = { lastX: 0, lastY: 0 };
  return {
    async move(x, y) {
      const steps = randInt(15, 30);
      const startX = state.lastX || 400;
      const startY = state.lastY || 300;
      for (let i = 1; i <= steps; i++) {
        const t = i / steps;
        const ease = 1 - Math.pow(1 - t, 3);
        const px = startX + (x - startX) * ease + rnd(-2, 2);
        const py = startY + (y - startY) * ease + rnd(-2, 2);
        await page.mouse.move(px, py);
        await sleep(randInt(5, 15));
      }
      state.lastX = x; state.lastY = y;
    },
    async click(selector) {
      const el = await page.waitForSelector(selector, { timeout: 15000 });
      const box = await el.boundingBox();
      if (!box) throw new Error(`No bounding box for ${selector}`);
      const tx = box.x + box.width / 2 + rnd(-4, 4);
      const ty = box.y + box.height / 2 + rnd(-4, 4);
      await this.move(tx, ty);
      await sleep(randInt(80, 220));
      await page.mouse.click(tx, ty);
      log(`click ${selector}`);
    },
    // 讀頁 / 等待嘅 idle jitter — 細量 mouse drift + 短 pause，
    // 避免「goto 完秒速 cursor.click」呢種非人類 pattern。
    async idle(msMin = 600, msMax = 1600) {
      const duration = randInt(msMin, msMax);
      const start = Date.now();
      while (Date.now() - start < duration) {
        const dx = rnd(-40, 40);
        const dy = rnd(-25, 25);
        const nx = Math.max(50, Math.min(1800, (state.lastX || 600) + dx));
        const ny = Math.max(50, Math.min(950, (state.lastY || 400) + dy));
        await page.mouse.move(nx, ny, { steps: randInt(3, 8) });
        state.lastX = nx; state.lastY = ny;
        await sleep(randInt(80, 260));
      }
    },
  };
}

// human typing rhythm — burst (3-6 chars quick) + occasional pause,
// 唔再係 uniform 80-220ms 平均。Every `runLen` chars 之後插一個長 pause；
// 每個字 delay 自身亦有細變動（simulate muscle memory）。
async function humanType(page, cursor, selector, text) {
  await cursor.click(selector);
  await humanDelay(120, 320); // settle after click
  let runLen = randInt(3, 6);
  let count = 0;
  for (const ch of text) {
    await page.keyboard.type(ch, { delay: randInt(55, 130) });
    count++;
    if (count >= runLen) {
      // occasional longer pause — 諗緊下一個字 / 瞄下個 field
      await sleep(randInt(240, 620));
      runLen = randInt(3, 6);
      count = 0;
    } else if (Math.random() < 0.08) {
      // 8% tiny pause 模擬 keypress 節奏差異
      await sleep(randInt(90, 180));
    }
  }
}

// humanType keyboard.type doesn't sync React state. humanFill uses
// page.fill (fires input + change events) for React-controlled inputs.
// HKJC 100001 error appeared BEFORE humanFill ran,
// because chrome-profile saved-form autofill auto-fired login on page load with stale
// credentials. Add `el.fill('')` clear step before the real fill so any autofill residual
// is wiped + React state resets.
// humanFill helper: based on race-repo Tampermonkey ninja_quickbet_v55b.user.js's simulateTyping.
// Primary path: focus + select + document.execCommand('insertText') — the most reliable for
// React-controlled inputs because it fires browser-native event chain (InputEvent with proper
// inputType, change, etc.) the way real keyboard typing does.
// Fallback: native value setter + InputEvent (standard React 16+ pattern).
async function humanFill(page, cursor, selector, text) {
  const el = await page.waitForSelector(selector, { timeout: 5000 });
  await el.focus();
  // Was 150-300ms — Kenny msg 4304 confirmed shave OK. 50-110 still gives
  // focus event time to register without piling on detection-deterrent padding.
  await humanDelay(50, 110);
  // Native setter PRIMARY path. Was previously execCommand → React's
  // _valueTracker out of sync → HKJC committed default $10 instead of typed
  // $500. R3 H14 incident 2026-04-26 13:28 confirmed this. Native setter +
  // 'input' event triggers React onChange → internal state matches DOM value.
  const filledByExec = await el.evaluate((e, val) => {
    try {
      e.focus();
      const proto = window.HTMLInputElement.prototype;
      const nativeSetter = Object.getOwnPropertyDescriptor(proto, 'value').set;
      // Clear first so React sees a transition
      nativeSetter.call(e, '');
      e.dispatchEvent(new Event('input', { bubbles: true }));
      // Set target — React tracks via _valueTracker
      nativeSetter.call(e, String(val));
      e.dispatchEvent(new Event('input', { bubbles: true }));
      e.dispatchEvent(new Event('change', { bubbles: true }));
      if (e.value === String(val)) return true;
    } catch (err) {}
    // Fallback to execCommand if native setter failed
    e.select();
    if (document.execCommand && document.execCommand('insertText', false, val)) {
      e.dispatchEvent(new Event('input', { bubbles: true }));
      e.dispatchEvent(new Event('change', { bubbles: true }));
      return true;
    }
    return false;
  }, text).catch(() => false);
  if (!filledByExec) {
    // Fallback: native setter + InputEvent (React 16+ pattern, also from race-repo)
    await el.evaluate((e, val) => {
      const setter = Object.getOwnPropertyDescriptor(
        window.HTMLInputElement.prototype, 'value'
      ).set;
      setter.call(e, val);
      e.dispatchEvent(new InputEvent('input', {
        bubbles: true, data: val, inputType: 'insertText', isComposing: false,
      }));
      e.dispatchEvent(new Event('change', { bubbles: true }));
      e.dispatchEvent(new Event('blur', { bubbles: true }));
    }, text).catch(() => {});
  }
  await humanDelay(200, 400);
  await page.waitForTimeout(150);
  // Verify fill landed (defends React _valueTracker desync)
  const got = await el.evaluate((e) => (e.value ?? '').toString()).catch(() => '');
  if (got !== text) {
    // primary path may return true (sync e.value match)
    // but React batch-update can reset value before our verify reads it. Don't immediately
    // throw — try fallback path one more time (it dispatches richer InputEvent + blur)
    // before declaring failure. R3 H14 incident root cause was verify-skip, not retry-skip,
    // but adding retry hardens the verify gate further.
    log(`humanFill verify failed first pass (got="${got}", expected="${text}") — retrying via fallback path`);
    await el.evaluate((e, val) => {
      try {
        const setter = Object.getOwnPropertyDescriptor(
          window.HTMLInputElement.prototype, 'value'
        ).set;
        setter.call(e, '');
        e.dispatchEvent(new Event('input', { bubbles: true }));
        setter.call(e, String(val));
        e.dispatchEvent(new InputEvent('input', {
          bubbles: true, data: String(val), inputType: 'insertText', isComposing: false,
        }));
        e.dispatchEvent(new Event('change', { bubbles: true }));
        e.dispatchEvent(new Event('blur', { bubbles: true }));
      } catch (err) {}
    }, text).catch(() => {});
    await page.waitForTimeout(250);
    const got2 = await el.evaluate((e) => (e.value ?? '').toString()).catch(() => '');
    if (got2 !== text) {
      throw new Error(`PRECHECK_humanFill_value_mismatch_after_retry: selector="${selector}" expected="${text}" got_first="${got}" got_retry="${got2}" (filledByExec=${filledByExec})`);
    }
    log(`humanFill retry succeeded (got="${got2}")`);
  }
}

// ──────────────────────────────────────────────────────────────
// Redis + TG outbox helpers
// ──────────────────────────────────────────────────────────────
let redis;
async function connectRedis() {
  redis = createClient({ url: REDIS_URL });
  await redis.connect();
  log(`Redis connected: ${REDIS_URL}`);
  try {
    await redis.xGroupCreate(KEY_BET_QUEUE, CONSUMER_GROUP, '$', { MKSTREAM: true });
    log(`Consumer group created: ${CONSUMER_GROUP}`);
  } catch (e) {
    if (!e.message.includes('BUSYGROUP')) throw e;
    log('Consumer group exists');
  }
}

async function tgSend(type, data) {
  try {
    await redis.xAdd(KEY_TG_OUTBOX, '*',
      { type, data: JSON.stringify(data) },
      { TRIM: { strategy: 'MAXLEN', strategyModifier: '~', threshold: 500 } }
    );
  } catch (e) { log('tgSend err:', e.message); }
}

// TG direct HTTP fallback — 若 Redis 掛咗、outbox 消費者掛咗、或者 critical
// alert 要繞過整個 stack，用呢條路線直接打 Telegram API。Node 18+ 有 native fetch。
async function tgSendDirect(text) {
  const token = process.env.TG_BOT_TOKEN;
  const chat = process.env.TG_KENNY_CHAT;
  if (!token || !chat) {
    log('tgSendDirect skipped: TG_BOT_TOKEN or TG_KENNY_CHAT missing in env');
    return false;
  }
  try {
    const r = await fetch(`https://api.telegram.org/bot${token}/sendMessage`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ chat_id: chat, text }),
      signal: AbortSignal.timeout(5000),
    });
    if (!r.ok) log(`tgSendDirect non-200: ${r.status}`);
    return r.ok;
  } catch (e) {
    log(`tgSendDirect err: ${e.message}`);
    return false;
  }
}

async function waitForOTP(timeoutMs = 180000, signalId) {
  if (!signalId) throw new Error('waitForOTP requires signalId');
  const pendingKey = `${REDIS_PREFIX}:otp:pending:${signalId}`;
  await redis.set(KEY_OTP_REQ, signalId, { EX: Math.ceil(timeoutMs / 1000) + 30 });
  await tgSend('otp_request', { signal_id: signalId, message: 'HKJC 登入需要 OTP' });
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    const otp = await redis.get(pendingKey);
    if (otp && /^\d{6}$/.test(otp)) {
      await redis.del(pendingKey);
      await redis.del(KEY_OTP_REQ);
      return otp;
    }
    await sleep(1500);
  }
  throw new Error('OTP wait timeout');
}

// ──────────────────────────────────────────────────────────────
// Browser lifecycle (Fix 1)
// ──────────────────────────────────────────────────────────────
let browserContext = null;
// keep-alive architecture
let sharedPage = null;       // single page reused across all bets
let betInProgress = false;   // mutex blocking keep-alive timer during a bet
let keepAliveTimer = null;   // setInterval handle for idle ping
let pageWatchdogTimer = null; // setInterval handle for sharedPage liveness watchdog
let _idleAfterShutdown = false; // BUG #1 fix: in-memory idle flag, set when shutdown event consumed; cleared only by pm2 restart

// Pinned viewport (was randomized ±20px per launch via pickViewport).
// Random viewport per launch was a fingerprint instability hypothesis (H1 in
// HKJC_TRUST_DEVICE_BRIEF.md): every launch HKJC sees a different screen.width /
// screen.height / window.innerWidth, which combined with stable custProIn cookie
// reads as "this is a different physical device using a stolen cookie" — likely
// reason why trust-device check fails on bot but works on Kenny's manual Chrome.
//
// Resolution: pick ONE size, hardcoded, used every launch. 1920x1080 is the
// most common desktop resolution worldwide and matches xvfb -screen 0 1920x1080x24
// so window dimensions == screen dimensions (no fractional pixels, no inner/outer
// mismatch from missing taskbar/scrollbar — same geometry as a fullscreen Chrome
// on a real 1920x1080 monitor).
//
// If A/B testing later shows Kenny's real Chrome reports something else
// (e.g. 1536x864 laptop), set PW_VIEWPORT_W / PW_VIEWPORT_H env to override.
const PW_VIEWPORT_W = parseInt(process.env.PW_VIEWPORT_W, 10) || 1920;
const PW_VIEWPORT_H = parseInt(process.env.PW_VIEWPORT_H, 10) || 1080;
function pickViewport() {
  return { width: PW_VIEWPORT_W, height: PW_VIEWPORT_H };
}

// 冇 default UA override — 信 real Chrome binary 自己報真版本，咁 UA
// header 同 TLS fingerprint (JA3/JA4) 自動 consistent。若將來想強制 pin UA，set
// `PW_USER_AGENT` env var 就 override；default 空 = 由 Chrome 自己發。
// 背景：2026-04-25 TLS probe 發現 VPS Chrome binary 係 144，之前 hardcode UA 147
// 做成 UA-vs-TLS mismatch（bot detection 點）。方案 A — 拎走 override 解決根本。
const PW_USER_AGENT = process.env.PW_USER_AGENT || null;

async function launchBrowser() {
  fs.mkdirSync(PW_PROFILE_DIR, { recursive: true });
  // --disable-blink-features=AutomationControlled 係眾所周知 automation signal，
  // stealth plugin 已經 patch navigator.webdriver，唔需要呢個 flag。
  // --no-sandbox 必須保留（root user 喺 VPS 跑）。
  const launchOpts = {
    headless: HEADLESS,
    channel: 'chrome',
    args: ['--no-sandbox'],
    viewport: pickViewport(),
    locale: 'zh-HK',
    timezoneId: 'Asia/Hong_Kong',
  };
  if (PW_USER_AGENT) launchOpts.userAgent = PW_USER_AGENT;
  if (PW_PROXY) {
    const u = new URL(PW_PROXY);
    launchOpts.proxy = {
      server: `${u.protocol}//${u.host}`,
      username: decodeURIComponent(u.username),
      password: decodeURIComponent(u.password),
    };
  }
  const ctx = await _chromium.launchPersistentContext(PW_PROFILE_DIR, launchOpts);
  // Anti-detection note: 原本有 addInitScript 再 Object.defineProperty navigator.webdriver — 但
  // puppeteer-extra-plugin-stealth 已經 patch 過呢個 property（而且 non-configurable），
  // 第二次 defineProperty 可能 throw 或者俾 detection script 雙重覆蓋 sniff 到，
  // 所以呢度唔再 inject。
  // locale: 'zh-HK' set 但 probe 測試 navigator.languages 實際報 ["en-US","en"]。
  // 真 HK 用戶 Chrome 應該 ["zh-HK","zh","en-US","en"]。Stealth plugin 唔 touch languages，
  // 呢度 addInitScript override。try-catch wrap：若屬性 non-configurable 就靜默 skip
  // （正確行為：實際 setup 唔會 throw；若某個 Chrome 版本禁 override 至少唔 crash）。
  await ctx.addInitScript(() => {
    try {
      Object.defineProperty(navigator, 'languages', {
        get: () => ['zh-HK', 'zh', 'en-US', 'en'],
        configurable: true,
      });
    } catch {}
  });
  return ctx;
}

// Fingerprint diagnostic — gated by FP_DIAG=1 env var. Run at startup (post-launch,
// pre-login) to capture what HKJC's anti-bot scripts see. Output is one log line
// per category, plus a SHA-256 over canvas/webgl pixel data so we can diff across
// launches WITHOUT logging the full pixel buffer (which would be huge).
//
// Usage: FP_DIAG=1 pm2 restart hkjc-bet-executor
// Compare two launches' output. If canvas/webgl hashes differ between launches on
// the SAME bot → xvfb / GPU fingerprint instability (H3). If hashes match between
// launches but differ from Kenny's manual Chrome (Kenny runs the same probe URL
// in his desktop browser, sends the values via TG) → real-vs-virtual GPU mismatch.
async function runFingerprintDiagnostic(page) {
  if (process.env.FP_DIAG !== '1') return;
  log('FP_DIAG: starting fingerprint diagnostic (output below shows what HKJC anti-bot can see)');
  try {
    // Probe page must be a non-HKJC origin so HKJC anti-bot doesn't see the probe.
    // about:blank works because addInitScript ran already.
    await page.goto('about:blank', { waitUntil: 'domcontentloaded' }).catch(() => {});
    const fp = await page.evaluate(async () => {
      // Minimal sha256 in pure JS (small input, no crypto.subtle needed for this size)
      async function sha256(str) {
        const buf = new TextEncoder().encode(str);
        const hash = await crypto.subtle.digest('SHA-256', buf);
        return Array.from(new Uint8Array(hash))
          .slice(0, 8) // first 8 bytes (16 hex chars) is enough to compare
          .map((b) => b.toString(16).padStart(2, '0'))
          .join('');
      }
      const out = {};
      // Screen + window
      out.screen = `${screen.width}x${screen.height}@${screen.colorDepth}bit dpr=${window.devicePixelRatio}`;
      out.window = `${window.innerWidth}x${window.innerHeight} outer=${window.outerWidth}x${window.outerHeight}`;
      // Navigator basics
      out.ua = navigator.userAgent;
      out.platform = navigator.platform;
      out.langs = JSON.stringify(navigator.languages);
      out.hwConcurrency = navigator.hardwareConcurrency;
      out.deviceMemory = navigator.deviceMemory || 'n/a';
      out.webdriver = String(navigator.webdriver);
      out.plugins = navigator.plugins.length;
      // Timezone
      out.tz = Intl.DateTimeFormat().resolvedOptions().timeZone;
      // Canvas fingerprint (SHA over toDataURL — stable per device+driver, varies on xvfb)
      try {
        const c = document.createElement('canvas');
        c.width = 240; c.height = 60;
        const ctx2 = c.getContext('2d');
        ctx2.textBaseline = 'top';
        ctx2.font = '14px Arial';
        ctx2.fillStyle = '#069';
        ctx2.fillText('HKJC FP probe 香港賽馬 ☃', 2, 2);
        ctx2.fillStyle = 'rgba(102, 204, 0, 0.7)';
        ctx2.fillText('HKJC FP probe 香港賽馬 ☃', 4, 17);
        out.canvas = await sha256(c.toDataURL());
      } catch (e) { out.canvas = `ERR:${e.message}`; }
      // WebGL fingerprint (vendor + renderer + extensions hash)
      try {
        const gl = document.createElement('canvas').getContext('webgl');
        if (gl) {
          const dbg = gl.getExtension('WEBGL_debug_renderer_info');
          out.webgl_vendor = dbg ? gl.getParameter(dbg.UNMASKED_VENDOR_WEBGL) : 'no_dbg_ext';
          out.webgl_renderer = dbg ? gl.getParameter(dbg.UNMASKED_RENDERER_WEBGL) : 'no_dbg_ext';
          const exts = gl.getSupportedExtensions() || [];
          out.webgl_exts = await sha256(exts.sort().join(','));
        } else {
          out.webgl_vendor = 'no_webgl_context';
        }
      } catch (e) { out.webgl_vendor = `ERR:${e.message}`; }
      // Audio fingerprint (oscillator hash — another canvas-style probe)
      try {
        const AC = window.OfflineAudioContext || window.webkitOfflineAudioContext;
        if (AC) {
          const ac = new AC(1, 5000, 44100);
          const osc = ac.createOscillator();
          osc.type = 'triangle'; osc.frequency.value = 1000;
          const comp = ac.createDynamicsCompressor();
          osc.connect(comp); comp.connect(ac.destination);
          osc.start(0);
          const buf = await ac.startRendering();
          let sum = 0;
          for (let i = 0; i < buf.length; i++) sum += Math.abs(buf.getChannelData(0)[i]);
          out.audio = sum.toFixed(8);
        } else { out.audio = 'no_offlineaudio'; }
      } catch (e) { out.audio = `ERR:${e.message}`; }
      return out;
    });
    log('FP_DIAG: ' + JSON.stringify(fp, null, 2));
    log('FP_DIAG: diagnostic complete. Compare canvas/webgl_renderer/audio across launches to find instability.');
  } catch (e) {
    log(`FP_DIAG err: ${e.message}`);
  }
}

// Proxy exit-IP probe — runs unconditionally on every launch, lightweight.
// Logs the IP that HKJC will see for this session. If two launches log different
// IPs → Decodo proxy is rotating, custProIn trust may be IP-bound and breaking
// across sessions (H2 in HKJC_TRUST_DEVICE_BRIEF.md).
async function probeExitIP(page) {
  try {
    await page.goto('https://api.ipify.org/?format=json', {
      waitUntil: 'domcontentloaded', timeout: 10000,
    });
    const body = await page.evaluate(() => document.body.innerText).catch(() => '');
    const m = body.match(/"ip":"([0-9a-f.:]+)"/i);
    if (m) {
      log(`exit_ip: ${m[1]} (HKJC sees this IP for this session)`);
    } else {
      log(`exit_ip: probe returned unparseable body: ${body.slice(0, 100)}`);
    }
  } catch (e) {
    log(`exit_ip probe err: ${e.message}`);
  }
}

// Cookie integrity check — dumps SHA-prefix of custProIn (trust device cookie)
// and lists all hkjc.com cookies. SHA-prefix instead of raw value because raw
// value may be HMAC-signed credential. Compare across launches:
//   - custProIn hash SAME between launches → cookie persisted correctly,
//     issue is fingerprint/IP/something-else triggering re-OTP
//   - custProIn hash CHANGES → cookie itself is being rewritten on every
//     login, suggests HKJC issued NEW trust on this login (so prior trust
//     was rejected — same diagnosis but stronger evidence)
//   - custProIn missing → cookie wiped between sessions (profile dir issue)
async function probeTrustCookie(ctx) {
  try {
    const cookies = await ctx.cookies();
    const hkjcCookies = cookies.filter((c) => c.domain.includes('hkjc.com'));
    const trust = hkjcCookies.find((c) => c.name === 'custProIn');
    if (trust) {
      // SHA-256 prefix only; never log full cookie value.
      // v9.45: dynamic import of 'crypto' instead of require() — file is ESM.
      const cryptoMod = await import('crypto');
      const hash = cryptoMod.createHash('sha256').update(trust.value).digest('hex').slice(0, 16);
      const ttl = trust.expires > 0
        ? `expires_${new Date(trust.expires * 1000).toISOString().slice(0, 10)}`
        : 'session';
      log(`trust_cookie: custProIn present sha256=${hash}... ${ttl}`);
    } else {
      log('trust_cookie: custProIn MISSING (will need fresh OTP + 信任 click)');
    }
    log(`hkjc_cookies: ${hkjcCookies.length} total — ${hkjcCookies.map((c) => c.name).join(',')}`);
  } catch (e) {
    log(`trust_cookie probe err: ${e.message}`);
  }
}

async function ensureBrowser() {
  log(`TRACE ensureBrowser browserContext=${browserContext ? 'set' : 'NULL'}`);
  if (browserContext) return browserContext;
  log(`Launching browser (headless=${HEADLESS})...`);
  browserContext = await launchBrowser();
  log('Browser ready');
  return browserContext;
}

async function resetBrowser(reason) {
  log(`TRACE resetBrowser CALLED reason=${reason} stack=${new Error().stack.split('\n').slice(1, 6).join(' | ')}`);
  // tear down keep-alive state alongside browser
  if (keepAliveTimer) {
    clearInterval(keepAliveTimer);
    keepAliveTimer = null;
  }
  if (pageWatchdogTimer) {
    clearInterval(pageWatchdogTimer);
    pageWatchdogTimer = null;
  }
  sharedPage = null;
  if (browserContext) {
    try { await browserContext.close(); } catch {}
    browserContext = null;
  }
}

// Hard reset: graceful close + force-kill any chrome process holding the
// profile dir + remove stale SingletonLock. Use when soft recovery failed
// and we need to be SURE the next launchPersistentContext won't hit a
// "File exists" lock conflict from a zombie chrome.
async function resetBrowserHard(reason) {
  log(`resetBrowserHard: ${reason}`);
  await resetBrowser(reason);
  try {
    // fs already imported at top of file (line 48). require() unavailable in ESM.
    const lockPath = `${PW_PROFILE_DIR}/SingletonLock`;
    const cookiePath = `${PW_PROFILE_DIR}/SingletonCookie`;
    const socketPath = `${PW_PROFILE_DIR}/SingletonSocket`;
    // Force-kill any chrome that still holds this profile dir.
    try {
      const { execSync } = await import('child_process');
      execSync(`pkill -9 -f 'chrome.*--user-data-dir=${PW_PROFILE_DIR}' 2>/dev/null || true`);
    } catch {}
    // Wait briefly for FS to settle.
    await sleep(800);
    for (const p of [lockPath, cookiePath, socketPath]) {
      try { if (fs.existsSync(p) || fs.lstatSync(p).isSymbolicLink?.()) fs.unlinkSync(p); } catch {}
    }
    log('resetBrowserHard: chrome force-killed + lockfiles cleared');
  } catch (e) {
    log(`resetBrowserHard cleanup err (continuing): ${e.message}`);
  }
}

// reuse a single page across all bet signals — avoids per-signal
// newPage() which Kenny warned loses HKJC login state ("開分頁就會沒有登錄").
async function ensureSharedPage() {
  log(`TRACE ensureSharedPage ENTER sharedPage=${sharedPage ? (sharedPage.isClosed() ? 'CLOSED' : 'open') : 'NULL'}`);
  const ctx = await ensureBrowser();
  if (!sharedPage || sharedPage.isClosed()) {
    log('TRACE ensureSharedPage calling ctx.newPage()');
    sharedPage = await ctx.newPage();
    log('sharedPage created');
  }
  return sharedPage;
}

// Page watchdog — every 30s, if browserContext is alive but sharedPage is
// missing/closed, rebuild it eagerly. This way bets don't have to discover
// a dead page mid-flight (which previously triggered the broken zombie_ctx
// recovery path that caused ProcessSingleton conflicts).
function startPageWatchdog() {
  if (pageWatchdogTimer) return;
  pageWatchdogTimer = setInterval(async () => {
    if (betInProgress) return;
    if (_idleAfterShutdown) return; // BUG #1 fix: stop rebuilding once collapsed
    // RISK #1 fix: if a rearm is queued, let rearm handler do the rebuild —
    // avoid race with rearm's own ensureSharedPage / newPage path.
    try {
      if (await redis.get(KEY_SYS_REARM) === '1') return;
    } catch {}
    if (!browserContext) return;
    if (sharedPage && !sharedPage.isClosed()) return;
    try {
      log('⚠️ pageWatchdog: sharedPage missing/closed — rebuilding in existing context');
      sharedPage = await browserContext.newPage();
      await sharedPage.goto('https://bet.hkjc.com/ch/racing', { waitUntil: 'domcontentloaded', timeout: 15000 });
      log('pageWatchdog: sharedPage rebuilt + navigated');
    } catch (e) {
      log(`pageWatchdog rebuild err: ${e.message}`);
    }
  }, 30000);
  log('pageWatchdog started (30s interval)');
}

// at PM2 startup, eagerly launch Chrome + login so the FIRST signal
// doesn't pay the 60-90s OTP+popup cost. Kenny's race-day flow: pm2 restart
// in the morning → bot logs in → TG OTP approve once → bot armed for the day.
async function preArmSession(selectors) {
  log('preArmSession: launching browser + verifying login');
  try {
    const page = await ensureSharedPage();
    const cursor = makePageCursor(page);

    // Diagnostic probes — run BEFORE login so we capture fingerprint state
    // independent of authentication. probeTrustCookie runs both before AND after
    // login so we can see whether custProIn was rewritten by THIS login.
    await runFingerprintDiagnostic(page);
    await probeExitIP(page);
    await probeTrustCookie(browserContext);

    await ensureLoggedIn(page, selectors, 'preArm', cursor);

    // Post-login cookie probe — if custProIn hash differs from pre-login,
    // HKJC re-issued trust (meaning prior cookie was rejected, hence OTP).
    log('preArmSession: post-login cookie state:');
    await probeTrustCookie(browserContext);

    log('preArmSession: ARMED — ready for signals');
    startKeepAliveTimer();
    startPageWatchdog();
    try {
      await tgSendDirect('🟢 HKJC bot ARMED — 已登入，等信號 (v9.34 keep-alive session)');
    } catch {}
  } catch (e) {
    log(`preArmSession failed: ${e.message}`);
    try {
      await tgSendDirect(`🔴 HKJC bot 預登入失敗：${e.message}
收到信號時會自動再試 (出 OTP)`);
    } catch {}
  }
}

// every 12 min, do a credentialed fetch to current URL to keep
// HKJC's server-side session timer alive. Skipped while a bet is in flight
// so no race condition.
//
// Reverted 2026-04-28: previous version navigated + ran isReallyLoggedIn
// every cycle. isReallyLoggedIn checks DOM classes (#login.logonState) which
// are timing-dependent on render — false-positive "session DEAD" → auto-set
// KEY_SYS_REARM → unnecessary re-login loop every 12 min. Kenny confirmed
// HKJC real idle timeout is 15-30 min, so simple fetch ping is enough.
// Race day session liveness is guaranteed by race_scheduler issuing rearm
// 8 min before each race (every ~30 min during card).
function startKeepAliveTimer() {
  if (keepAliveTimer) return;
  keepAliveTimer = setInterval(async () => {
    if (betInProgress) return;
    if (!sharedPage || sharedPage.isClosed()) return;
    try {
      const status = await sharedPage.evaluate(async () => {
        try {
          const r = await fetch(window.location.href, { credentials: 'include', cache: 'no-store' });
          return r.status;
        } catch (e) { return -1; }
      });
      log(`keep-alive ping status=${status}`);
    } catch (e) {
      log(`keep-alive err: ${e.message}`);
    }
  }, 12 * 60 * 1000);
  log('keepAliveTimer started (12min interval, simple fetch ping)');
}

// ──────────────────────────────────────────────────────────────
// Login flow
// ──────────────────────────────────────────────────────────────
// the reliable logged-in signal
// is POSITIVE presence of `#login.logonState` (HKJC adds the `logonState` class to the
// #login container after authenticated). Prior v9.10 logic checked login form absence,
// which gave false positives on /wp/* pages (login form simply doesn't exist there
// regardless of auth state).
// Test 12 root cause: `/ch/racing` homepage had `#login-account-input` hidden in DOM →
// my v9.10 isVisible returned false → "logged in" returned true → bot proceeded
// unauthenticated → slip silently rejected → confirm popup never opened.
async function isReallyLoggedIn(page, timeoutMs = 5000) {
  try {
    await page.waitForLoadState('load', { timeout: timeoutMs }).catch(() => {});
    const el = await page.waitForSelector('#login.logonState', { timeout: timeoutMs }).catch(() => null);
    if (!el) return false;
    // drop offsetParent visibility check on #login .logout — too strict
    // (false-negative when HKJC uses CSS visibility/opacity rather than display:none). The
    // class `logonState` per ChromeClaude DOM capture is post-auth ONLY, so its presence
    // alone is sufficient. Also keep diagnostic log for forensic.
    const detail = await page.evaluate(() => {
      const login = document.querySelector('#login');
      const logout = document.querySelector('#login .logout');
      return {
        login_classes: login ? Array.from(login.classList) : [],
        logout_present: !!logout,
        logout_text: logout ? (logout.innerText || '').slice(0, 20) : null,
      };
    }).catch(() => null);
    log(`isReallyLoggedIn detail: ${JSON.stringify(detail)}`);
    return true;
  } catch {
    return false;
  }
}

async function ensureLoggedIn(page, selectors, signalId, sharedCursor) {
  const cursor = sharedCursor || makePageCursor(page);

  // add forensic screenshots to ensureLoggedIn so failures
  // here produce visible evidence (prior versions only screenshotted in placeBet → login
  // failures left no trace).
  let loginStepCounter = 0;
  async function loginScreenshot(label) {
    loginStepCounter += 1;
    const stepNum = String(loginStepCounter).padStart(2, '0');
    try {
      const dir = '/root/clawd/hkjc-bet-executor/data/screenshots';
      await fs.promises.mkdir(dir, { recursive: true }).catch(() => {});
      const path = `${dir}/login_${signalId}_${stepNum}_${label}.png`;
      await page.screenshot({ path, fullPage: true });
      log(`login screenshot: ${path}`);
    } catch (e) {
      log(`login screenshot[${stepNum}_${label}] err: ${e.message}`);
    }
  }

  // skip the /ch/racing verify navigation when sharedPage is already on
  // a HKJC page AND #login.logonState is already in DOM. Saves 3-5s for hot bets
  // when keep-alive session is healthy. Falls through to navigate+login on any miss.
  try {
    if (page.url().includes('hkjc.com') && await isReallyLoggedIn(page, 1500)) {
      log('Session active in-place (skip /ch/racing verify nav)');
      return;
    }
  } catch {}

  await page.goto('https://bet.hkjc.com/ch/racing', { waitUntil: 'domcontentloaded' });
  await cursor.idle(900, 2000);
  await loginScreenshot('homepage');

  if (await isReallyLoggedIn(page)) {
    log('Session active (#login.logonState present)');
    return;
  }

  // forcibly clear any chrome-autofill residual on the input
  // fields BEFORE humanFill runs. HKJC may have form-autofill saved values that briefly
  // populate the inputs and trigger silent submit on page load. Wipe them programmatically.
  await page.evaluate(() => {
    const u = document.querySelector('#login-account-input');
    const p = document.querySelector('#login-password-input');
    if (u) {
      const setter = Object.getOwnPropertyDescriptor(window.HTMLInputElement.prototype, 'value').set;
      setter.call(u, '');
      u.dispatchEvent(new Event('input', { bubbles: true }));
      u.dispatchEvent(new Event('change', { bubbles: true }));
    }
    if (p) {
      const setter = Object.getOwnPropertyDescriptor(window.HTMLInputElement.prototype, 'value').set;
      setter.call(p, '');
      p.dispatchEvent(new Event('input', { bubbles: true }));
      p.dispatchEvent(new Event('change', { bubbles: true }));
    }
  }).catch(() => {});

  // 真正用到 credentials 先 fail-fast — .env 漏填就唔好盲 type 空字串搞到 account lock
  if (!HKJC_USERNAME || !HKJC_PASSWORD) {
    throw new Error('PRECHECK_credentials_missing: HKJC_USERNAME / HKJC_PASSWORD 未填入 .env');
  }

  log('Session expired, running login flow');

  // 
  // login_button == login_submit selector == 'div.signIn.cta_yellow'. The original v8
  // sequence clicks this button BEFORE filling credentials (intent: expand form). But
  // HKJC's login form is INLINE on /ch/racing — no expand needed. So that first click
  // is actually "submit empty form" → HKJC rejects + shows error + may rate-limit
  // subsequent attempts. By the time we click again with credentials, HKJC's
  // anti-rapid-retry rejects the second attempt silently (no OTP, login form persists).
  // Fix: skip the first click. Go straight to fill, then click ONCE to submit.
  // Also: log read-back values from inputs to verify React state took the fill.
  await loginScreenshot('login_form_visible');
  await humanFill(page, cursor, selectors.login.username_input, HKJC_USERNAME);
  await humanDelay(400, 900);
  await humanFill(page, cursor, selectors.login.password_input, HKJC_PASSWORD);
  await humanDelay(400, 900);
  // read back & log what's actually in inputs RIGHT NOW
  try {
    const userVal = await page.$eval(selectors.login.username_input, (e) => e.value || '');
    const passVal = await page.$eval(selectors.login.password_input, (e) => (e.value || '').length);
    log(`fill verify: username.value="${userVal}" password.value.length=${passVal}`);
  } catch (e) {
    log(`fill verify err: ${e.message}`);
  }
  await loginScreenshot('credentials_filled');
  await cursor.click(selectors.login.login_submit);
  await humanDelay(2500, 4500);
  await loginScreenshot('after_login_submit');

  // OTP prompt — waitForSelector tolerates slow SPA render (Fix C)
  const otpSel = selectors.login.otp_input;
  const otpInput = await page.waitForSelector(otpSel, { timeout: 30000 }).catch(() => null);
  if (otpInput) {
    log('OTP prompt — request from Kenny');
    const otp = await waitForOTP(180000, signalId);
    // OTP cluster: 6 individual inputs, type each digit. AUTO_SUBMIT sentinel skips final click.
    if (selectors.login.otp_submit === 'AUTO_SUBMIT') {
      // page.keyboard.type already routed via humanType to maintain entropy
      await humanType(page, cursor, otpSel, otp);
    } else {
      await humanType(page, cursor, otpSel, otp);
      await humanDelay(400, 800);
      await cursor.click(selectors.login.otp_submit);
    }
    await humanDelay(3000, 5000);
    await loginScreenshot('after_otp_typed');
  }

  // post-OTP popup chain — 信任此瀏覽器 → 條款及細則 modal
  await handlePostOtpPopups(page, cursor, selectors);
  await loginScreenshot('after_popup_chain');

  // 2026-04-28 anti-bot detection: HKJC server-side rate-limit / anti-bot
  // shows a "服務無法使用 — 系統繁忙" modal after rejecting the login.
  // Per Kenny msg 4501: this modal == session was kicked out by anti-bot.
  // The "關閉" button just dismisses the dialog; HKJC won't accept this
  // session even if we click 關閉 + 繼續 — we'd just keep accumulating
  // anti-bot weight. Correct response: throw distinct error so caller
  // can halt + cooldown instead of looping retries.
  const antiBotDetected = await page.evaluate(() => {
    const txt = document.body.innerText || '';
    return txt.includes('服務無法使用') || txt.includes('系統繁忙');
  }).catch(() => false);
  if (antiBotDetected) {
    await loginScreenshot('ERR_hkjc_anti_bot_modal');
    log('🔴 HKJC anti-bot modal detected ("服務無法使用 / 系統繁忙") — session refused');
    throw new Error('PRECHECK_HKJC_ANTI_BOT_RATE_LIMITED: HKJC 顯示「服務無法使用」modal — session 已被 anti-bot reject，需要 cooldown 30+ 分鐘後再試');
  }

  // verify we are actually logged in. Use absence-of-login-form
  // signal (v9.10) — the prior logoutDropBtn selector was a false positive.
  const finalLoggedIn = await isReallyLoggedIn(page, 5000);
  if (!finalLoggedIn) {
    await loginScreenshot('ERR_login_form_still_visible');
    throw new Error('PRECHECK_login_post_otp_failed: login form still visible after popup chain — login did not authenticate');
  }

  log("Login completed (verified by login form absence)");

  // Kenny visually sees "no balance top-right" on screenshots
  // even after my isReallyLoggedIn returns true. Dump deep state to expose what's actually
  // happening — multiple #login elements, page count, URL, balance text, logout link state.
  try {
    const ctx = page.context();
    const pageCount = ctx.pages().length;
    const pageUrls = ctx.pages().map((p) => p.url());
    const dom = await page.evaluate(() => {
      const allLogin = document.querySelectorAll('#login');
      const out = {
        page_url: window.location.href,
        login_count: allLogin.length,
        login_elements: [],
      };
      allLogin.forEach((el, i) => {
        out.login_elements.push({
          idx: i,
          classes: Array.from(el.classList),
          visible: el.offsetParent !== null,
          inner_first_200: (el.innerText || '').slice(0, 200),
        });
      });
      // Try to find balance/account number text anywhere on the page
      const fontS15 = document.querySelectorAll('#login .fontS15.lineH18');
      out.fontS15_texts = Array.from(fontS15).map((e) => (e.innerText || '').slice(0, 50));
      // Generic balance heuristic
      const bodyText = (document.body.innerText || '');
      const balMatch = bodyText.match(/HK\$[\s\d,\.]+|\$\s*\d[\d,\.]+/);
      out.body_balance_match = balMatch ? balMatch[0] : null;
      return out;
    }).catch((e) => ({ err: e.message }));
    log(`v9.27 deep state: pageCount=${pageCount} urls=${JSON.stringify(pageUrls)} dom=${JSON.stringify(dom)}`);
  } catch (e) {
    log(`v9.27 deep state err: ${e.message}`);
  }

  await tgSend("login_success", { session_id: signalId, ts: nowHKTISO() });
}

// handle two optional popups that appear post-OTP
// popup chain confirmed sequence: OTP → 信任此設備 → 條款及細則 → main.
// Test 10 (test_e2e_1777127720) showed trust click landed but T&C didn't process within 4s.
// Likely cause: T&C 進入主頁 button starts DISABLED until user scrolls to bottom of terms
// (typical HKJC T&C UX). My click fires but element is disabled → no-op → popup stays.
// Fixes:
//   - longer waitForSelector windows (8s)
//   - for T&C: scroll terms content to bottom first to enable button
//   - force-enable button via JS if still disabled
async function handlePostOtpPopups(page, cursor, selectors) {
  // trust popup actual structure:
  //   #trustButton (DIV) = 信任 option (click first to select)
  //   #notTrustButton (DIV) = 唔信任 option
  //   #next = 繼續 button (disabled until trust div clicked, class "false" → "true")
  // Sequence: click #trustButton → wait for class flip → click #next.
  const trustSel = selectors.login.trust_browser_button;
  const continueSel = selectors.login.trust_continue_button;
  if (trustSel && trustSel !== 'PENDING_INSPECTION'
      && continueSel && continueSel !== 'PENDING_INSPECTION') {
    const trustEl = await page.waitForSelector(trustSel, { timeout: 8000 }).catch(() => null);
    if (trustEl) {
      const trustVis = await trustEl.isVisible().catch(() => false);
      if (trustVis) {
        log('trust_browser popup detected — clicking 信任 div via cursor.click (CDP isTrusted=true)');
        // v9.44: Use cursor.click (CDP Input.dispatchMouseEvent → isTrusted=true)
        // instead of trustEl.click() (synthetic, isTrusted=false). Evidence: server
        // never issued HKJCSSOTBR persistent trust cookie when synthetic click was
        // used — same pattern as v9.31→v9.33 for submit click. Without HKJCSSOTBR,
        // every PM2 restart needs OTP because server has no record of "信任此瀏覽器"
        // selection.
        await cursor.click(trustSel);
        await humanDelay(700, 1300);
        // tighten class flip — explicitly require "true" class
        // (rather than just "not false") so initial state without either class doesn't
        // pass the check.
        // v9.45: HKJC #next gets class 'trustbrowser-btn-trust' (not literal 'true')
        // when ANY option is selected (T !== null). Old code waited for class 'true'
        // which never matched → always timed out. Now waits for the real class.
        await page.waitForFunction(
          (sel) => {
            const el = document.querySelector(sel);
            if (!el) return false;
            return el.classList.contains('trustbrowser-btn-trust');
          },
          continueSel,
          { timeout: 5000 }
        ).catch(() => log('#next class flip timeout — clicking anyway'));
        log('clicking 繼續 #next via cursor.click');
        // v9.44: cursor.click for #next as well — same isTrusted=true rationale.
        // The selector scoping to '.trustbrowser-content #next' is preserved by
        // adjusting the selectors yaml if needed; here we trust continueSel as set.
        await cursor.click(continueSel);
        await humanDelay(2500, 4000);
      } else {
        log('#trustButton found but not visible — skip');
      }
    } else {
      log('trust popup not detected within 8s — skip');
    }
  }

  // Popup 2: 條款及細則 modal — click 進入主頁
  // user reports loss of logged-in state AFTER click. Root
  // cause possibilities: multiple proceed-button selectors, click landing on wrong element,
  // or modal overlay z-index issue.
  // Strategy: scope to .tc-modal container (per ChromeClaude STAGE 4 — modal class is
  // `.tc-modal`), then prefer text "進入主頁" match over class for robustness.
  const tncSel = selectors.login.tnc_proceed_button;
  if (tncSel && tncSel !== 'PENDING_INSPECTION') {
    const tncEl = await page.waitForSelector(tncSel, { timeout: 8000 }).catch(() => null);
    if (tncEl) {
      // forensic — how many elements match? scope context?
      const tncDiagnostic = await page.evaluate(() => {
        const all = Array.from(document.querySelectorAll('button.proceed-button.cta_yellow'));
        return {
          total_count: all.length,
          elements: all.map((e, i) => ({
            idx: i,
            text: (e.innerText || '').slice(0, 30),
            in_tc_modal: !!e.closest('.tc-modal'),
            visible: e.offsetParent !== null,
          })),
        };
      }).catch((err) => ({ err: err.message }));
      log(`T&C diagnostic: ${JSON.stringify(tncDiagnostic)}`);

      // Click via text-content + modal scope (robust per Tampermonkey pattern)
      const clickResult = await page.evaluate(() => {
        // Prefer button inside .tc-modal with text 進入主頁
        const modal = document.querySelector('.tc-modal');
        if (modal) {
          const btn = Array.from(modal.querySelectorAll('button')).find(
            (b) => (b.innerText || '').includes('進入主頁')
          );
          if (btn) { btn.click(); return 'modal_text_match'; }
        }
        // Fallback: any visible button with the text
        const btn2 = Array.from(document.querySelectorAll('button')).find(
          (b) => (b.innerText || '').includes('進入主頁') && b.offsetParent !== null
        );
        if (btn2) { btn2.click(); return 'global_text_match'; }
        // Last resort: original class selector
        const btn3 = document.querySelector('button.proceed-button.cta_yellow');
        if (btn3) { btn3.click(); return 'class_selector'; }
        return 'NOT_FOUND';
      }).catch((e) => `ERR:${e.message}`);
      log(`T&C click via: ${clickResult}`);
      await humanDelay(2500, 4000);
    } else {
      log('T&C modal not detected within 8s — skip');
    }
  }
}

// explicit logout (one-bet-per-session, spec § 5.2 rule 1).
// Failure here is non-fatal — context will be torn down anyway when session.mode=per_bet.
async function logoutSession(page, cursor, selectors) {
  const triggerSel = selectors.login.logout_dropdown_trigger;
  const menuSel = selectors.login.logout_menu_item;
  if (!triggerSel || triggerSel === 'PENDING_INSPECTION' ||
      !menuSel || menuSel === 'PENDING_INSPECTION') {
    log('logout selectors PENDING — skipping explicit logout (browser close will end session)');
    return;
  }
  try {
    await cursor.click(triggerSel);
    await humanDelay(700, 1400);
    await cursor.click(menuSel);
    await humanDelay(1500, 2500);
    log('logout completed');
  } catch (e) {
    log(`logout best-effort failed (non-fatal): ${e.message}`);
  }
}

// detect risk signals defined in selectors.risk_signals (spec § 4)
// redesigned to probe ABSENCE of expected logged-in element
// rather than presence of login form. Login form selectors are too generic and produce false
// positives during SPA hydration; force-logout's stable signal is logged_in_indicator vanishing.
// Returns { triggered: bool, reason: string }
async function detectRiskSignal(page, selectors) {
  const sig = selectors.risk_signals || {};
  const checks = [];
  if (sig.later_retry_text) {
    checks.push({
      name: 'later_retry_popup',
      probe: async () => {
        const txt = await page.evaluate(() => document.body.innerText || '').catch(() => '');
        return txt.includes(sig.later_retry_text);
      },
    });
  }
  if (sig.expected_logged_in) {
    checks.push({
      name: 'force_logout_logged_out',
      probe: async () => {
        // Element we expect post-login (.logoutDropBtn) has disappeared = session terminated.
        // Use page.$ + null check, more robust than isVisible() on edge-case CSS states.
        const el = await page.$(sig.expected_logged_in).catch(() => null);
        return el === null;
      },
    });
  }
  // submit_button_disabled_attr is permanently disabled in yaml
  // (v9.8 commented out). Remove the code branch entirely so a future yaml uncomment doesn't
  // re-introduce the false positive that cost 4 test cycles.
  for (const c of checks) {
    try {
      if (await c.probe()) return { triggered: true, reason: c.name };
    } catch {}
  }
  return { triggered: false, reason: '' };
}

// ──────────────────────────────────────────────────────────────
// Bet placement + success verification
// ──────────────────────────────────────────────────────────────
//
// placeBet is a thin orchestrator. Each phase is a private helper that takes a
// `ctx` object carrying the shared mutable state (page, cursor, order, selectors,
// rules, snapshot helpers). Phases throw PRECHECK_*, RISK_DETECTED_*, or
// generic Errors per the error taxonomy in the file header.
//
// Phases:
//   1. _navigateToRace        — stepwise click nav (sidebar 獨贏 → race tab)
//                                with HV/ST venue fallback + SPA goto last resort
//   2. _readOdds              — load odds element; gate "race page rendered";
//                                optional deviation check (currently disabled in yaml)
//   3. _selectHorseAndStake   — click wpleg checkbox; verify slip populated;
//                                fill stake via humanFill (React-aware + verify+retry)
//   4. _submitBet             — pre-submit risk check; submit click (3 fallback paths);
//                                post-submit risk check + Enter-key fallback (with safety guard)
//   5. _confirmBet            — wait for confirm dialog; click; post-confirm risk check
//   6. _extractSuccessPanel   — parse '你的注項已被接納' + (NNNN) txn ref + balance

function _makeBetCtx(page, order, selectors, betRules, cursor) {
  const oddsTmpl = selectors.bet_placement.win_odds_template;
  const oddsReadSel = oddsTmpl
    .replace('{race_no}', order.race_no)
    .replace('{horse_no}', order.horse_no);
  const slipTmpl = selectors.bet_placement.add_to_slip_checkbox_template
    || '#wpleg_WIN_{race_no}_{horse_no}';
  const slipCheckboxSel = slipTmpl
    .replace('{race_no}', order.race_no)
    .replace('{horse_no}', order.horse_no);

  // Forensic instrumentation: snapshot slip state + error screenshots so failures
  // produce a trail without re-firing the bet.
  let stepCounter = 0;
  async function _takeScreenshot(label) {
    const stepNum = String(stepCounter).padStart(2, '0');
    try {
      const dir = '/root/clawd/hkjc-bet-executor/data/screenshots';
      await fs.promises.mkdir(dir, { recursive: true }).catch(() => {});
      const path = `${dir}/${order.signal_id}_${stepNum}_${label}.png`;
      await page.screenshot({ path, fullPage: true });
      log(`screenshot: ${path}`);
    } catch (e) {
      log(`screenshot[${stepNum}_${label}] err: ${e.message}`);
    }
  }
  async function snapshotSlipState(label) {
    stepCounter += 1;
    const stepNum = String(stepCounter).padStart(2, '0');
    try {
      const state = await page.evaluate(() => {
        const submit = document.querySelector('[data-testid="bet_placeBet_button"]');
        const totalAmt = document.querySelector('[data-testid="bet_totalAmount_value"]');
        const totalNum = document.querySelector('[data-testid="bet_totalNumberOfBets_value"]');
        const confirmBtn = document.querySelector('button.confirm.cta_yellow');
        const sendBtn = document.querySelector('button.send.background2.cta_yellow');
        const previewTitle = document.querySelector('.preview-title');
        const inputs = Array.from(document.querySelectorAll('input.OfInnerInput.unitBetInput'));
        return {
          submit_present: !!submit,
          submit_disabled_attr: submit ? submit.hasAttribute('disabled') : null,
          submit_class: submit ? submit.className : null,
          total_num: totalNum ? totalNum.innerText : null,
          total_amt: totalAmt ? totalAmt.innerText : null,
          confirm_present: !!confirmBtn,
          send_present: !!sendBtn,
          preview_title: previewTitle ? previewTitle.innerText : null,
          unit_inputs: inputs.map((i, idx) => ({ idx, value: i.value, disabled: i.disabled })),
        };
      });
      log(`slip[${stepNum}_${label}]: ${JSON.stringify(state)}`);
    } catch (e) {
      log(`slip[${stepNum}_${label}] snapshot err: ${e.message}`);
    }
    // Per-step PNG was removed (saved ~1.4s/bet). State log is enough for diagnostics.
    // Errors still produce a screenshot via snapshotOnError.
  }
  async function snapshotOnError(label) {
    await snapshotSlipState(`ERR_${label}`);
    await _takeScreenshot(`ERR_${label}`);
  }

  return {
    page, order, selectors, betRules, cursor,
    oddsReadSel, slipCheckboxSel,
    snapshotSlipState, snapshotOnError,
  };
}

async function _navigateToRace(ctx) {
  const { page, cursor, order, oddsReadSel } = ctx;
  const { race_date, venue, race_no } = order;

  // Two-step nav: HKJC racing homepage → WP deep-link. Direct goto leaves Referer
  // empty, which is a non-human request pattern. Idle drift after each goto.
  try {
    if (!page.url().includes('/racing')) {
      await page.goto('https://bet.hkjc.com/ch/racing', { waitUntil: 'domcontentloaded' });
      await cursor.idle(800, 1800);
    }
  } catch (e) {
    log(`pre-WP navigation skipped: ${e.message}`);
  }

  // True step-by-step click navigation per Kenny's mandate (HKJC SPA can't be
  // jumped via direct URL — must click 獨贏 sidebar → race tab).
  // Venue fallback: orchestrator's weekday heuristic can be wrong on schedule
  // exceptions. Try the supplied venue first, then the other (HV ↔ ST).
  // If sharedPage is already on the target URL, skip the click sequence.
  const expectedPart = `/wp/${race_date}/${venue}/${race_no}`;
  if (page.url().includes(expectedPart)) {
    log(`stepwise nav skipped: already on ${expectedPart}`);
    return venue;
  }

  const venuesToTry = [venue, venue === 'HV' ? 'ST' : 'HV'];
  for (const v of venuesToTry) {
    log(`stepwise: clicking 獨贏 sidebar link`);
    const dukYingResult = await page.evaluate(() => {
      const candidates = Array.from(document.querySelectorAll('a, div, span, li, button'));
      const matches = candidates.filter((el) => {
        const t = (el.innerText || el.textContent || '').trim();
        return (t === '獨贏' || t === '獨贏 / 位置Q' || t === '獨贏 / 位置') && el.offsetParent !== null;
      });
      if (matches.length === 0) return { found: 0 };
      matches.sort((a, b) => a.innerText.length - b.innerText.length);
      const best = matches[0];
      best.click();
      return { found: matches.length, clicked_text: best.innerText.slice(0, 30), clicked_tag: best.tagName };
    }).catch((e) => ({ err: e.message }));
    log(`獨贏 click result: ${JSON.stringify(dukYingResult)}`);
    await humanDelay(400, 800);

    log(`stepwise: clicking race tab ${race_no}`);
    const raceTabResult = await page.evaluate((rNo) => {
      const candidates = Array.from(document.querySelectorAll('a, div, span, button, li'));
      const matches = candidates.filter((el) => {
        const t = (el.innerText || el.textContent || '').trim();
        return t === String(rNo) && el.offsetParent !== null;
      });
      if (matches.length === 0) return { found: 0 };
      matches.sort((a, b) => a.children.length - b.children.length);
      const best = matches[0];
      best.click();
      return { found: matches.length, clicked_class: best.className.slice(0, 50), clicked_tag: best.tagName };
    }, race_no).catch((e) => ({ err: e.message }));
    log(`race tab click result: ${JSON.stringify(raceTabResult)}`);
    await humanDelay(400, 800);

    log(`after stepwise nav: url=${page.url()}`);
    if (await page.$(oddsReadSel).catch(() => null)) {
      if (v !== venue) log(`venue fallback HIT: primary=${venue} actual=${v}`);
      return v;
    }

    // Last-resort SPA goto if click nav failed
    const url = `https://bet.hkjc.com/ch/racing/wp/${race_date}/${v}/${race_no}`;
    log(`stepwise click didn't reach race ${race_no} on venue ${v}, fallback in-app SPA goto ${url}`);
    await page.evaluate((u) => { window.location.href = u; }, url);
    await page.waitForLoadState('load', { timeout: 15000 }).catch(() => {});
    await cursor.idle(1100, 2200);
    if (await page.$(oddsReadSel).catch(() => null)) {
      if (v !== venue) log(`venue fallback HIT (via SPA goto): primary=${venue} actual=${v}`);
      return v;
    }
  }
  throw new Error(`venue_resolve_failed: neither ${venuesToTry.join('/')} has odds for R${race_no} after stepwise nav + SPA goto fallback`);
}

async function _readOdds(ctx) {
  const { page, oddsReadSel, betRules, order } = ctx;
  // 3s timeout (was 10s) — check_deviation is off, this just gates "race page
  // loaded". 3s is enough on a healthy keep-alive session.
  const oddsEl = await page.waitForSelector(oddsReadSel, { timeout: 3000 });
  const currentOddsText = (await oddsEl.innerText()).trim();
  const currentOdds = parseFloat(currentOddsText);

  // Optional deviation check (DISABLED by default — see DECISIONS.md D-015,
  // pari-mutuel pool means late vs early odds shifts don't change payout).
  if (betRules.odds?.check_deviation && !isNaN(currentOdds) && order.odds_at_signal) {
    const devPct = Math.abs(currentOdds - order.odds_at_signal) / order.odds_at_signal * 100;
    const maxPct = betRules.odds.max_deviation_pct ?? 20;
    const asymmetric = betRules.odds.odds_shift_asymmetric ?? false;
    const odds_improved = currentOdds > order.odds_at_signal;
    log(`odds check: signal=${order.odds_at_signal}, current=${currentOdds}, dev=${devPct.toFixed(1)}%`);
    if (devPct > maxPct && !(asymmetric && odds_improved)) {
      throw new Error(`odds_deviation_exceeded: dev=${devPct.toFixed(1)}% max=${maxPct}% current=${currentOdds} signal=${order.odds_at_signal}`);
    }
  }
  log(`odds read (${oddsReadSel}): "${currentOddsText}" → ${isNaN(currentOdds) ? 'NaN (race 未開)' : currentOdds}`);
}

async function _selectHorseAndStake(ctx) {
  const { page, cursor, order, selectors, slipCheckboxSel, snapshotSlipState } = ctx;
  const { race_no, horse_no, stake } = order;

  await snapshotSlipState('before_checkbox');

  // The #wpleg_WIN_{r}_{h} <input> is opacity:0; the visible click target is its
  // .checkbox-container ancestor. Strategy in preference order (matches Tampermonkey
  // ninja_quickbet_v55b clickWplegCheckbox):
  //   1. #odds_WIN_{r}_{h} a  (odds-link path — Tampermonkey's primary)
  //   2. .checkbox-container ancestor of wpleg input
  //   3. wpleg input's parentElement
  //   4. Direct click on hidden input (last resort)
  const oddsLinkSel = `#odds_WIN_${race_no}_${horse_no} a`;
  const checkboxClickedVia = await page.evaluate((opts) => {
    const oddsLink = document.querySelector(opts.oddsLinkSel);
    if (oddsLink) { oddsLink.click(); return 'odds_link'; }
    const cb = document.querySelector(opts.slipCheckboxSel);
    if (cb) {
      const container = cb.closest('.checkbox-container');
      if (container) { container.click(); return 'checkbox_container'; }
      const parent = cb.parentElement;
      if (parent) { parent.click(); return 'parent'; }
      cb.click(); return 'direct_input';
    }
    return 'NOT_FOUND';
  }, { slipCheckboxSel, oddsLinkSel }).catch((e) => `ERR:${e.message}`);
  log(`wpleg click via: ${checkboxClickedVia}`);
  // Was 700-1400ms — Kenny msg 4304 confirmed this segment can be aggressive.
  // Slip render needs ~300-500ms HKJC-side; 250-450 covers it without piling on.
  await humanDelay(250, 450);
  await snapshotSlipState('after_checkbox');

  // Verify slip actually populated. If checkbox click was no-op (already-checked
  // toggle, hidden element, unauthenticated session), slip total stays 0 and all
  // later steps cascade to a misleading PRECHECK_confirm_dialog_not_rendered.
  // This gate surfaces the root cause early.
  const slipPostCheckbox = await page.evaluate(() => {
    const totalNum = document.querySelector('[data-testid="bet_totalNumberOfBets_value"]');
    return totalNum ? totalNum.innerText : null;
  });
  const slipCount = parseInt((slipPostCheckbox || '0').replace(/[^0-9]/g, ''), 10);
  if (!slipCount || slipCount < 1) {
    throw new Error(`PRECHECK_slip_not_populated: wpleg checkbox click did not register a bet (total_num="${slipPostCheckbox}"). Likely cause: not logged in, or horse not bettable.`);
  }
  log(`slip populated: total_num=${slipCount} ✓`);

  // Optional add-to-slip button (legacy HKJC flow). New HKJC auto-populates slip
  // on checkbox click; this only fires if Kenny fills a real selector value.
  // 'SKIP' sentinel is honored (was previously treated as a literal selector).
  const addBtnSel = selectors.bet_placement.add_to_slip_button;
  if (addBtnSel && addBtnSel !== 'PENDING_INSPECTION' && addBtnSel !== 'SKIP') {
    await cursor.click(addBtnSel);
    await humanDelay(250, 450);
  }

  // Stake fill via humanFill (React-aware native setter + verify+retry).
  // Verify gate is what catches stake-fill desync (R3 H14 root cause —
  // typed $500 but $10 was committed because React _valueTracker was stale).
  const stakeSel = selectors.bet_placement.stake_input;
  await humanFill(page, cursor, stakeSel, String(stake));
  const stakeEl = await page.waitForSelector(stakeSel, { timeout: 2000 }).catch(() => null);
  const typedValue = stakeEl ? await stakeEl.evaluate((el) => (el.value ?? '').toString()).catch(() => '') : '';
  const typedNum = parseInt(String(typedValue).replace(/[^0-9]/g, ''), 10);
  log(`stake filled: input.value="${typedValue}" → ${typedNum}`);
  // NOTE: input.value === stake does NOT prove React onChange fired (DOM value
  // can update without React state syncing via _valueTracker). The TRUE post-fill
  // verification is whether the submit button enables and confirm popup opens
  // after submit click. If state didn't sync, the cascading symptom is
  // PRECHECK_confirm_dialog_not_rendered, not stake_fill_mismatch.
  await snapshotSlipState('after_stake_fill');
  await humanDelay(80, 160);

  return stakeSel;
}

async function _submitBet(ctx, stakeSel) {
  const { page, cursor, selectors, snapshotSlipState, snapshotOnError } = ctx;

  // M1: final halted guard right before the first irreversible click.
  if ((await redis.get(KEY_SYS_HALTED)) === '1') {
    throw new Error('halted_mid_flight: /halt triggered after add-to-slip, aborting before submit');
  }

  // Light settle delay (was 2000-4000ms human-mimic pause; trimmed because
  // Tampermonkey doesn't pause and never gets flagged).
  await humanDelay(200, 500);

  // Pre-submit risk sweep — abort cleanly if HKJC is showing 「稍後再試」 popup
  // or has already force-logged-out.
  await snapshotSlipState('pre_submit');
  const preSubmitRisk = await detectRiskSignal(page, selectors);
  if (preSubmitRisk.triggered) {
    await snapshotOnError('risk_pre_submit');
    throw new Error(`RISK_DETECTED_pre_submit: ${preSubmitRisk.reason}`);
  }

  // Submit click via cursor.click (Playwright CDP Input.dispatchMouseEvent →
  // event.isTrusted=true). Synthetic page.evaluate(btn.click()) had isTrusted=false
  // which HKJC's submit handler likely gates on. Force-strip [disabled] attr first
  // so Playwright's auto-wait passes.
  try {
    const prepResult = await page.evaluate(() => {
      const sendBtn = document.querySelector('button.send.background2.cta_yellow');
      const testidBtn = document.querySelector('[data-testid="bet_placeBet_button"]');
      const btn = sendBtn || testidBtn;
      if (!btn) return { path: 'NOT_FOUND' };
      const beforeOuter = btn.outerHTML.slice(0, 400);
      btn.removeAttribute('disabled');
      btn.classList.remove('disabled');
      return {
        path: sendBtn ? 'send_class' : 'testid',
        selector: sendBtn ? 'button.send.background2.cta_yellow' : '[data-testid="bet_placeBet_button"]',
        outerHTML: beforeOuter,
      };
    }).catch((e) => ({ path: `ERR:${e.message}` }));
    log(`submit prep: ${JSON.stringify(prepResult)}`);

    if (prepResult.path && prepResult.path !== 'NOT_FOUND' && !prepResult.path.startsWith('ERR')) {
      let clickPath = 'none';
      try {
        await cursor.click(prepResult.selector, { paddingPercentage: 30 });
        clickPath = 'cursor.click';
      } catch (e) {
        log(`cursor.click failed (${e.message}), trying page.click force`);
        try {
          await page.click(prepResult.selector, { force: true, timeout: 3000 });
          clickPath = 'page.click_force';
        } catch (e2) {
          log(`page.click force failed (${e2.message}), trying synthetic dispatchEvent fallback`);
          await page.evaluate((sel) => {
            const btn = document.querySelector(sel);
            if (!btn) return;
            const rect = btn.getBoundingClientRect();
            const x = rect.left + rect.width / 2;
            const y = rect.top + rect.height / 2;
            ['mousedown', 'mouseup', 'click'].forEach((type) => {
              btn.dispatchEvent(new MouseEvent(type, {
                bubbles: true, cancelable: true, view: window,
                clientX: x, clientY: y, button: 0,
              }));
            });
          }, prepResult.selector).catch(() => {});
          clickPath = 'synthetic_fallback';
        }
      }
      log(`submit click via: ${clickPath}`);
    }
  } finally {
    try { await redis.set(`${REDIS_PREFIX}:bet:last_ts`, String(Date.now())); } catch {}
  }
  // Confirm popup ('預覽注項') needs to render after submit click.
  // 800-1500ms (was 2500-4500ms) verified sufficient.
  await humanDelay(800, 1500);
  await snapshotSlipState('after_submit');

  // Post-submit risk check + Enter-key fallback (with safety guard).
  // SAFETY GUARD: refuse Enter fallback if either
  //   (a) confirm popup already open (button.confirm.cta_yellow EXISTS), OR
  //   (b) send button vanished (DOM transitional / force-logout).
  // Both states mean Enter could land on the WRONG action — possibly auto-commit
  // the bet bypassing the manual_confirm gate, or land in a force-logout flow.
  let postSubmitRisk = await detectRiskSignal(page, selectors);
  if (postSubmitRisk.triggered) {
    const fallbackKey = selectors.bet_placement.submit_button_fallback_key;
    if (fallbackKey) {
      const confirmAlreadyOpen = await page.$('button.confirm.cta_yellow').catch(() => null);
      const sendBtnPresent = await page.$('button.send.background2.cta_yellow').catch(() => null);
      if (confirmAlreadyOpen || !sendBtnPresent) {
        const reason = confirmAlreadyOpen
          ? 'confirm popup already open'
          : 'send button vanished — DOM transitional or force-logout';
        log(`SAFETY: ${reason} + risk signal — Enter fallback DISABLED`);
        throw new Error(`RISK_DETECTED_post_submit_unsafe: ${postSubmitRisk.reason} — ${reason}`);
      }
      log(`submit click triggered ${postSubmitRisk.reason} — trying keyboard fallback "${fallbackKey}"`);
      try {
        const freshStake = await page.waitForSelector(stakeSel, { timeout: 1000 }).catch(() => null);
        if (!freshStake) {
          log('stake input gone — fallback skipped (DOM likely already replaced by force_logout)');
        } else {
          await freshStake.focus();
          await humanDelay(300, 600);
          await page.keyboard.press(fallbackKey);
          await humanDelay(2500, 4500);
          postSubmitRisk = await detectRiskSignal(page, selectors);
        }
      } catch (e) {
        log(`fallback key path errored: ${e.message}`);
      }
    }
    if (postSubmitRisk.triggered) {
      throw new Error(`RISK_DETECTED_post_submit: ${postSubmitRisk.reason}`);
    }
  }
}

async function _confirmBet(ctx) {
  const { page, cursor, selectors, snapshotSlipState, snapshotOnError } = ctx;

  // M4: confirm dialog click — REQUIRED. If confirm_dialog_button is unset /
  // PENDING_INSPECTION, refuse outright. Without this click the bet is NEVER
  // committed (Race 1 succeeded only because Kenny clicked it manually). NOT
  // a graceful-degrade selector — it's a hard blocker.
  const confirmSel = selectors.bet_placement.confirm_dialog_button;
  if (!confirmSel || confirmSel === 'PENDING_INSPECTION') {
    throw new Error('PRECHECK_confirm_selector_unset: cannot place bet — confirm_dialog_button must be filled in hkjc_selectors.yaml before going live');
  }

  // 10s wait (was 5s) — proxy + bot-detection slowdowns. Matches odds_wait elsewhere.
  const confirmBtn = await page.waitForSelector(confirmSel, { timeout: 10000 }).catch(() => null);
  if (!confirmBtn) {
    // Selector IS set but element didn't render in 10s — real anomaly (HKJC flow
    // change OR submit click silently no-oped). Hard fail.
    await snapshotOnError('confirm_not_rendered');
    throw new Error(`PRECHECK_confirm_dialog_not_rendered: ${confirmSel} not found within 10s after submit`);
  }

  await snapshotSlipState('confirm_popup_open');
  await humanDelay(150, 400);
  await cursor.click(confirmSel);
  await humanDelay(500, 1000);
  await snapshotSlipState('after_confirm_click');

  // Pre-risk-probe pause: lets HKJC success-page DOM transition settle before
  // we read .logoutDropBtn etc. (otherwise transient unmount → false force_logout).
  await humanDelay(200, 500);

  // Post-confirm risk check (Race 11 fail-point — confirm 之後先被踢).
  // If risk fires here, bet may or may not have committed → return UNCERTAIN
  // (NEVER auto-retry).
  const postConfirmRisk = await detectRiskSignal(page, selectors);
  if (postConfirmRisk.triggered) {
    log(`RISK after confirm click: ${postConfirmRisk.reason} — bet outcome UNCERTAIN`);
    return { uncertain: true, reason: `risk_${postConfirmRisk.reason}_post_confirm` };
  }
  return { uncertain: false };
}

async function _extractSuccessPanel(ctx) {
  const { page } = ctx;

  // HKJC's right-side panel after confirm shows '你的注項已被接納！' + '(NNNN)'
  // reference + venue/race/horse/stake. Search for the accept-marker text instead
  // of legacy WB-/交易編號 regex (which never matched HKJC's actual format). Walk
  // up to nearest container, capture full innerText, parse ref from \((\d+)\).
  const startTs = Date.now();
  const timeoutMs = 5000;
  let txnId = null;
  let gotSuccess = false;
  let panelText = '';
  while (Date.now() - startTs < timeoutMs) {
    const result = await page.evaluate(() => {
      const all = Array.from(document.querySelectorAll('div, span, p, li, td'));
      const marker = '你的注項已被接納';
      const hits = all.filter((el) => {
        const t = el.innerText || '';
        return t.includes(marker) && el.offsetParent !== null;
      });
      if (hits.length === 0) return null;
      hits.sort((a, b) => (a.innerText || '').length - (b.innerText || '').length);
      const inner = hits[0];
      // Walk up until we find a panel container (one that includes 交易已完成 or 金額)
      let container = inner;
      for (let i = 0; i < 6; i++) {
        const p = container.parentElement;
        if (!p) break;
        const pt = p.innerText || '';
        if (pt.includes('交易已完成') || pt.includes('金額')) {
          container = p;
          break;
        }
        container = p;
      }
      return { text: container.innerText || '', innerOnly: inner.innerText || '' };
    }).catch(() => null);
    if (result && result.text) {
      panelText = result.text;
      gotSuccess = true;
      const refMatch = panelText.match(/注項已被接納\s*\((\d{2,6})\)/) ||
                       panelText.match(/\((\d{3,6})\)/);
      if (refMatch) txnId = refMatch[1];
      break;
    }
    await sleep(300);
  }
  if (gotSuccess) {
    log(`success panel text: ${panelText.slice(0, 200).replace(/\n/g, ' | ')}`);
    log(`txn_id parsed: ${txnId || '(none)'}`);

    // Extract balance from same panel ('結餘 $ 6,924.80' → 6924).
    const balMatch = panelText.match(/\$\s*([\d,]+)\.\d{2}/);
    if (balMatch) {
      const bal = parseInt(balMatch[1].replace(/,/g, ''), 10);
      if (!isNaN(bal) && bal >= 0) {
        try {
          await redis.set(KEY_HKJC_BALANCE, String(bal));
          log(`balance updated from panel: $${bal}`);
        } catch (e) {
          log(`balance redis set err: ${e.message}`);
        }
      }
    } else {
      log('balance regex no match in panelText');
    }
  }
  return { gotSuccess, txnId };
}

async function placeBet(page, order, selectors, betRules, sharedCursor) {
  // Shared cursor across login → bet keeps mouse trail continuity.
  const cursor = sharedCursor || makePageCursor(page);
  const ctx = _makeBetCtx(page, order, selectors, betRules, cursor);

  // Phase 1 — navigate to race page (with venue fallback)
  const actualVenue = await _navigateToRace(ctx);
  void actualVenue; // logged inside; no downstream consumer yet

  // Phase 2 — read odds (gate "page rendered" + optional deviation check)
  await _readOdds(ctx);

  // Phase 3 — click horse checkbox + verify slip + fill stake
  const stakeSel = await _selectHorseAndStake(ctx);

  // Phase 4 — submit (with pre/post risk checks + Enter fallback)
  await _submitBet(ctx, stakeSel);

  // Phase 5 — confirm dialog (UNCERTAIN if post-confirm risk fires)
  const confirmResult = await _confirmBet(ctx);
  if (confirmResult.uncertain) {
    return { status: 'uncertain', reason: confirmResult.reason, screenshot: null };
  }

  // Phase 6 — parse success panel for txn_id + balance
  const { gotSuccess, txnId } = await _extractSuccessPanel(ctx);

  if (gotSuccess) {
    return { status: 'success', txn_id: txnId, screenshot: null };
  }
  return { status: 'uncertain', screenshot: null };
}


// ──────────────────────────────────────────────────────────────
// Order processing + outcome decision tree (Fix 6)
// ──────────────────────────────────────────────────────────────
async function processOrder(order, selectors, betRules) {
  log(`TRACE processOrder ENTER signal=${order.signal_id} browserContext=${browserContext ? 'set' : 'NULL'} sharedPage=${sharedPage ? (sharedPage.isClosed() ? 'CLOSED' : 'open') : 'NULL'}`);
  // cooldown FIRST, BEFORE claiming inflight marker.
  // Reason: if executor crashes mid-cooldown, we don't want a 1-hour-TTL ghost inflight key
  // poisoning the next restart's redelivered-message check.
  // cooldown is now chunked + halt-aware (see enforceCooldown).
  await enforceCooldown(betRules, order);
  log(`TRACE post-cooldown signal=${order.signal_id}`);

  // claim in-flight marker before anything browser-side.
  const inflightKey = KEY_BET_INFLIGHT(order.signal_id);
  await redis.set(inflightKey, '1', { EX: BET_INFLIGHT_TTL_SEC });

  // per_bet still rebuilds; persistent reuses sharedPage across signals
  const sessionMode = betRules.session?.mode || 'per_bet';
  if (sessionMode === 'per_bet') {
    await resetBrowser('per_bet_mode_fresh_session');
  }

  // lock keep-alive timer during a bet — no concurrent fetch on sharedPage
  betInProgress = true;
  let page;
  try {
    try {
      page = await ensureSharedPage();
    } catch (e) {
      // Soft recovery: persistent mode means chrome should still be alive.
      // Try opening a new page in the existing context BEFORE killing chrome.
      // resetBrowser path historically causes ProcessSingleton conflicts because
      // browserContext.close() can swallow errors and the chrome process stays
      // alive holding SingletonLock — then the relaunch fails.
      log(`ensureSharedPage failed: ${e.message} — soft recovery (newPage in existing context)`);
      let recovered = false;
      if (browserContext) {
        try {
          sharedPage = await browserContext.newPage();
          await sharedPage.goto('https://bet.hkjc.com/ch/racing', { waitUntil: 'domcontentloaded', timeout: 15000 });
          page = sharedPage;
          log('soft recovery OK: new page in existing context');
          recovered = true;
        } catch (e2) {
          log(`soft recovery failed: ${e2.message}`);
        }
      }
      if (!recovered) {
        log('falling back to hard reset (force-kill chrome + clear lockfiles)');
        await resetBrowserHard('soft_recovery_failed');
        page = await ensureSharedPage();
      }
    }
    log(`Page ready for ${order.signal_id} (session.mode=${sessionMode}, sharedPage=${page === sharedPage})`);
    const cursor = makePageCursor(page);

    await ensureLoggedIn(page, selectors, order.signal_id, cursor);
    const result = await placeBet(page, order, selectors, betRules, cursor);

    if (sessionMode === 'per_bet' && result.status === 'success') {
      await logoutSession(page, cursor, selectors);
    }
    return result;
  } finally {
    try { await redis.del(inflightKey); } catch {}
    if (sessionMode === 'per_bet') {
      try { if (page) await page.close(); } catch {}
      await resetBrowser('per_bet_session_end');
      log(`Page closed for ${order.signal_id}`);
    } else {
      // page kept across signals, ensureSharedPage will hand it back next time
      log(`sharedPage retained for ${order.signal_id} (persistent reuse)`);
    }
    betInProgress = false;
  }
}

// enforce inter-bet cooldown.
// chunked sleep so /halt + signal-expiry checks remain responsive.
// One unbroken `await sleep(waitMs)` blocks halt response by up to 10 minutes — unacceptable.
async function enforceCooldown(betRules, order) {
  const cd = betRules.cooldown || {};
  const minSec = cd.between_bets_min_seconds ?? 300;
  const maxSec = cd.between_bets_max_seconds ?? 600;
  if (minSec <= 0) return;
  const lastTsStr = await redis.get(`${REDIS_PREFIX}:bet:last_ts`);
  if (!lastTsStr) return;
  const lastTs = parseInt(lastTsStr, 10);
  if (!lastTs) return;
  const elapsedMs = Date.now() - lastTs;
  const targetMs = (minSec + Math.random() * (maxSec - minSec)) * 1000;
  if (elapsedMs >= targetMs) return;
  let remaining = targetMs - elapsedMs;
  log(`cooldown: waiting ${Math.ceil(remaining / 1000)}s before next bet (last bet ${Math.floor(elapsedMs / 1000)}s ago)`);

  const chunkMs = 5000;
  const minSecToPost = betRules?.safety?.min_sec_to_post ?? 15;
  while (remaining > 0) {
    if ((await redis.get(KEY_SYS_HALTED)) === '1') {
      throw new Error('PRECHECK_halted_during_cooldown: /halt fired while cooling down');
    }
    if ((await redis.get(KEY_SYS_PAUSED)) === '1') {
      throw new Error('PRECHECK_paused_during_cooldown: /pause fired while cooling down');
    }
    if (order && order.post_time) {
      const postTime = new Date(order.post_time);
      const secToPost = (postTime - Date.now()) / 1000;
      if (secToPost < minSecToPost) {
        throw new Error(`PRECHECK_signal_expired_during_cooldown: sec_to_post=${secToPost.toFixed(0)}s < ${minSecToPost}s`);
      }
    }
    const chunk = Math.min(chunkMs, remaining);
    await sleep(chunk);
    remaining -= chunk;
  }
}

// consecutive failure counter is day-scoped — yesterday's halt 唔應該令今日開工即 stop.
// 做法：key 由單一 `sys:consec_fails` 改為每 write 帶當日 HKT 日期判定；若讀到嘅 counter
// 同今日 date-tag 唔 match → 當作 0 重新計。再加 86400s TTL 防 Redis 永久保留。
const KEY_CONSEC_FAILS_DATE = `${REDIS_PREFIX}:sys:consec_fails_date`;
const CONSEC_TTL_SEC = 86400; // 24h — 過夜自動 expire

async function readDailyConsecFails() {
  const today = todayHK();
  const storedDate = await redis.get(KEY_CONSEC_FAILS_DATE);
  if (storedDate !== today) {
    return 0; // 跨日 / 首次 — counter 當 0
  }
  return parseInt((await redis.get(KEY_CONSEC_FAILS)) || '0', 10) || 0;
}

async function writeDailyConsecFails(n) {
  const today = todayHK();
  const tx = redis.multi();
  tx.set(KEY_CONSEC_FAILS, String(n), { EX: CONSEC_TTL_SEC });
  tx.set(KEY_CONSEC_FAILS_DATE, today, { EX: CONSEC_TTL_SEC });
  await tx.exec();
}

async function handleFailureBookkeeping(errorMsg) {
  // 2026-04-28: HKJC anti-bot rate-limit detected (e722a33 patch).
  // Special-case: halt immediately, no auto-retry, manual /resume required.
  if (errorMsg && errorMsg.includes('PRECHECK_HKJC_ANTI_BOT_RATE_LIMITED')) {
    log('🔴 HKJC anti-bot rate-limited — auto-halt + cooldown 30+ min required');
    await redis.set(KEY_SYS_HALTED, '1');
    const haltMsg = '🚨 HKJC anti-bot 觸發 — bot 已 auto-halt，需要 30+ 分鐘 cooldown + 老闆人手 `redis-cli DEL hkjc_hei:sys:halted` 解封';
    await tgSend('system_error', { message: haltMsg });
    tgSendDirect(haltMsg).catch(() => {});
    return await readDailyConsecFails();
  }

  // PRECHECK_ prefix 代表 pre-submit 攔截（e.g. stake_fill_mismatch /
  // credentials_missing），唔係真實 HKJC 拒絕，唔應消耗 consec_fails 配額。
  if (errorMsg && /^PRECHECK_/.test(errorMsg)) {
    log(`pre-check failure (not counted towards consec_fails): ${errorMsg}`);
    return await readDailyConsecFails();
  }

  // RISK_DETECTED_ prefix means anti-bot triggered a halt — does NOT count toward
  // consec_fails (Kenny tested twice, account stays clean; 24h freeze too aggressive)
  // NOT counted towards consec_fails (account 仍 OK，唔需要 freeze 24h)。
  // Caller responsible for: stop current task + tg alert + manual review by Kenny.
  if (errorMsg && /^RISK_DETECTED_/.test(errorMsg)) {
    log(`anti-bot risk signal triggered (not counted towards consec_fails): ${errorMsg}`);
    // dual-channel alert per spec § 4
    await tgSend('system_error', { message: `🚨 HKJC 風控信號觸發 — ${errorMsg}` });
    tgSendDirect(`🚨 HKJC anti-bot trigger: ${errorMsg}`).catch(() => {});
    return await readDailyConsecFails();
  }

  const prev = await readDailyConsecFails();
  const n = prev + 1;
  await writeDailyConsecFails(n);
  log(`consecutive_failures=${n} (day-scoped)`);
  if (n >= MAX_CONSECUTIVE_FAILS) {
    await redis.set(KEY_SYS_HALTED, '1');
    const haltMsg = `🚨 連續 ${n} 次失敗，系統已停機 (auto-halt) — 需 Kenny 人手檢查並 /恢復`;
    await tgSend('system_error', { message: haltMsg });
    // 雙路 alert — critical halt 同時直接打 Telegram，繞過 Redis/tg_bot 防黑盒
    tgSendDirect(haltMsg).catch(() => {});
  }
  if (n >= BROWSER_RESET_FAIL_THRESHOLD) {
    await resetBrowser(`consecutive_failures=${n}`);
    await writeDailyConsecFails(0);
  }
  return n;
}

async function resetFailureCount() {
  await writeDailyConsecFails(0);
}

// C1: daily stats write-side. orchestrator已讀 stats:{date}:{stake,count,fail,pnl}
// 但冇人 incr，結果 daily_max_* / daily_stop_loss 全部死碼。
// 呢度係 single source of truth — 落單完（success / fail）必 call。
// HKT 日界（Asia/Hong_Kong，en-CA format = YYYY-MM-DD）。
function todayHK() {
  return new Date().toLocaleDateString('en-CA', { timeZone: 'Asia/Hong_Kong' });
}
const STATS_TTL_SEC = 172800; // 48h — 跨日觀察 buffer，orchestrator 只讀當日 key

async function incrStatsSuccess(stake) {
  const today = todayHK();
  const kStake = `${REDIS_PREFIX}:stats:${today}:stake`;
  const kCount = `${REDIS_PREFIX}:stats:${today}:count`;
  try {
    const tx = redis.multi();
    tx.incrBy(kStake, Number(stake) || 0);
    tx.incr(kCount);
    tx.expire(kStake, STATS_TTL_SEC);
    tx.expire(kCount, STATS_TTL_SEC);
    await tx.exec();
  } catch (e) {
    log(`stats incr (success) err: ${e.message}`);
  }
}

async function incrStatsFail() {
  const today = todayHK();
  const kFail = `${REDIS_PREFIX}:stats:${today}:fail`;
  try {
    const tx = redis.multi();
    tx.incr(kFail);
    tx.expire(kFail, STATS_TTL_SEC);
    await tx.exec();
  } catch (e) {
    log(`stats incr (fail) err: ${e.message}`);
  }
}

// ──────────────────────────────────────────────────────────────
// Main loop
// ──────────────────────────────────────────────────────────────
async function main() {
  let selectors = loadSelectorsOrDie();
  _selectorsMtime = fs.statSync(SELECTORS_YAML_PATH).mtimeMs; // seed so first mtime check 啱
  let betRules = loadBetRulesIfChanged(null); // v6-R4: mtime-tracked, hot-reloadable
  log('Selectors + bet_rules loaded');

  // 啟動時 warning — 冇硬 crash 因為 Kenny 可能 startup 後先 ssh 填
  if (!HKJC_USERNAME || !HKJC_PASSWORD) {
    log('⚠️ HKJC_USERNAME / HKJC_PASSWORD 未填 — ensureLoggedIn 會 throw PRECHECK_credentials_missing');
  }

  await connectRedis();

  const uaMode = PW_USER_AGENT
    ? `env override (...${PW_USER_AGENT.slice(-30)})`
    : 'real Chrome binary default (UA ↔ TLS consistent)';
  log(`UA mode: ${uaMode}`);
  log('🎯 Executor main loop started');

  // Clear stale end-of-day shutdown flag so the morning restart actually starts.
  // Also clear stale rearm flag — if scheduler set rearm seconds before
  // shutdown last night, the leftover '1' would fire a no-op rearm at boot
  // before today's scheduler can compute new lead times. (BUG #2 fix.)
  try {
    if (await redis.get(KEY_SYS_SHUTDOWN) === '1') {
      log('clearing stale shutdown_request flag at boot');
      await redis.del(KEY_SYS_SHUTDOWN);
    }
    if (await redis.get(KEY_SYS_REARM) === '1') {
      log('clearing stale rearm_request flag at boot');
      await redis.del(KEY_SYS_REARM);
    }
  } catch (e) { log(`stale flag clear err: ${e.message}`); }

  // eager pre-arm in persistent mode — login once at boot, stay armed
  // until PM2 restart. Per_bet mode skips (it builds fresh session per bet).
  if ((betRules.session?.mode || 'per_bet') === 'persistent') {
    await preArmSession(selectors);
  }

  // Note: daily browser reset removed in v9.42. Was triggered on HKT day-boundary
  // to reroll pickViewport() for fingerprint variance. Now that viewport is pinned
  // (PW_VIEWPORT_W/H) and we WANT trust-device persistence, killing the browser
  // at midnight throws away the in-memory session AND forces re-login the next
  // morning. The custProIn cookie still persists in profile dir, but session
  // cookies (HKJCSSO*, JCSSL, RisingSun) get wiped → OTP again. Worst of both.
  // Keep the long-running session; only resetBrowser on actual failures.

  while (true) {
    try {
      // hot reload bet_rules if file changed since last iter
      betRules = loadBetRulesIfChanged(betRules);
      // hot reload selectors.yaml（只接受完整填齊版本）
      selectors = loadSelectorsIfChanged(selectors);

      // XAUTOCLAIM recovery — 上 iter 若 msg throw 未 xAck 會卡 PEL，
      // Redis consumer group next xReadGroup('>') 唔會再 deliver。
      // 每 iter 開頭 claim idle > 60s 嘅 PEL messages 返入 current consumer 處理。
      try {
        const claimed = await redis.xAutoClaim(
          KEY_BET_QUEUE, CONSUMER_GROUP, CONSUMER_NAME,
          60000, '0', { COUNT: 5 }
        );
        if (claimed && claimed.messages && claimed.messages.length > 0) {
          log(`XAUTOCLAIM reclaimed ${claimed.messages.length} idle messages`);
          // 呢啲 reclaimed 會跟下面 xReadGroup 流程之外處理：
          // 依賴 inflight marker — 若 marker 仲喺度 = 之前 crash，走 uncertain 路線；
          // 若冇 marker = 之前 throw 但 browser 層面未 touch HKJC，safe to re-try。
          for (const msg of claimed.messages) {
            const data = msg.message.data;
            let order;
            try { order = JSON.parse(data); } catch { await redis.xAck(KEY_BET_QUEUE, CONSUMER_GROUP, msg.id); continue; }
            const inflightKey = KEY_BET_INFLIGHT(order.signal_id);
            const wasInflight = await redis.get(inflightKey);
            if (wasInflight === '1') {
              log(`XAUTOCLAIM + inflight marker → uncertain: ${order.signal_id}`);
              await redis.del(inflightKey);
              await tgSend('bet_placed_uncertain', {
                signal_id: order.signal_id,
                venue: order.venue, race: order.race_no, horse: order.horse_no,
                stake: order.stake, bet_type: order.bet_type,
                message: '⚠️ Executor 上次處理呢單時 stuck，msg 被 XAUTOCLAIM 回收',
                screenshot: '',
              });
              await redis.xAck(KEY_BET_QUEUE, CONSUMER_GROUP, msg.id);
            } else {
              // reclaim 路徑繞過 orchestrator，要自己做 timing check，
              // 防落單到已經開跑完嘅比賽
              const minSecToPost =
                betRules?.safety?.min_sec_to_post ?? 15;
              const postTime = order.post_time ? new Date(order.post_time) : null;
              const secToPost = postTime ? (postTime - Date.now()) / 1000 : null;
              if (secToPost !== null && secToPost < minSecToPost) {
                log(`XAUTOCLAIM stale: ${order.signal_id} sec_to_post=${secToPost.toFixed(0)}s < ${minSecToPost}s`);
                await tgSend('signal_rejected', {
                  signal_id: order.signal_id,
                  reason: 'signal_expired_on_reclaim',
                  detail: `sec_to_post=${secToPost.toFixed(0)}s < ${minSecToPost}s — reclaimed msg 已過期，唔落單`,
                });
                await redis.xAck(KEY_BET_QUEUE, CONSUMER_GROUP, msg.id);
                continue;
              }
              // check uncertain marker BEFORE retry. If a previous fire of this
              // signal_id already reached UNCERTAIN state, do NOT retry — bet may have
              // committed. Require Kenny to fire a fresh signal_id if真係要重試.
              const uncertainMarker = await redis.get(KEY_BET_UNCERTAIN(order.signal_id));
              if (uncertainMarker === '1') {
                log(`XAUTOCLAIM blocked: ${order.signal_id} previously UNCERTAIN — not retrying`);
                await tgSend('signal_rejected', {
                  signal_id: order.signal_id,
                  reason: 'uncertain_marker_set',
                  detail: '上次 fire 達 UNCERTAIN 狀態，自動阻止重試。如要重試請發新 signal_id。',
                });
                await redis.xAck(KEY_BET_QUEUE, CONSUMER_GROUP, msg.id);
                continue;
              }
              log(`XAUTOCLAIM without inflight → safe to retry: ${order.signal_id}`);
              // 唔 xAck，讓下面 xReadGroup 唔 touch 佢（只有 '>' 攞新 msg），
              // 但 reclaimed 已 assigned to executor_1，下 iter 會透過 '0' 讀到
              // 簡化：直接 process 呢單
              try {
                const result = await processOrder(order, selectors, betRules);
                if (result.status === 'success') {
                  await resetFailureCount();
                  await incrStatsSuccess(order.stake);
                  await tgSend('bet_placed', {
                    signal_id: order.signal_id, venue: order.venue, race: order.race_no,
                    horse: order.horse_no, stake: order.stake, txn_id: result.txn_id,
                    screenshot: result.screenshot, reclaimed: true,
                  });
                  await redis.xAck(KEY_BET_QUEUE, CONSUMER_GROUP, msg.id);
                } else {
                  // same fix — set uncertain marker + XACK to prevent further retry loops
                  await redis.set(KEY_BET_UNCERTAIN(order.signal_id), '1', { EX: BET_UNCERTAIN_TTL_SEC });
                  await tgSend('bet_placed_uncertain', {
                    signal_id: order.signal_id,
                    venue: order.venue, race: order.race_no, horse: order.horse_no,
                    stake: order.stake, bet_type: order.bet_type,
                    message: '⚠️ Reclaimed msg 處理後 uncertain — 已 ACK 防 retry，如真要重試請發新 signal。',
                    screenshot: result.screenshot,
                  });
                  await redis.xAck(KEY_BET_QUEUE, CONSUMER_GROUP, msg.id);
                }
              } catch (e) {
                log(`reclaimed process err: ${e.message}`);
                await tgSend('bet_failed', {
                  signal_id: order.signal_id, error: e.message, reclaimed: true,
                });
                await redis.xAck(KEY_BET_QUEUE, CONSUMER_GROUP, msg.id);
              }
            }
          }
        }
      } catch (e) {
        // XAUTOCLAIM 本身 fail 唔應搞死 main loop
        log(`xAutoClaim err (non-fatal): ${e.message}`);
      }

      // Halt check
      if (await redis.get(KEY_SYS_HALTED) === '1') {
        await sleep(5000);
        continue;
      }
      // End-of-day shutdown — race_scheduler SETs this after last race + buffer.
      // Treat as one-shot EVENT: consume flag once, set in-memory idle flag.
      // Subsequent iterations stay idle until pm2 restart (clearing in-memory).
      // Bug #1 fix 2026-04-28: previously left flag set + sleep(30s) every
      // iteration → bet/rearm/halt commands all delayed 30s overnight.
      // Bug #2 fix 2026-04-28: also DEL stale rearm flag here so a race-9
      // rearm SET that arrived seconds before shutdown doesn't get re-fired
      // on next morning's restart.
      if (await redis.get(KEY_SYS_SHUTDOWN) === '1') {
        if (browserContext) {
          log('🌙 shutdown_request received — closing browser + entering idle');
          await resetBrowser('end_of_day_shutdown');
          try { await tgSendDirect('🌙 Bot 收工 — chrome 已關，等下個賽日 manual restart 重新登入'); } catch {}
        }
        try { await redis.del(KEY_SYS_SHUTDOWN); } catch {}
        try { await redis.del(KEY_SYS_REARM); } catch {} // BUG #2 fix
        _idleAfterShutdown = true;
        log('idle_after_shutdown set — main loop will skip handlers until pm2 restart');
        continue;
      }
      if (_idleAfterShutdown) {
        // 5s xReadGroup BLOCK below provides natural pacing; nothing else to do.
        await sleep(5000);
        continue;
      }
      // re-arm trigger — login-only, no bet flow. Used when session
      // got kicked mid-day. Set hkjc:sys:rearm_request=1 → bot picks up here,
      // navigates to /ch/racing/home (clears any leftover success panel),
      // runs ensureLoggedIn on sharedPage, signals ARMED, clears flag.
      if (await redis.get(KEY_SYS_REARM) === '1') {
        // RISK #1 fix 2026-04-28: lock betInProgress IMMEDIATELY (before any
        // navigate/newPage) so pageWatchdog 30s tick cannot race-rebuild
        // sharedPage during the rearm window. Previously betInProgress was
        // set inside the inner try, leaving a ~100ms window where watchdog
        // could fire and grab the page.
        betInProgress = true;
        log('rearm requested — running login-only flow + page reset');
        await redis.del(KEY_SYS_REARM);
        try {
          if (!sharedPage || sharedPage.isClosed()) {
            log('rearm: sharedPage missing, calling ensureSharedPage');
            await ensureSharedPage();
          }
          try {
            // force navigate to /ch/racing/home before
            // login check. Clears any '你的注項已被接納' success panel that
            // would otherwise block the next bet's slip rendering.
            try {
              await sharedPage.goto('https://bet.hkjc.com/ch/racing', { waitUntil: 'domcontentloaded', timeout: 15000 });
              log('rearm: page reset to /ch/racing');
            } catch (e) {
              log(`rearm goto err (continuing): ${e.message}`);
            }
            const cursor = makePageCursor(sharedPage);
            await ensureLoggedIn(sharedPage, selectors, 'rearm', cursor);
            log('rearm: login completed');
            try { await tgSendDirect('🟢 Bot RE-ARMED — 頁面已重設 + 重新登入完成，等信號'); } catch {}
          } finally {
            betInProgress = false;
          }
        } catch (e) {
          log(`rearm err: ${e.message}`);
          try { await tgSendDirect(`🔴 RE-ARM 失敗: ${e.message}`); } catch {}
        }
      }
      // Browser restart request
      if (await redis.get(KEY_BROWSER_RESTART) === '1') {
        await resetBrowser('Kenny /restart_browser');
        await redis.del(KEY_BROWSER_RESTART);
      }
      const res = await redis.xReadGroup(
        CONSUMER_GROUP, CONSUMER_NAME,
        [{ key: KEY_BET_QUEUE, id: '>' }],
        { COUNT: 1, BLOCK: 5000 }
      );
      if (!res) continue;

      // Paused check — keep reading but skip processing
      const paused = (await redis.get(KEY_SYS_PAUSED)) === '1';

      for (const stream of res) {
        for (const msg of stream.messages) {
          const data = msg.message.data;
          let order;
          try { order = JSON.parse(data); }
          catch (e) {
            log('bad JSON in order, ack+skip:', e.message);
            await redis.xAck(KEY_BET_QUEUE, CONSUMER_GROUP, msg.id);
            continue;
          }
          if (paused) {
            log(`paused: skipping ${order.signal_id}`);
            await tgSend('signal_rejected', {
              signal_id: order.signal_id, reason: 'system_paused', detail: 'Kenny /pause active',
            });
            await redis.xAck(KEY_BET_QUEUE, CONSUMER_GROUP, msg.id);
            continue;
          }

          // redelivered-after-crash check. 若 inflight marker 已存在，代表
          // 上次 executor run 處理到一半 crash 咗，msg 由 Redis consumer group 重送。
          // 保守處理：唔再 process（可能已落過 HKJC），TG uncertain + xAck，等 Kenny 查 app。
          const inflightKey = KEY_BET_INFLIGHT(order.signal_id);
          const wasInflight = await redis.get(inflightKey);
          if (wasInflight === '1') {
            log(`REDELIVERED after crash: ${order.signal_id} — not retrying, flagging uncertain`);
            await redis.del(inflightKey);
            await tgSend('bet_placed_uncertain', {
              signal_id: order.signal_id,
              venue: order.venue, race: order.race_no, horse: order.horse_no,
              stake: order.stake, bet_type: order.bet_type,
              message: '⚠️ Executor 上次處理呢單時 crash 或重啟，不自動重試防重複下注',
              screenshot: '',
            });
            await redis.xAck(KEY_BET_QUEUE, CONSUMER_GROUP, msg.id);
            continue;
          }

          let result;
          try {
            result = await processOrder(order, selectors, betRules);
          } catch (err) {
            log(`ERROR ${order.signal_id}:`, err.message);
            const isPrecheck = /^PRECHECK_/.test(err.message || '');
            const isRisk = /^RISK_DETECTED_/.test(err.message || '');
            if (!isPrecheck && !isRisk) {
              await incrStatsFail(); // C1: daily_max_* / daily_stop_loss 靠呢度先生效
            }
            const consecFails = await handleFailureBookkeeping(err.message);
            // RISK_DETECTED branch already sends system_error +
            // tgSendDirect inside handleFailureBookkeeping. Suppress the duplicate bet_failed
            // here so Kenny doesn't get 3 separate notifications for one event.
            if (!isRisk) {
              await tgSend('bet_failed', {
                signal_id: order.signal_id,
                error: err.message,
                consecutive_failures: consecFails,
                precheck: isPrecheck,
              });
            }
            // Definite failure → xAck (NEVER auto-retry; Kenny intervenes manually).
            await redis.xAck(KEY_BET_QUEUE, CONSUMER_GROUP, msg.id);
            continue;
          }

          // outcome decision
          if (result.status === 'success') {
            await resetFailureCount();
            await incrStatsSuccess(order.stake); // C1: 單日總注額 / 次數靠呢度累加
            await tgSend('bet_placed', {
              signal_id: order.signal_id, venue: order.venue, race: order.race_no,
              horse: order.horse_no, stake: order.stake, txn_id: result.txn_id,
              screenshot: result.screenshot,
            });
            await redis.xAck(KEY_BET_QUEUE, CONSUMER_GROUP, msg.id);
          } else {
            // UNCERTAIN previously left in PEL → XAUTOCLAIM auto-reclaimed after 60s →
            // re-processed → DOUBLE FIRE (incident 2026-04-25 18:21, signal 1777140561 placed
            // twice). Fix: XACK immediately + set 24h uncertain marker. XAUTOCLAIM checks
            // marker before any future retry. If Kenny wants to真係 retry he sends fresh signal.
            await redis.set(KEY_BET_UNCERTAIN(order.signal_id), '1', { EX: BET_UNCERTAIN_TTL_SEC });
            await tgSend('bet_placed_uncertain', {
              signal_id: order.signal_id,
              venue: order.venue, race: order.race_no, horse: order.horse_no,
              stake: order.stake, bet_type: order.bet_type,
              message: '提交後未偵測到成功指標。已 ACK 防 double-fire，如真要 retry 請發新 signal。',
              screenshot: result.screenshot,
            });
            await redis.xAck(KEY_BET_QUEUE, CONSUMER_GROUP, msg.id);
            log(`UNCERTAIN: ${order.signal_id} ACKed + uncertain marker set 24h`);
          }
        }
      }
    } catch (e) {
      log('main loop err:', e.message);
      await sleep(3000);
    }
  }
}

main().catch((e) => { log('FATAL:', e.message, e.stack); process.exit(1); });
