"""
tg_otp_bot.py — Telegram OTP relay + outbox dispatcher + reply keyboard

1. Long-poll Telegram bot getUpdates
2. OTP 6-digit → hkjc:otp:pending
3. /status /pause /resume /halt commands
4. Reply keyboard persistent at bottom
5. Outbox stream → TG DM Kenny
"""
import os, re, sys, json, time, logging, threading
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from common import get_redis, get_logger, now_hk, rk

import requests

log = get_logger('tg_otp_bot', 'tg_otp_bot.log')

# === Hei BETA group bridge integration (merged from tg_signal_bridge.py) ===
import re as _bridge_re
import uuid as _bridge_uuid
from datetime import datetime as _bridge_datetime, timezone as _bridge_timezone, timedelta as _bridge_timedelta

BETA_GROUP_ID = int(os.environ.get('BETA_GROUP_ID', '-1003663985731'))
BETA_BOT_USERNAME = os.environ.get('BETA_BOT_USERNAME', '').lstrip('@').lower()
SIGNAL_RECEIVER_URL = os.environ.get(
    'SIGNAL_RECEIVER_URL',
    f"http://{os.environ.get('SIGNAL_RECEIVER_HOST', '127.0.0.1')}:{os.environ.get('SIGNAL_RECEIVER_PORT', '7801')}/bet"
)
_HKT = _bridge_timezone(_bridge_timedelta(hours=8))


def _parse_beta_msg(text: str):
    m_code = _bridge_re.search(r'📋\s*(?:<code>)?\s*R(\d+)\s+(\d+)', text)
    if not m_code:
        return None
    race_no = int(m_code.group(1))
    horse_no = int(m_code.group(2))
    m_score = _bridge_re.search(r'分數\s*(\d+)', text)
    score = float(m_score.group(1)) if m_score else 0.0
    if 'Tier A' in text:
        tier = 'A'
    elif 'Tier B' in text:
        tier = 'B'
    else:
        return None
    m_odds = _bridge_re.search(r'收盤\s*(\d+\.?\d*)', text)
    odds = float(m_odds.group(1)) if m_odds else None
    return {'race_no': race_no, 'horse_no': horse_no, 'score': score, 'tier': tier, 'odds_at_signal': odds}


def _to_signal_payload(parsed: dict):
    today_hk = _bridge_datetime.now(_HKT).strftime('%Y-%m-%d')
    sig_id = f"beta_{today_hk.replace('-', '')}_R{parsed['race_no']}_H{parsed['horse_no']}_{_bridge_uuid.uuid4().hex[:6]}"
    return {
        'signal_source': 'beta',
        'signal_id': sig_id,
        'race': {'race_date': today_hk, 'venue': None, 'race_no': parsed['race_no']},
        'bet': {'type': 'WIN', 'horse_no': parsed['horse_no'], 'stake': None},
        'context': {'score': parsed['score'], 'tier': parsed['tier'], 'odds_at_signal': parsed.get('odds_at_signal'), 'consensus': False},
    }


def _handle_beta_group_msg(msg: dict) -> bool:
    """Process BETA group message. Return True if handled (regardless of forward outcome)."""
    sender = msg.get('from', {}) or {}
    sender_username = (sender.get('username') or '').lstrip('@').lower()
    if BETA_BOT_USERNAME and sender_username != BETA_BOT_USERNAME:
        return False
    text = msg.get('text') or msg.get('caption') or ''
    if '聰明錢' not in text or '📋' not in text:
        return False
    parsed = _parse_beta_msg(text)
    if not parsed:
        log.warning(f'BETA parse failed: {text[:80]!r}')
        return True
    payload = _to_signal_payload(parsed)
    try:
        r = requests.post(SIGNAL_RECEIVER_URL, json=payload, timeout=2)
        log.info(f'BETA forwarded {payload["signal_id"]} -> {r.status_code} {r.text[:120]}')
    except Exception as e:
        log.error(f'BETA forward err: {e}')
    return True
# === end BETA bridge integration ===


TG_BOT_TOKEN = os.environ.get('TG_BOT_TOKEN')
if not TG_BOT_TOKEN:
    raise RuntimeError('TG_BOT_TOKEN env var required')
TG_USER_CHAT = os.environ.get('TG_USER_CHAT') or os.environ.get('TG_KENNY_CHAT')
if not TG_USER_CHAT:
    raise RuntimeError('TG_USER_CHAT (or legacy TG_KENNY_CHAT) env var required')
REDIS_KEY_PREFIX = os.environ.get('REDIS_KEY_PREFIX', 'hkjc')
TG_OUTBOX_KEY = f'{REDIS_KEY_PREFIX}:tg:outbox'
CONSUMER_GROUP = 'tg_bot_workers'
CONSUMER_NAME = 'tg_bot_1'

OTP_PATTERN = re.compile(r'^\d{6}$')

# Persistent reply keyboard (always visible at bottom)
USER_KEYBOARD = {
    'keyboard': [
        [{'text': '📊 狀態'}, {'text': '💰 餘額'}],
        [{'text': '⏸ 暫停'}, {'text': '▶ 恢復'}, {'text': '🛑 停機'}],
        [{'text': '📜 今日注項'}, {'text': '❓ 說明'}],
    ],
    'resize_keyboard': True,
    'is_persistent': False,
    'one_time_keyboard': False,
}

# Inline confirm keyboard for destructive actions (Halt)
HALT_CONFIRM_INLINE = {
    'inline_keyboard': [[
        {'text': '✅ 確認停機', 'callback_data': 'halt_confirm'},
        {'text': '❌ 取消', 'callback_data': 'halt_cancel'},
    ]]
}

def outbox_dispatcher():
    r = get_redis()
    try:
        r.xgroup_create(TG_OUTBOX_KEY, CONSUMER_GROUP, id='$', mkstream=True)
        log.info(f'Outbox consumer group created: {CONSUMER_GROUP}')
    except Exception as e:
        if 'BUSYGROUP' not in str(e): raise
        log.info('Outbox consumer group exists')

    while True:
        try:
            msgs = r.xreadgroup(CONSUMER_GROUP, CONSUMER_NAME, {TG_OUTBOX_KEY: '>'}, count=5, block=5000)
            if not msgs: continue
            for _s, entries in msgs:
                for msg_id, fields in entries:
                    handle_outbox(fields)
                    r.xack(TG_OUTBOX_KEY, CONSUMER_GROUP, msg_id)
        except Exception as e:
            log.exception(f'outbox loop err: {e}')
            time.sleep(3)

def handle_outbox(fields):
    msg_type = fields.get('type')
    try: data = json.loads(fields.get('data', '{}'))
    except: data = {}
    text = format_message(msg_type, data)
    if text: send_tg(TG_USER_CHAT, text)

def format_message(mtype, data):
    if mtype == 'otp_request':
        return '🔐 HKJC 登入需要 OTP\n\n請直接 reply 6 位 SMS 驗證碼入呢個 chat'
    if mtype == 'bet_placed':
        # v9.35-pt2: include txn_id (HKJC '注項已被接納 (NNNN)' reference)
        txn = data.get("txn_id") or ""
        txn_line = f'交易編號: {txn}\n' if txn else ''
        return (f'✅ 落單成功\n'
                f'{data.get("venue","")} R{data.get("race","")} '
                f'#{data.get("horse","")} WIN ${data.get("stake","")}\n'
                f'{txn_line}'
                f'Signal: {data.get("signal_id","")}')
    if mtype == 'bet_failed':
        return (f'❌ 落單失敗\n'
                f'Signal: {data.get("signal_id","")}\n'
                f'Error: {str(data.get("error",""))[:200]}')
    if mtype == 'signal_rejected':
        return (f'⚠️ 信號被風控 reject\n'
                f'Signal: {data.get("signal_id","")}\n'
                f'Reason: {data.get("reason","")} — {data.get("detail","")}')
    if mtype == 'bet_placed_uncertain':
        # v6-R1: executor 提交後未偵測到成功指標（未 xAck，待 Kenny 介入）
        # v9.34-pt4: 加 venue/race/horse/stake/bet_type 俾 Kenny 一眼睇晒落咩單
        sig = data.get("signal_id", "")
        shot = data.get("screenshot", "")
        venue = data.get("venue", "?")
        race = data.get("race", "?")
        horse = data.get("horse", "?")
        stake = data.get("stake", "?")
        bet_type = data.get("bet_type", "WIN")
        bet_summary = f'{venue} R{race} #{horse} {bet_type} ${stake}'
        return ('⚠️🟠 落單狀態不確定 — 需要人手檢查\n\n'
                f'落單: {bet_summary}\n'
                f'Signal: {sig}\n'
                f'情況: 已按發送/確認按鈕但偵測唔到成功編號\n\n'
                '可能一：HKJC 已收單但個成功頁 selector 唔準\n'
                '可能二：確認 dialog 未 render 好就跳過咗\n'
                '可能三：真係落單失敗\n\n'
                '即做：\n'
                '1. 開 HKJC app 睇「注項紀錄」有冇呢場\n'
                '2. 冇 → 手動補單 / 唔補皆可\n'
                '3. 有 → TG reply 任意內容俾我 (ack 咗就當處理完)\n'
                f'Screenshot: {shot if shot else "(冇)"}')
    if mtype == "login_success":
        ts_raw = data.get('ts', '')
        ts_hkt = ts_raw
        if ts_raw:
            try:
                dt = _bridge_datetime.fromisoformat(ts_raw.replace('Z', '+00:00'))
                ts_hkt = dt.astimezone(_HKT).strftime('%Y-%m-%d %H:%M:%S HKT')
            except Exception:
                pass
        return ("✅ HKJC 登入成功\n"
                f"Session: {data.get('session_id', '')[:30]}\n"
                f"Time: {ts_hkt}\n"
                "系統可以開始接受信號。")
    if mtype == "system_error":
        return f'🚨 系統錯誤\n{data.get("message","")}'
    return None

def send_tg(chat_id, text, reply_markup=None):
    url = f'https://api.telegram.org/bot{TG_BOT_TOKEN}/sendMessage'
    payload = {'chat_id': chat_id, 'text': text}
    if reply_markup: payload['reply_markup'] = json.dumps(reply_markup, ensure_ascii=False)
    try:
        r = requests.post(url, data=payload, timeout=10)
        if r.status_code != 200:
            log.error(f'TG send fail {r.status_code}: {r.text[:200]}')
    except Exception as e:
        log.exception(f'TG send exception: {e}')

def make_status_reply(r):
    today = now_hk().strftime('%Y-%m-%d')
    paused = r.get(rk.SYS_PAUSED) == '1'
    halted = r.get(rk.SYS_HALTED) == '1'
    return (f'📊 系統狀態\n'
            f'日期： {today}\n'
            f'暫停中： {paused}\n'
            f'停機中： {halted}\n'
            f'今日注碼： {r.get(rk.STATS_DAILY_STAKE(today)) or 0}\n'
            f'今日注項數： {r.get(rk.STATS_DAILY_COUNT(today)) or 0}\n'
            f'今日失敗數： {r.get(rk.STATS_DAILY_FAIL(today)) or 0}\n'
            f'今日盈虧： {r.get(rk.STATS_DAILY_PNL(today)) or 0}')

def make_balance_reply(r):
    bal = r.get(rk.HKJC_BALANCE)
    if bal is None: return '💰 HKJC 餘額：未取得（未登入）'
    return f'💰 HKJC 帳戶餘額: ${bal}'

def make_help_reply():
    return ('❓ 指令列表：\n'
            '📊 狀態 — 今日統計\n'
            '💰 餘額 — HKJC 帳戶結餘\n'
            '⏸ 暫停 — 暫停落單\n'
            '▶ 恢復 — 恢復落單\n'
            '🛑 停機 — 完全停機\n'
            '📜 今日注項 — 今日已落注清單\n'
            '❓ 說明 — 顯示呢張清單\n\n'
            'OTP 自動相關:\n'
            '系統需要 OTP 時會 DM 你，reply 6 位數字即自動轉發')

def make_today_bets_reply(r):
    today = now_hk().strftime('%Y-%m-%d')
    # 目前 bet log 未 implement，showplaceholder
    count = r.get(rk.STATS_DAILY_COUNT(today)) or 0
    return f'📜 今日已落注：{count} 筆（詳細清單下版支援）'

def incoming_poll():
    offset = 0
    r = get_redis()
    url = f'https://api.telegram.org/bot{TG_BOT_TOKEN}/getUpdates'
    log.info('🔁 Incoming poll started')
    while True:
        try:
            params = {'offset': offset, 'timeout': 25}
            resp = requests.get(url, params=params, timeout=35)
            if resp.status_code != 200:
                log.error(f'getUpdates {resp.status_code}: {resp.text[:200]}')
                time.sleep(5)
                continue
            for update in resp.json().get('result', []):
                offset = update['update_id'] + 1
                # Fix 11: callback_query handler (inline button press)
                cb = update.get('callback_query')
                if cb:
                    cb_data = cb.get('data', '')
                    cb_chat = str((cb.get('message') or {}).get('chat', {}).get('id', ''))
                    cb_id = cb.get('id')
                    if cb_chat == TG_USER_CHAT:
                        if cb_data == 'halt_confirm':
                            r.set(rk.SYS_HALTED, '1')
                            send_tg(TG_USER_CHAT, '🛑 系統已停機')
                        elif cb_data == 'halt_cancel':
                            send_tg(TG_USER_CHAT, '❌ 停機已取消')
                        # answer callback to remove loading
                        try:
                            requests.post(f'https://api.telegram.org/bot{TG_BOT_TOKEN}/answerCallbackQuery',
                                          data={'callback_query_id': cb_id}, timeout=5)
                        except Exception:
                            pass
                    continue
                msg = update.get('message') or {}
                chat_id = str((msg.get('chat') or {}).get('id',''))
                text = (msg.get('text') or '').strip()
                if not text: continue
                log.info(f'incoming chat={chat_id} text={text[:30]}')
                # Bridge: BETA group message? Handle and skip OTP/command path
                if chat_id == str(BETA_GROUP_ID):
                    _handle_beta_group_msg(msg)
                    continue
                if chat_id != TG_USER_CHAT:
                    continue
                cmd = text.lower()
                # Recognize button text or slash command
                if OTP_PATTERN.match(text):
                    # Fix D: only per-signal key accepted; legacy global '1' path removed.
                    otp_req = r.get(f'{REDIS_KEY_PREFIX}:otp:request')
                    if otp_req and otp_req != '1':
                        r.set(f'{REDIS_KEY_PREFIX}:otp:pending:{otp_req}', text, ex=180)
                        sig_short = otp_req[:20] + ('...' if len(otp_req) > 20 else '')
                        send_tg(TG_USER_CHAT, f'✓ OTP 已收到，轉發緊 (signal {sig_short})', USER_KEYBOARD)
                    else:
                        send_tg(TG_USER_CHAT, '⚠️ 收到 6 位數字，但系統而家冇要求 OTP', USER_KEYBOARD)
                elif cmd in ('/status', '📊 狀態'):
                    send_tg(TG_USER_CHAT, make_status_reply(r), USER_KEYBOARD)
                elif cmd in ('/balance', '💰 餘額'):
                    send_tg(TG_USER_CHAT, make_balance_reply(r), USER_KEYBOARD)
                elif cmd in ('/pause', '⏸ 暫停'):
                    r.set(rk.SYS_PAUSED, '1')
                    send_tg(TG_USER_CHAT, '⏸ 系統已暫停 — 新信號唔會落單', USER_KEYBOARD)
                elif cmd in ('/resume', '▶ 恢復'):
                    r.delete(rk.SYS_PAUSED)
                    send_tg(TG_USER_CHAT, '▶ 系統已恢復', USER_KEYBOARD)
                elif cmd in ('/halt', '🛑 停機'):
                    # Two-step confirmation (Fix 11)
                    send_tg(TG_USER_CHAT, '⚠️ 確認停機？需手動按恢復先再落注。\n此操作會停止所有新落單。',
                            HALT_CONFIRM_INLINE)
                elif cmd in ('/today', '📜 今日注項'):
                    send_tg(TG_USER_CHAT, make_today_bets_reply(r), USER_KEYBOARD)
                elif cmd in ('/help', '/start', '❓ 說明'):
                    send_tg(TG_USER_CHAT, make_help_reply(), USER_KEYBOARD)
                else:
                    pass
        except Exception as e:
            log.exception(f'poll err: {e}')
            time.sleep(5)

def main():
    log.info(f'🤖 TG OTP bot starting, token ...{TG_BOT_TOKEN[-8:]}, user {TG_USER_CHAT}')
    # Send welcome with keyboard on boot
    send_tg(TG_USER_CHAT, '🤖 落單機器人已上線\n\n用底部按鈕或打 /說明 睇可用指令', USER_KEYBOARD)
    t = threading.Thread(target=outbox_dispatcher, daemon=True)
    t.start()
    log.info('outbox dispatcher started')
    incoming_poll()

if __name__ == '__main__':
    main()
