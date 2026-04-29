#!/usr/bin/env python3
"""race_scheduler.py — HKJC Beta auto-arm scheduler (v2).

Fetches active meeting (today's racecard), schedules per-race re-arm 8 min
before each race by SET-ing hkjc:sys:rearm_request=1. bet_executor's existing
rearm flow picks up the flag and re-runs login + page reset (using trust cookie
to skip OTP).

After last race + 30 min buffer, SETs hkjc:sys:shutdown_request=1 (bet_executor
handler closes chrome + idles).

Why flag-based not stream:
  bet_executor.js already has working rearm flow at KEY_SYS_REARM
  (line 2046, hkjc:sys:rearm_request). Reusing it means zero changes to the
  bet handling main loop — only this scheduler is new code.

Audit + heartbeat go to streams:
  - hkjc:scheduler:status — every-tick heartbeat
  - hkjc:scheduler:audit  — when a rearm/shutdown was triggered (for retro)

Manual morning bootstrap:
  - Kenny: pm2 restart hkjc-bet-executor → preArm + OTP once
  - Trust cookie (custProIn) persists 1 week in chrome-profile
  - This scheduler then SET rearm 8 min before each race for fresh session
"""
import os
import sys
import json
import time
import signal
import redis
import logging
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path

HKT = timezone(timedelta(hours=8))

REDIS_URL = os.environ.get('REDIS_URL', 'redis://127.0.0.1:6379')
REDIS_PREFIX = os.environ.get('REDIS_PREFIX', 'hkjc')

KEY_SYS_REARM = f'{REDIS_PREFIX}:sys:rearm_request'
KEY_SYS_SHUTDOWN = f'{REDIS_PREFIX}:sys:shutdown_request'
STATUS_STREAM = f'{REDIS_PREFIX}:scheduler:status'
AUDIT_STREAM = f'{REDIS_PREFIX}:scheduler:audit'

PREARM_LEAD_SEC = int(os.environ.get('PREARM_LEAD_SEC', '480'))
RACECARD_POLL_INTERVAL_SEC = int(os.environ.get('RACECARD_POLL_INTERVAL_SEC', '1800'))
END_OF_DAY_BUFFER_SEC = int(os.environ.get('END_OF_DAY_BUFFER_SEC', '1800'))
HKJC_API_CWD = os.environ.get('HKJC_API_CWD', '/root/clawd/scripts')
DRY_RUN = os.environ.get('SCHEDULER_DRY_RUN', '0') == '1'

logging.basicConfig(
    format='[%(asctime)s] %(message)s',
    datefmt='%Y-%m-%dT%H:%M:%S%z',
    level=logging.INFO,
)
log = logging.getLogger('race_scheduler')


def now_hkt():
    return datetime.now(HKT)


def fetch_active_meeting():
    """Fetch via hkjc-api Node fallback (matches ninja_v3 path)."""
    node_script = (
        'const{HorseRacingAPI}=require("hkjc-api");'
        'const api=new HorseRacingAPI();'
        'api.getActiveMeetings().then(m=>{'
        '  const active=m.find(x=>x.status!=="CLOSED")||m[m.length-1];'
        '  console.log(JSON.stringify(active));'
        '}).catch(e=>{console.error(e);process.exit(1);});'
    )
    try:
        # Strip pm2's NODE_CHANNEL_FD/SERIALIZATION_MODE — child node would
        # otherwise try to attach to pm2's IPC fd and SIGABRT.
        clean_env = {k: v for k, v in os.environ.items()
                     if not k.startswith('NODE_CHANNEL') and not k.startswith('PM2_')}
        result = subprocess.run(
            ['node', '-e', node_script],
            capture_output=True, text=True, timeout=15, cwd=HKJC_API_CWD,
            env=clean_env,
        )
        if result.returncode != 0:
            log.error(f'hkjc-api fail rc={result.returncode} stderr={result.stderr[:200]}')
            return None
        data = json.loads(result.stdout.strip())
    except Exception as e:
        log.error(f'fetch_active_meeting error: {e}')
        return None

    if not data:
        return None

    races = []
    for r in data.get('races', []):
        try:
            pt = datetime.fromisoformat(r['postTime'].replace('Z', '+00:00')).astimezone(HKT)
        except Exception:
            continue
        if r.get('status', '').upper() == 'CANCELLED':
            continue
        races.append({'no': r['no'], 'post_time': pt, 'status': r.get('status', '')})

    return {
        'date': data['date'].replace('-', ''),
        'venue': data.get('venueCode', '').lower(),
        'races': sorted(races, key=lambda x: x['no']),
    }


def trigger_rearm(r, race_no, race_post_time, reason='scheduled'):
    if DRY_RUN:
        log.info(f'[DRY] would SET {KEY_SYS_REARM}=1 for R{race_no} post={race_post_time.strftime("%H:%M")} reason={reason}')
        emit_audit(r, 'rearm_dry', {'race_no': race_no, 'reason': reason})
        return
    r.set(KEY_SYS_REARM, '1')
    log.info(f'✅ SET {KEY_SYS_REARM}=1 for R{race_no} post={race_post_time.strftime("%H:%M")} reason={reason}')
    emit_audit(r, 'rearm_set', {'race_no': race_no, 'reason': reason, 'post_time': race_post_time.isoformat()})


def trigger_shutdown(r, reason='end_of_day'):
    if DRY_RUN:
        log.info(f'[DRY] would SET {KEY_SYS_SHUTDOWN}=1 reason={reason}')
        emit_audit(r, 'shutdown_dry', {'reason': reason})
        return
    r.set(KEY_SYS_SHUTDOWN, '1')
    log.info(f'✅ SET {KEY_SYS_SHUTDOWN}=1 reason={reason}')
    emit_audit(r, 'shutdown_set', {'reason': reason})


def emit_audit(r, action, extra):
    payload = {'action': action, 'ts': now_hkt().isoformat()}
    for k, v in extra.items():
        payload[k] = str(v)
    try:
        r.xadd(AUDIT_STREAM, payload, maxlen=1000)
    except Exception as e:
        log.warning(f'audit xadd err: {e}')


def emit_heartbeat(r, status, extra=None):
    payload = {'status': status, 'ts': now_hkt().isoformat()}
    if extra:
        for k, v in extra.items():
            payload[k] = str(v)
    try:
        r.xadd(STATUS_STREAM, payload, maxlen=200)
    except Exception as e:
        log.warning(f'status xadd err: {e}')


STATE_PATH = Path(os.environ.get(
    'SCHEDULER_STATE_PATH',
    '/root/clawd/hkjc-bet-executor/data/scheduler_state.json'
))


class Scheduler:
    def __init__(self, redis_client):
        self.r = redis_client
        self.meeting = None
        self.last_poll = None
        self.fired_prearm = set()
        self.shutdown_fired = False
        # BUG #3 fix 2026-04-28: load fired_prearm + shutdown_fired from disk
        # so a scheduler crash mid-day doesn't re-fire rearm for already-armed
        # races. Reviewer flagged this as "any race-day scheduler crash will
        # double-fire rearm in the 30-min poll window before the post time".
        self._load_state()

    def _load_state(self):
        if not STATE_PATH.exists():
            return
        try:
            data = json.loads(STATE_PATH.read_text())
            today = now_hkt().strftime('%Y%m%d')
            # Only restore if state is from today's meeting (avoid stale)
            if data.get('meeting_date') != today:
                log.info(f'state file stale (date={data.get("meeting_date")} vs today={today}), ignoring')
                return
            self.fired_prearm = set(tuple(x) for x in data.get('fired_prearm', []))
            self.shutdown_fired = data.get('shutdown_fired', False)
            log.info(f'state restored: fired_prearm={len(self.fired_prearm)} shutdown_fired={self.shutdown_fired}')
        except Exception as e:
            log.warning(f'state load err (continuing fresh): {e}')

    def _save_state(self):
        try:
            data = {
                'meeting_date': self.meeting['date'] if self.meeting else None,
                'fired_prearm': [list(x) for x in self.fired_prearm],
                'shutdown_fired': self.shutdown_fired,
                'saved_at': now_hkt().isoformat(),
            }
            STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
            tmp_path = STATE_PATH.with_suffix('.tmp')
            tmp_path.write_text(json.dumps(data, indent=2))
            tmp_path.replace(STATE_PATH)  # atomic on POSIX
        except Exception as e:
            log.warning(f'state save err: {e}')

    def reload_meeting(self):
        m = fetch_active_meeting()
        if not m:
            log.warning('no active meeting found')
            return False
        if self.meeting:
            old_times = {r['no']: r['post_time'] for r in self.meeting['races']}
            for r in m['races']:
                old_pt = old_times.get(r['no'])
                if old_pt and old_pt != r['post_time']:
                    delta = (r['post_time'] - old_pt).total_seconds()
                    log.info(f'⏰ R{r["no"]} post_time SHIFTED {old_pt.strftime("%H:%M")} → {r["post_time"].strftime("%H:%M")} ({delta:+.0f}s)')
        self.meeting = m
        self.last_poll = now_hkt()
        log.info(f'📅 racecard loaded: {m["date"]} @ {m["venue"]} — {len(m["races"])} races')
        for r in m['races']:
            log.info(f'  R{r["no"]}: post_time={r["post_time"].strftime("%H:%M")} status={r["status"]}')
        return True

    def tick(self):
        if not self.meeting:
            self.reload_meeting()
            return

        now = now_hkt()

        if self.last_poll and (now - self.last_poll).total_seconds() >= RACECARD_POLL_INTERVAL_SEC:
            self.reload_meeting()

        date = self.meeting['date']
        state_dirty = False
        for r in self.meeting['races']:
            key = (date, r['no'])
            if key in self.fired_prearm:
                continue
            seconds_to_post = (r['post_time'] - now).total_seconds()
            if seconds_to_post <= PREARM_LEAD_SEC and seconds_to_post > -60:
                trigger_rearm(self.r, r['no'], r['post_time'])
                self.fired_prearm.add(key)
                state_dirty = True

        if not self.shutdown_fired and self.meeting['races']:
            last_race = self.meeting['races'][-1]
            shutdown_at = last_race['post_time'] + timedelta(seconds=END_OF_DAY_BUFFER_SEC)
            if now >= shutdown_at:
                trigger_shutdown(self.r, reason=f'last_race_R{last_race["no"]}_post_plus_{END_OF_DAY_BUFFER_SEC}s')
                self.shutdown_fired = True
                state_dirty = True

        if state_dirty:
            self._save_state()

        emit_heartbeat(self.r, 'running', extra={
            'fired_count': len(self.fired_prearm),
            'shutdown_fired': self.shutdown_fired,
            'meeting_date': date,
            'dry_run': DRY_RUN,
        })


def main():
    log.info('🎯 race_scheduler v2 starting')
    log.info(f'PREARM_LEAD={PREARM_LEAD_SEC}s POLL={RACECARD_POLL_INTERVAL_SEC}s EOD_BUFFER={END_OF_DAY_BUFFER_SEC}s DRY_RUN={DRY_RUN}')
    log.info(f'rearm key: {KEY_SYS_REARM} | shutdown key: {KEY_SYS_SHUTDOWN}')

    r = redis.from_url(REDIS_URL, decode_responses=True)
    r.ping()
    log.info('Redis connected')

    sched = Scheduler(r)

    def shutdown_handler(sig, frame):
        log.info('signal received, exiting')
        emit_heartbeat(r, 'stopped')
        sys.exit(0)

    signal.signal(signal.SIGINT, shutdown_handler)
    signal.signal(signal.SIGTERM, shutdown_handler)

    while True:
        try:
            sched.tick()
        except Exception as e:
            log.error(f'tick error: {e}')
        time.sleep(10)


if __name__ == '__main__':
    main()
