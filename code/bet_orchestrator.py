"""
bet_orchestrator.py - 下注風控路由器

職責：
  - 訂閱 signal_queue (Redis Stream)
  - 對每個信號跑風控規則
  - 通過 → 轉成 BetOrder → 寫入 bet_queue 給 executor
  - 拒絕 → 寫入 rejected log + TG 通知（可選）

這個檔案是「大腦」：所有安全規則、注額決策、Mode A/B 路由都在這。
改配置 config/bet_rules.yaml 會熱重載，不用重啟。
"""

import sys
import json
import time
import signal as _sys_signal
from datetime import datetime, timezone, timedelta

from common import (
    get_redis, get_logger, load_config, now_hk, today_hk, parse_iso, rk,
)
from schemas import (
    IncomingSignal, BetOrder, Rejection, RejectReason,
    BetType, SignalSource,
)

log = get_logger('orchestrator', 'orchestrator.log')

CONSUMER_GROUP = 'orchestrator_workers'
CONSUMER_NAME = 'orch_1'


# ============================================================
# 風控引擎
# ============================================================

class RiskEngine:
    """
    風控規則引擎。每個信號進來跑一輪。

    回傳：
      (accept, reason, detail, final_stake)
      - accept: True/False
      - reason: RejectReason（若拒絕）
      - detail: 人類可讀說明
      - final_stake: 若 accept，最終注額
    """

    def __init__(self):
        self.r = get_redis()

    def evaluate(self, sig: IncomingSignal) -> tuple:
        """跑所有規則，第一個失敗就拒絕"""
        cfg = load_config('bet_rules')

        # ─── 系統層 ───
        result = self._check_system(cfg)
        if not result[0]: return result + (None,)

        # ─── 信號源層 ───
        # v9.47 fix #5: dedup moved AFTER source/timing so a wrong-source signal
        # can no longer poison the dedup key for 120s and block the valid one.
        result = self._check_source(sig, cfg)
        if not result[0]: return result + (None,)

        # ─── 時序層 ───
        result = self._check_timing(sig, cfg)
        if not result[0]: return result + (None,)

        # ─── 連續失敗層（cheap check, 早 reject）───
        result = self._check_consecutive_fails(cfg)
        if not result[0]: return result + (None,)

        # ─── 決定最終注額（用真實 final_stake 跑後續 limits）───
        final_stake = self._decide_stake(sig, cfg)

        # ─── 注額上限保險 ───
        # v9.47 fix #6: rename reason to STAKE_LIMIT_PER_BET (kept under
        # DAILY_STAKE_LIMIT for back-compat with existing rejected log readers
        # but detail string makes the per-bet vs daily distinction clear).
        max_stake = cfg['safety']['max_stake_per_bet']
        if final_stake > max_stake:
            return (False, RejectReason.DAILY_STAKE_LIMIT,
                    f'per-bet stake {final_stake} > max_stake_per_bet {max_stake}', None)

        # ─── 當日限額層（用 final_stake 而非 default）───
        # v9.47 fix #4: was using stake_default — under tier/consensus/specified
        # stake, final could exceed daily_max but check passed using lower estimate.
        result = self._check_daily_limits_with_stake(sig, cfg, final_stake)
        if not result[0]: return result + (None,)

        # ─── 帳戶餘額 ───
        result = self._check_balance(final_stake, cfg)
        if not result[0]: return result + (None,)

        # ─── 同場同馬去重（C2：防 ninja_v3 重連/race condition 重發）───
        # v9.47 fix #5: dedup runs LAST so it only locks for accepted signals.
        # Old position (early) caused valid signals to be blocked when an
        # earlier wrong-source signal had already grabbed the key.
        result = self._check_race_horse_dedup(sig, cfg)
        if not result[0]: return result + (None,)

        # 全部通過
        return (True, None, '', final_stake)

    # ========== 個別規則 ==========

    def _check_system(self, cfg):
        if not cfg['global']['enabled']:
            return (False, RejectReason.SYSTEM_HALTED, 'global.enabled=false')

        if self.r.get(rk.SYS_HALTED) == '1':
            return (False, RejectReason.SYSTEM_HALTED, 'user issued /stop')

        if self.r.get(rk.SYS_PAUSED) == '1':
            return (False, RejectReason.SYSTEM_PAUSED, 'user issued /pause')

        return (True, None, '')

    def _check_race_horse_dedup(self, sig: IncomingSignal, cfg):
        """
        C2: 同場同馬 N 秒內只落單一次，無論 signal_id 幾多個 uuid。

        場景: ninja_v3 MQTT 重連導致 check_and_fire_beta() 重複觸發，
        send_bet_order() 俾唔同 uuid 嘅 signal_id → signal_receiver
        嘅 signal_id dedup 唔會攔截 → orchestrator 呢度做第二層攔截。

        TTL 讀 bet_rules.safety.dedup_window_seconds (default 120)，
        key 用 (race_date, venue_hint, race_no, horse_no) 組合。
        若信號未帶 venue，用 _dash_ 佔位（resolve_venue 後仍屬同一 race/horse）。
        """
        window = int(cfg.get('safety', {}).get('dedup_window_seconds', 120))
        venue = sig.race.venue or '_'
        key = (
            f'hkjc:signal:race_dedup:'
            f'{sig.race.race_date}_{venue}_R{sig.race.race_no}_H{sig.bet.horse_no}'
        )
        # SET NX EX — 只有第一個搶到先 accept
        first_time = self.r.set(key, sig.signal_id, nx=True, ex=window)
        if not first_time:
            prev = self.r.get(key)
            return (False, RejectReason.DUPLICATE,
                    f'same race/horse already handled in last {window}s '
                    f'(prev signal_id={prev})')
        return (True, None, '')

    def _check_source(self, sig: IncomingSignal, cfg):
        src = sig.signal_source.value
        enabled = cfg['triggers']['enabled_sources']
        if src not in enabled:
            return (False, RejectReason.SOURCE_DISABLED,
                    f'{src} not in enabled_sources {enabled}')

        src_cfg = cfg['triggers']['sources'].get(src, {})
        if not src_cfg.get('enabled', False):
            return (False, RejectReason.SOURCE_DISABLED,
                    f'{src} individually disabled')

        return (True, None, '')

    def _check_timing(self, sig: IncomingSignal, cfg):
        """檢查信號是否太晚（開跑前太近）"""
        min_sec = cfg['safety']['min_sec_to_post']

        # 優先用 sec_to_post_at_signal
        sts = sig.context.sec_to_post
        if sts is not None:
            if sts < min_sec:
                return (False, RejectReason.EXPIRED,
                        f'sec_to_post={sts} < {min_sec}s')
            return (True, None, '')

        # 備援：從 post_time 算
        pt = parse_iso(sig.race.post_time) if sig.race.post_time else None
        if pt:
            now = datetime.now(pt.tzinfo or timezone(timedelta(hours=8)))
            sec = (pt - now).total_seconds()
            if sec < min_sec:
                return (False, RejectReason.EXPIRED,
                        f'post_time - now = {sec:.0f}s < {min_sec}s')

        # 都沒有就信任它，pass
        return (True, None, '')

    def _check_daily_limits(self, sig: IncomingSignal, cfg):
        """單日總注額、次數、停損 (legacy — 用 stake_default 估算)."""
        return self._check_daily_limits_with_stake(sig, cfg, cfg['bet']['stake_default'])

    def _check_daily_limits_with_stake(self, sig: IncomingSignal, cfg, stake: int):
        """v9.47 fix #4: variant takes explicit stake so caller can pass final_stake
        instead of stake_default. Used after _decide_stake."""
        safety = cfg['safety']
        today = today_hk()

        # 總注額（用真實 stake 而非 default）
        daily_stake = int(self.r.get(rk.STATS_DAILY_STAKE(today)) or 0)
        if daily_stake + stake > safety['daily_max_stake']:
            return (False, RejectReason.DAILY_STAKE_LIMIT,
                    f'daily {daily_stake}+{stake} > {safety["daily_max_stake"]}')

        # 下注次數
        daily_count = int(self.r.get(rk.STATS_DAILY_COUNT(today)) or 0)
        if daily_count >= safety['daily_max_bets']:
            return (False, RejectReason.DAILY_COUNT_LIMIT,
                    f'daily count {daily_count} >= {safety["daily_max_bets"]}')

        # 停損
        daily_pnl = int(self.r.get(rk.STATS_DAILY_PNL(today)) or 0)
        if daily_pnl <= safety['daily_stop_loss']:
            return (False, RejectReason.DAILY_STOP_LOSS,
                    f'daily pnl {daily_pnl} <= {safety["daily_stop_loss"]}')

        return (True, None, '')

    def _check_consecutive_fails(self, cfg):
        """連續失敗次數"""
        max_fails = cfg['safety']['max_consecutive_failures']
        consec = int(self.r.get(rk.SYS_CONSECUTIVE_FAILS) or 0)
        if consec >= max_fails:
            # 注意：這裡不算真的「拒絕」，而是降級
            # Phase 2+ 再實作 Mode A 降級
            # 目前先記 warning 讓它通過
            log.warning(f'⚠️ consecutive_fails={consec}, 建議降級 Mode A')
        return (True, None, '')

    def _check_balance(self, stake: int, cfg):
        """帳戶餘額檢查"""
        min_reserve = cfg['safety']['min_balance_reserve']
        # Phase 1：executor 還沒上線，餘額未知，跳過
        balance = self.r.get(rk.HKJC_BALANCE)
        if balance is None:
            # 沒有餘額資料（首次運行），先放行
            return (True, None, '')

        balance = int(balance)
        if balance - stake < min_reserve:
            return (False, RejectReason.LOW_BALANCE,
                    f'balance {balance} - stake {stake} < reserve {min_reserve}')
        return (True, None, '')

    def _decide_stake(self, sig: IncomingSignal, cfg) -> int:
        """
        決定最終注額。

        優先序：
        1. 信號明確指定 stake → 直接用
        2. 依 tier 查表
        3. 使用 default
        4. 共識加注 multiplier
        """
        # 1. 信號指定
        if sig.bet.stake:
            stake = sig.bet.stake
        # 2. Tier 查表
        elif sig.context.tier:
            tier_map = cfg['bet'].get('stake_by_tier', {})
            stake = tier_map.get(sig.context.tier, cfg['bet']['stake_default'])
        # 3. default
        else:
            stake = cfg['bet']['stake_default']

        # 4. 共識加注
        if sig.context.consensus:
            multiplier = cfg['bet'].get('stake_consensus_multiplier', 1.0)
            stake = int(stake * multiplier)

        return stake


# ============================================================
# Venue 解析（若信號沒給 venue，從賽程查）
# ============================================================

def resolve_venue(race_date: str, race_no: int) -> str | None:
    """
    v8-P1-1: venue resolution priority：
      1. Redis cache 'hkjc:schedule:{date}:venue' (ninja_v3 / signal_receiver 寫入)
      2. Weekday heuristic（週三 HV / 週末 ST）— 警告：HKJC schedule 有 exception
         所以 executor 端仲有 venue fallback（若 odds div miss → try 另一 venue）
      3. None（最終 bridge 永遠 pass None，所以總係行 heuristic）

    兩層 fallback（orchestrator 猜 + executor 實測）係為咗 robust 應付 schedule exception。
    """
    r = get_redis()

    # Redis cache 優先 — signal_receiver / ninja_v3 meta 寫入
    key = f'hkjc:schedule:{race_date}:venue'
    cached = r.get(key)
    if cached:
        return cached

    # 備援：weekday heuristic（unreliable — 見 executor placeBet venue fallback）
    try:
        dt = datetime.strptime(race_date, '%Y-%m-%d')
        weekday = dt.weekday()  # Monday=0, Sunday=6
        if weekday == 2:  # 週三
            return 'HV'
        elif weekday in (5, 6):  # 週六日
            return 'ST'
    except Exception:
        pass

    return None  # 無法判斷


# ============================================================
# 主 loop：消費 signal_queue 產生 bet_queue
# ============================================================

class Orchestrator:
    def __init__(self):
        self.r = get_redis()
        self.engine = RiskEngine()
        self.running = True
        self._setup_consumer_group()

    def _setup_consumer_group(self):
        try:
            self.r.xgroup_create(
                rk.SIGNAL_QUEUE,
                CONSUMER_GROUP,
                id='$',      # 只處理新信號
                mkstream=True,
            )
            log.info(f'✅ Consumer group 建立: {CONSUMER_GROUP}')
        except Exception as e:
            if 'BUSYGROUP' in str(e):
                log.info(f'Consumer group 已存在: {CONSUMER_GROUP}')
            else:
                raise

    def _recover_pending(self):
        """v9.47 fix #3: claim PEL entries idle > 60s and re-process them.

        Without this, signals that crashed mid-process OR raised at xadd-bet_queue
        stay in pending forever and never retry. bet_executor.js has equivalent
        recovery; orchestrator was missing it.
        """
        try:
            cursor = '0-0'
            while True:
                cursor, claimed, _del = self.r.xautoclaim(
                    rk.SIGNAL_QUEUE, CONSUMER_GROUP, CONSUMER_NAME,
                    min_idle_time=60_000, start_id=cursor, count=20,
                )
                if not claimed:
                    break
                for msg_id, fields in claimed:
                    log.info(f'🔄 PEL recover {msg_id} idle>60s — re-process')
                    try:
                        ok = self.process_signal(fields)
                        if ok:
                            self.r.xack(rk.SIGNAL_QUEUE, CONSUMER_GROUP, msg_id)
                    except Exception as e:
                        log.exception(f'❌ PEL recover {msg_id} fail: {e}')
                if cursor == '0-0':
                    break
        except Exception as e:
            # XAUTOCLAIM may not exist on Redis < 6.2; don't crash the orchestrator
            log.warning(f'PEL recover skipped (Redis < 6.2?): {e}')

    def _parse_signal(self, fields: dict) -> IncomingSignal | None:
        try:
            payload_json = fields.get('data')
            if not payload_json:
                log.error(f'❌ signal 沒有 data field: {fields}')
                return None
            return IncomingSignal.model_validate_json(payload_json)
        except Exception as e:
            log.exception(f'❌ 信號解析失敗: {e}')
            return None

    def _handle_accept(self, sig: IncomingSignal, stake: int):
        """通過風控：轉成 BetOrder 寫到 bet_queue"""
        cfg = load_config('bet_rules')

        # 補齊 venue
        venue = sig.race.venue or resolve_venue(sig.race.race_date, sig.race.race_no)
        if not venue:
            log.error(f'❌ {sig.signal_id} 無法解析 venue (date={sig.race.race_date})')
            self._handle_reject(sig, RejectReason.VENUE_RESOLUTION_FAILED,
                                'cannot resolve venue from date+race_no')
            return

        order = BetOrder(
            signal_id=sig.signal_id,
            signal_source=sig.signal_source,
            race_date=sig.race.race_date,
            venue=venue,
            race_no=sig.race.race_no,
            bet_type=sig.bet.type,
            horse_no=sig.bet.horse_no,
            stake=stake,
            tier=sig.context.tier,
            score=sig.context.score,
            odds_at_signal=sig.context.odds_at_signal,
            sec_to_post_at_signal=sig.context.sec_to_post,
            consensus=sig.context.consensus,
            require_manual_confirm=cfg['global'].get('require_manual_confirm', False),
            dry_run=cfg['global'].get('dry_run', True),
        )

        try:
            self.r.xadd(
                rk.BET_QUEUE,
                {'data': order.model_dump_json()},
                maxlen=500,
                approximate=True,
            )
            log.info(
                f'✅ ACCEPT {sig.signal_id} → bet_queue '
                f'[{venue} R{sig.race.race_no} #{sig.bet.horse_no} WIN ${stake}]'
            )
        except Exception as e:
            # v9.47 fix #2: raise so process_signal does NOT xack. Without raise,
            # signal acknowledged but bet order never queued = silent drop.
            # Stuck in PEL is recoverable via XAUTOCLAIM at next startup; lost
            # ack is permanent.
            log.exception(f'❌ 寫入 bet_queue 失敗 (will not ack): {e}')
            raise

    def _handle_reject(self, sig: IncomingSignal, reason: RejectReason, detail: str):
        """拒絕：寫 log + 可選 TG 通知"""
        rej = Rejection(signal_id=sig.signal_id, reason=reason, detail=detail)

        log.warning(
            f'❌ REJECT {sig.signal_id} [{reason.value}] {detail}'
        )

        # 存一份拒絕紀錄供除錯
        try:
            rej_key = f'hkjc:rejected:{sig.signal_id}'
            self.r.setex(rej_key, 86400, rej.model_dump_json())
        except Exception:
            pass

        # TG 通知（orchestrator 不直接發，發給 tg_bot 代理）
        try:
            self.r.xadd(
                'hkjc:tg:outbox',
                {
                    'type': 'signal_rejected',
                    'data': json.dumps({
                        'signal_id': sig.signal_id,
                        'source': sig.signal_source.value,
                        'race_no': sig.race.race_no,
                        'horse_no': sig.bet.horse_no,
                        'reason': reason.value,
                        'detail': detail,
                    }),
                },
                maxlen=200,
                approximate=True,
            )
        except Exception:
            pass

    def process_signal(self, fields: dict) -> bool:
        """處理單一信號。回傳 True 表示已處理（ack）"""
        sig = self._parse_signal(fields)
        if not sig:
            return True  # ack 掉格式錯的信號

        # 跑風控
        accept, reason, detail, final_stake = self.engine.evaluate(sig)

        if accept:
            self._handle_accept(sig, final_stake)
        else:
            self._handle_reject(sig, reason, detail)

        return True

    def run(self):
        log.info(f'🎯 Orchestrator 啟動，監聽 {rk.SIGNAL_QUEUE}')

        # v9.47 fix #3: recover any PEL signals stuck from previous crash/ack-skip
        self._recover_pending()

        # v9.46: race-day-1 lesson — Redis connection error caused infinite same-error
        # retry loop (every 2s, 1h21min) with no reconnect attempt. Now: count
        # consecutive failures; after MAX_CONSECUTIVE_FAILS sys.exit(1) so PM2
        # autorestart kicks in with fresh Redis connection.
        consecutive_fails = 0
        MAX_CONSECUTIVE_FAILS = 5
        # Best-effort TG alert on imminent exit so Kenny knows
        def _alert_imminent_exit(err_msg: str):
            try:
                self.r.xadd(
                    'hkjc:tg:outbox',
                    {'type': 'orchestrator_dying', 'data': json.dumps({
                        'detail': err_msg[:300],
                        'consecutive_fails': consecutive_fails,
                    })},
                    maxlen=200, approximate=True,
                )
            except Exception:
                pass

        while self.running:
            try:
                # 阻塞讀取，最多等 5 秒
                messages = self.r.xreadgroup(
                    CONSUMER_GROUP,
                    CONSUMER_NAME,
                    {rk.SIGNAL_QUEUE: '>'},
                    count=10,
                    block=5000,
                )

                # 成功讀到 (即使是空) → reset counter
                consecutive_fails = 0

                if not messages:
                    continue

                for _stream, entries in messages:
                    for msg_id, fields in entries:
                        try:
                            ok = self.process_signal(fields)
                            if ok:
                                self.r.xack(rk.SIGNAL_QUEUE, CONSUMER_GROUP, msg_id)
                        except Exception as e:
                            log.exception(f'❌ 處理 {msg_id} 失敗: {e}')
                            # 不 ack，讓它下次重試

            except KeyboardInterrupt:
                log.info('👋 收到 Ctrl+C，準備關閉')
                self.running = False
            except Exception as e:
                consecutive_fails += 1
                log.exception(
                    f'❌ 主循環異常 [{consecutive_fails}/{MAX_CONSECUTIVE_FAILS}]: {e}'
                )
                if consecutive_fails >= MAX_CONSECUTIVE_FAILS:
                    log.error(
                        f'💥 連續 {MAX_CONSECUTIVE_FAILS} 次主循環異常，'
                        f'sys.exit(1) 讓 PM2 重啟'
                    )
                    _alert_imminent_exit(str(e))
                    sys.exit(1)
                time.sleep(2)  # 喘口氣再繼續

    def stop(self, *args):
        log.info('🛑 收到停止信號')
        self.running = False


# ============================================================
# 主程式
# ============================================================

if __name__ == '__main__':
    orch = Orchestrator()
    _sys_signal.signal(_sys_signal.SIGTERM, orch.stop)
    _sys_signal.signal(_sys_signal.SIGINT, orch.stop)
    orch.run()
