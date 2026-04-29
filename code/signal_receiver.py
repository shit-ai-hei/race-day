"""
signal_receiver.py - 信號接收 HTTP server

職責：
  - 監聽 POST /bet
  - 接收 ninja_v3 發來的信號
  - 做「最輕量的」格式驗證（Pydantic）
  - 寫入 Redis Stream 讓 orchestrator 處理

為何用 FastAPI：
  - async 處理快，不阻塞 ninja_v3
  - 自動產生 OpenAPI docs（/docs）方便除錯
  - Pydantic 整合好

為何不直接做風控：
  - 風控邏輯複雜、會變動，放 orchestrator 方便熱重載
  - receiver 職責單純 = 穩定

執行：
  python signal_receiver.py
  或
  uvicorn signal_receiver:app --host 127.0.0.1 --port 7800
"""

import json
import uuid
from datetime import datetime, timezone, timedelta

HKT = timezone(timedelta(hours=8))
from typing import Optional
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from common import (
    get_redis, get_logger, now_hk,
    SIGNAL_RECEIVER_HOST, SIGNAL_RECEIVER_PORT, rk,
)
from schemas import IncomingSignal

log = get_logger('signal_receiver', 'signal_receiver.log')


# ============================================================
# FastAPI app
# ============================================================

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup
    log.info(f'🚀 Signal receiver 啟動於 {SIGNAL_RECEIVER_HOST}:{SIGNAL_RECEIVER_PORT}')

    # 檢查 Redis
    r = get_redis()
    try:
        r.ping()
        log.info('✅ Redis 連線 OK')
    except Exception as e:
        log.error(f'❌ Redis 連線失敗: {e}')

    yield

    # Shutdown
    log.info('👋 Signal receiver 關閉')


app = FastAPI(
    title='HKJC Bet Signal Receiver',
    description='接收 ninja_v3 的 BETA 信號，寫入 Redis 給 orchestrator 處理',
    version='0.1.0',
    lifespan=lifespan,
)


# ============================================================
# v9.46: TG alert helper — XADD to hkjc:tg:outbox same as orchestrator.
# Reason: race-day-1 R4/R7 BETA signals were 422'd silently. Kenny had no
# visibility. Now every reject path emits a TG outbox message.
# ============================================================

def _tg_outbox_alert(alert_type: str, payload: dict) -> None:
    """Best-effort TG outbox push. Never raises (silent fail OK if Redis dead)."""
    try:
        r = get_redis()
        r.xadd(
            'hkjc:tg:outbox',
            {'type': alert_type, 'data': json.dumps(payload)},
            maxlen=200,
            approximate=True,
        )
    except Exception as e:
        log.warning(f'tg outbox alert failed (non-fatal): {e}')


@app.exception_handler(RequestValidationError)
async def validation_exception_handler(request: Request, exc: RequestValidationError):
    """v9.46: alert TG on Pydantic validation failure.

    Today R4 + R7 BETA signals hit sec_to_post constraint and 422'd silently.
    Now every 422 emits a Telegram alert so Kenny knows the model fired but
    the receiver rejected it.
    """
    try:
        # Try to extract signal_id + race info from the raw body for the alert
        body = None
        try:
            body = await request.json()
        except Exception:
            body = None
        signal_id = (body or {}).get('signal_id', 'unknown')
        race = (body or {}).get('race', {})
        bet = (body or {}).get('bet', {})
        ctx = (body or {}).get('context', {})
        log.warning(
            f'❌ PYDANTIC REJECT {signal_id} '
            f'errors={[(e["loc"], e["msg"]) for e in exc.errors()]}'
        )
        _tg_outbox_alert('signal_rejected', {
            'signal_id': signal_id,
            'source': (body or {}).get('signal_source', 'unknown'),
            'race_no': race.get('race_no', '?'),
            'horse_no': bet.get('horse_no', '?'),
            'reason': 'pydantic_validation',
            'detail': '; '.join(
                f'{".".join(str(p) for p in e["loc"])}: {e["msg"]}'
                for e in exc.errors()[:3]
            ),
        })
    except Exception as e:
        log.error(f'validation handler outer err (non-fatal): {e}')
    return JSONResponse(
        status_code=422,
        content={'detail': exc.errors()},
    )


# ============================================================
# 路由
# ============================================================

@app.get('/')
async def root():
    return {
        'service': 'hkjc-signal-receiver',
        'version': '0.1.0',
        'status': 'alive',
        'timestamp': now_hk().isoformat(),
    }


@app.get('/health')
async def health():
    """健康檢查 endpoint（給 PM2 或監控系統呼叫）"""
    r = get_redis()
    try:
        redis_ok = r.ping()
    except Exception as e:
        return JSONResponse(
            status_code=503,
            content={'status': 'unhealthy', 'redis': False, 'error': str(e)},
        )

    # 取得 queue 長度作為額外資訊
    try:
        queue_len = r.xlen(rk.SIGNAL_QUEUE)
    except Exception:
        queue_len = -1

    return {
        'status': 'healthy',
        'redis': redis_ok,
        'signal_queue_length': queue_len,
        'timestamp': now_hk().isoformat(),
    }


@app.post('/bet')
async def receive_signal(signal: IncomingSignal, request: Request):
    """
    接收下單信號

    Responses:
      200 - 已接受、寫入 queue
      409 - 重複信號（同 signal_id）
      400 - Pydantic 驗證失敗（FastAPI 自動處理）
      503 - Redis 掛了
    """
    r = get_redis()

    # 補充 received_at — explicit HKT, never naive (system timezone-agnostic safety)
    signal.received_at = datetime.now(HKT)

    signal_id = signal.signal_id

    # ───────────────────────────────────────
    # 去重檢查（同 signal_id 不處理）
    # ───────────────────────────────────────
    dedup_key = rk.SIGNAL_DEDUP(signal_id)
    try:
        # SET NX EX：只有 key 不存在才設定，成功回 True
        # TTL 300 秒後才能再接受同樣 signal_id（等於去重窗口）
        first_time = r.set(dedup_key, '1', nx=True, ex=300)
        if not first_time:
            log.warning(f'🔁 {signal_id} 重複信號（dedup）')
            # v9.46: alert TG on dup so Kenny sees retried signals
            _tg_outbox_alert('signal_rejected', {
                'signal_id': signal_id,
                'source': signal.signal_source.value if signal else 'unknown',
                'race_no': signal.race.race_no if signal else '?',
                'horse_no': signal.bet.horse_no if signal else '?',
                'reason': 'duplicate',
                'detail': f'signal_id seen within 300s dedup window',
            })
            raise HTTPException(status_code=409, detail='duplicate signal_id')

    except HTTPException:
        raise
    except Exception as e:
        log.error(f'❌ Redis SET NX 失敗: {e}')
        # v9.46: alert TG on Redis errors — these are infra issues Kenny needs to see
        _tg_outbox_alert('signal_rejected', {
            'signal_id': signal_id,
            'source': signal.signal_source.value if signal else 'unknown',
            'race_no': signal.race.race_no if signal else '?',
            'horse_no': signal.bet.horse_no if signal else '?',
            'reason': 'redis_error',
            'detail': str(e)[:200],
        })
        raise HTTPException(status_code=503, detail=f'redis error: {e}')

    # ───────────────────────────────────────
    # 寫入 Redis Stream 給 orchestrator
    # ───────────────────────────────────────
    try:
        payload_json = signal.model_dump_json()
        msg_id = r.xadd(
            rk.SIGNAL_QUEUE,
            {'data': payload_json},
            maxlen=1000,      # 環形佇列，最多保留 1000 筆
            approximate=True,
        )

        queue_len = r.xlen(rk.SIGNAL_QUEUE)

        log.info(
            f'✅ {signal_id} 已入佇列 '
            f'(source={signal.signal_source} R{signal.race.race_no} '
            f'#{signal.bet.horse_no}, msg_id={msg_id}, queue_len={queue_len})'
        )

        return {
            'accepted': True,
            'signal_id': signal_id,
            'msg_id': msg_id,
            'queue_len': queue_len,
            'timestamp': now_hk().isoformat(),
        }

    except Exception as e:
        log.exception(f'❌ 寫入 queue 失敗: {e}')
        # 寫入失敗，回滾 dedup（讓下次可重試）
        try:
            r.delete(dedup_key)
        except Exception:
            pass
        raise HTTPException(status_code=503, detail=f'queue write error: {e}')


@app.get('/stats')
async def get_stats():
    """當前 queue 狀態 + 當日統計"""
    r = get_redis()
    today = now_hk().strftime('%Y-%m-%d')

    try:
        return {
            'today': today,
            'queue_length': r.xlen(rk.SIGNAL_QUEUE),
            'daily_stake': int(r.get(rk.STATS_DAILY_STAKE(today)) or 0),
            'daily_count': int(r.get(rk.STATS_DAILY_COUNT(today)) or 0),
            'daily_fail': int(r.get(rk.STATS_DAILY_FAIL(today)) or 0),
            'daily_pnl': int(r.get(rk.STATS_DAILY_PNL(today)) or 0),
            'system_paused': r.get(rk.SYS_PAUSED) == '1',
            'system_halted': r.get(rk.SYS_HALTED) == '1',
        }
    except Exception as e:
        raise HTTPException(status_code=503, detail=str(e))


@app.post('/test/echo')
async def test_echo(payload: dict):
    """
    測試用 endpoint - 回顯 payload 不寫 Redis
    用來驗證網路連線正常
    """
    log.info(f'🔊 test/echo: {payload}')
    return {'echoed': payload, 'timestamp': now_hk().isoformat()}


# ============================================================
# 主程式
# ============================================================

if __name__ == '__main__':
    import uvicorn
    uvicorn.run(
        'signal_receiver:app',
        host=SIGNAL_RECEIVER_HOST,
        port=SIGNAL_RECEIVER_PORT,
        log_level='info',
        access_log=False,   # 關掉 access log，我們用自己的 logger
    )
