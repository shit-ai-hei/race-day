# Race Day 2026-04-29 — Hei mirror snapshot

Repo created per boss msg 2161 (2026-04-29 13:59 HKT).

Records all code, configs, and steps taken for race day operations on 2026-04-29 HV (Happy Valley) night meeting (R1 18:40 HKT).

## Layout

- `code/` — source code (bet_executor.js, bet_orchestrator.py, etc.)
- `config/` — bet_rules.yaml, hkjc_selectors.yaml, .env (REDACTED)
- `docs/` — worklog + step-by-step debug timeline

## Production paths (srv1495627 claude-user@host)

| File                         | Production path                                               |
| ---------------------------- | ------------------------------------------------------------- |
| code/bet_executor.js         | /root/clawd/hkjc-bet-executor-hei/node/bet_executor.js        |
| code/bet_orchestrator.py     | /root/clawd/hkjc-bet-executor-hei/python/bet_orchestrator.py  |
| code/signal_receiver.py      | /root/clawd/hkjc-bet-executor-hei/python/signal_receiver.py   |
| code/race_scheduler.py       | /root/clawd/hkjc-bet-executor-hei/python/race_scheduler.py    |
| code/tg_otp_bot.py           | /root/clawd/hkjc-bet-executor-hei/python/bot/tg_otp_bot.py    |
| code/ecosystem.config.js     | /root/clawd/hkjc-bet-executor-hei/scripts/ecosystem.config.js |
| code/package.json            | /root/clawd/hkjc-bet-executor-hei/node/package.json           |
| code/hkjc_mouse_keepalive.sh | /home/claude-user/.claude/scripts/hkjc_mouse_keepalive.sh     |
| config/bet_rules.yaml        | /root/clawd/hkjc-bet-executor-hei/config/bet_rules.yaml       |
| config/hkjc_selectors.yaml   | /root/clawd/hkjc-bet-executor-hei/config/hkjc_selectors.yaml  |
| config/env.root.example      | /root/clawd/hkjc-bet-executor-hei/.env (REDACTED)             |
| config/env.node.example      | /root/clawd/hkjc-bet-executor-hei/node/.env (REDACTED)        |
| docs/worklog_2026-04-28.md   | chiikawa-workspace mirror copy                                |

## Race day stake config (final)

- Per bet: $100 HKD WIN
- Daily max: $2000 HKD
- Cooldown between bets: 300-600s random
- Tier A/B: same stake (no differentiation per Kenny's spec)

## Critical settings tuned tonight

1. `--incognito` flag in launchBrowser — REVERTED (per Kenny "對齊一模一樣")
2. isReallyLoggedIn polling — REVERTED back to single waitForSelector (matches main bot)
3. Home-URL guard at placeBet entry — REVERTED (per Kenny "跳步 = 自動登出")
4. Anti-bot modal detect (服務無法使用) — KEPT (Hei mirror addition, matches Kenny's spec)
5. ANTI_BOT auto-halt special case in handleFailureBookkeeping — KEPT
6. PW_PROXY rotated from `122.8.83.100` → `108.165.220.10` (account spgq9uspq2)
7. Chrome 144 + 17 missing fonts installed (alignment with Kenny VPS)

## Final ARMED state

- 2026-04-29 11:56:45 HKT — preArmSession ARMED
- 15 cookies including custProIn (trust device, expires 2026-05-06)
- URL: bet.hkjc.com/ch/racing/home/2026-04-29/HV/1
- Account 46628074 / Balance $1,491.00 (post txn 0863 R1 H1 $10)

## Race day plan (race-eve auto-flow)

| Time HKT        | Event                                                                  |
| --------------- | ---------------------------------------------------------------------- |
| ~12:00 onwards  | Standby mode — no manual intervention                                  |
| 18:32           | race_scheduler auto-set sys:rearm_request → bot in-place check → ARMED |
| 18:35-18:39     | BETA bot fires R1 signal → mirror auto-pickup → place bet              |
| 18:40           | R1 starts (HV)                                                         |
| Repeat per race | R2 (~19:14), R3, ... R9 (~22:50)                                       |
| ~23:20          | race_scheduler shutdown → close chrome                                 |

## Sensitive data (REDACTED in this repo)

- HKJC_PASSWORD
- TG_BOT_TOKEN
- PW_PROXY password segment
