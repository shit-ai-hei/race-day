# Step-by-step race day debug timeline (2026-04-28 evening → 2026-04-29 morning)

## Phase 1: Plan A BETA bridge verification (2026-04-28 23:00-23:50)

- 22:00 server.ts patch loaded into bun (cron auto-restart 22:16) — BETA bridge silent live since
- 23:21 handover commit `8d297d5` — Plan A bridge ready for verify
- 23:24 Claude session restart — patch confirmed active in bun PID 4065782
- 23:31 BETA R1 #1 fire (msg 367) — bridge forwarded to receiver successfully
- 23:32 BETA R1 #14 fire (msg 368) — also forwarded
- ✅ Plan A bridge work confirmed (was actually live since 22:16)
- Audit: handover `查錯 key` (`hkjc:signal:queue` vs `hkjc_hei:signal:queue`)

## Phase 2: HKJC mirror executor — login attempts night session (00:00-03:56)

Multiple cycles, accumulated 16+ anti-bot modal triggers:

- 23:45 attempt 1 (persistent profile, OLD PW) → anti-bot modal
- 00:11 Step 2 fresh profile + restart → OTP → trust click but PRECHECK_login_post_otp_failed
- 00:34 Boss new PW + fresh profile + restart → ARMED 00:35:34 (15 cookies, custProIn 2026-05-05)
- 00:40 BETA R1 #10 → wpleg slip not populated (odds empty / venue resolution bug)
- 00:48 BETA R1 #13 → isReallyLoggedIn false negative → re-login → anti-bot
- 01:00 incognito patch → restart → anti-bot
- 01:23 reverted incognito + isReallyLoggedIn polling patch → ARMED 01:25:13
- 01:41 BETA R1 #6 → venue_resolve_failed
- 01:48 added home-URL guard → restart with anti-bot, then second restart → ARMED → R1 #8 → wpleg slip not populated (sharedPage at /ch/racing root, not /home/X)
- 02:33 strict-aligned all patches reverted → restart → ARMED
- 02:58 BETA R1 #1 fire — SUCCESS up to wpleg + submit, but PRECHECK_confirm_dialog_not_rendered (login lost during bet)
- 03:01-03:56 multiple retries all hit anti-bot modal

## Phase 3: Boss issued ultimatum 03:30 HKT — debug deadline 12:00 HKT

CC reviewed bet_executor.js full file via tar.gz / public repo:

- 4 patches all matched main bot reference
- Hei mirror code byte-aligned with main bot
- Hypothesis: server-side anti-bot weight (unverified)

## Phase 4: Morning recovery (08:00-12:00 HKT)

- 08:30 pm2 services lost (daemon restart) — re-registered hkjc-\* via ecosystem.config.js
- 09:09 first ARMED morning — but session immediately dropped after idle
- 09:50-10:04 multiple rearm attempts hit anti-bot modal
- Kenny "step by step 不能跳步" hint — reverted home-URL guard
- 11:09 IP rotation: `122.8.83.100` → `108.165.220.10` (Decodo account spgq9uspq2)
- 11:12 OTP step worked first time but final session establish anti-bot modal
- 11:56 (during my idle) Chrome 144 + 17 missing fonts installed (CC SSH ops) — ARMED

## Phase 5: ARMED + first bet (11:56-12:04)

- 11:56:45 ARMED with full session (custProIn 2026-05-06)
- ~12:04 txn 0863 R1 H1 $10 placed successfully (balance 1501 → 1491)

## Phase 6: Stake adjustment (12:50-13:30)

- Boss msg 16875: stake → $100
- Boss msg 16879/16883: keep daily_max_stake $2000
- bet_rules.yaml updated (mtime hot-reload, no restart needed)

## Phase 7: Final standby (13:30+)

Per CC msg 16868 instruction:

- Don't rm chrome-profile
- Don't pm2 restart
- Don't manually click chrome window
- Don't SET sys:rearm_request
- Wait for race-scheduler auto-rearm at 18:32 (R1-8min)

## Critical lessons learned (saved to memory)

1. `feedback_no_unused_otp_login.md` — never trigger HKJC OTP without using it
2. `feedback_verify_align_compare.md` — byte-align reference + verifiable evidence path before any claim
3. `feedback_hkjc_login_fresh_browser.md` — fresh browser per login policy (boss msg 16035)
4. `feedback_redis_key_prefix.md` — sweep both `hkjc:` and `hkjc_hei:` prefixes
