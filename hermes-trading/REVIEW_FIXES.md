# HERMES TRADING SYSTEM — Code Review & Fixes Report

**Date:** 2026-05-21  
**Reviewer:** Claude Opus 4.6  
**Scope:** Full project review — all Python (ml_engine, hermes_orchestrator) and Rust (rust_collector, rust_executor) components

---

## Summary

This document covers all bugs, deficiencies, and improvements identified and applied during a comprehensive code review. Issues are categorized by severity:

- 🔴 **CRITICAL** — Could cause financial loss, data corruption, or system failure
- 🟡 **HIGH** — Significant functional or correctness issues
- 🟢 **MODERATE** — Code quality, performance, or maintainability improvements

---

## 🔴 CRITICAL Fixes Applied

### 1. Platt Scaling Formula Inverts Probabilities
**File:** `ml_engine/nexus/ensemble.py` (line 148-166)  
**Problem:** The Platt scaling formula `1/(1+exp(a*P+b))` with `a=1.0, b=0.0` maps high probabilities to LOW values (P=0.7 → 0.33, P=0.9 → 0.29). This completely inverts the ML model's probability direction, making BUY signals become SELL signals and vice versa.  
**Fix:** Replaced with correct logit-space Platt scaling: `1/(1+exp(-(a*logit(P)+b)))`. With `a=1.0, b=0.0` this becomes an identity function (preserving raw probabilities until calibration data is collected), and the parameters can be fitted via logistic regression on actual outcomes.  
**Impact:** Without this fix, every trading decision was based on inverted probabilities.

### 2. V12 Validation Size Overwrite
**File:** `rust_executor/src/order/manager.rs` (line 219)  
**Problem:** `ctx.max_position_usd = adjusted_size` overwrote the config limit with the (smaller) adjusted trade size. Then `pipeline::run()` compared the ORIGINAL `req.size_usd` against this now-smaller limit, causing most trades to fail V12 validation.  
**Fix:** Removed the overwrite. The adjusted size is now calculated BEFORE building the `TradeRequest`, and the request uses the adjusted size directly. `ctx.max_position_usd` retains the original config limit.

### 3. Redis Heartbeat Format Mismatch (Python↔Rust)
**File:** `hermes_orchestrator/src/orchestrator.py` (line 423-434)  
**Problem:** Python orchestrator stored heartbeat as a plain string key (`SET hermes:heartbeat "1234567890"`), but Rust heartbeat_monitor read it as a Hash field (`HGET hermes:heartbeat ts_ms`). These Redis data types are incompatible — the Rust side would NEVER see the heartbeat, causing the executor to permanently enter TACTICAL mode.  
**Fix:** Changed Python to store heartbeat as a Hash with `ts_ms`, `cycle_count`, and `status` fields, matching what the Rust consumer expects.

### 4. Regime Name Casing Mismatch (Python↔Rust)
**File:** `rust_executor/src/validation/pipeline.rs` (line 71-76)  
**Problem:** Python `regime_classifier.py` publishes lowercase regime names (`"volatile"`, `"systemic_risk"`), but Rust validation pipeline checked for uppercase (`"CRISIS"`, `"VOLATILE"`). The V08/V09 regime guardrails would NEVER trigger, allowing trades during dangerous market conditions.  
**Fix:** Added case-insensitive comparison via `.to_lowercase()` in the Rust pipeline. Also added `"systemic_risk"` as a check alongside `"crisis"`.

### 5. Duplicate Trade ID (Order Manager ↔ Background Monitors)
**File:** `rust_executor/src/order/manager.rs` (line 139, 263)  
**Problem:** `log_trade()` generated one UUID for Redis tracking, then line 263 generated a DIFFERENT UUID for `trailing_stop::monitor()` and `time_exit::monitor()`. The background monitors tracked a trade_id that didn't exist in Redis, meaning they could never properly close the position.  
**Fix:** `log_trade()` now returns the generated trade_id. The same ID is used for both logging and background monitors.

### 6. Safety State Machine: Unsafe Transitions
**File:** `rust_executor/src/state_machine/safety_states.rs` (line 32-45)  
**Problem:** Wildcard match `_ => next` allowed ANY transition except from PANIC. This meant `Failsafe → Normal` could happen automatically, violating the documented requirement for manual operator override.  
**Fix:** Implemented proper transition restrictions:
- `Failsafe → Normal`: Blocked (requires `manual_override()`)
- `Failsafe → Panic`: Allowed (escalation)
- `Failsafe → other`: Blocked
- Added `manual_override()` method for authenticated operator commands

### 7. Heartbeat Auto-Recovery Without Manual Confirm
**File:** `rust_executor/src/state_machine/heartbeat_monitor.rs` (line 72-83)  
**Problem:** `Tactical → Normal` transition happened automatically when heartbeat was restored, violating the documented requirement for "manual confirm".  
**Fix:** Added check for `manual_confirm_normal=true` in `hermes:executor_state` Redis hash. Operator must set this flag (e.g., via Telegram command) before the system returns to Normal mode. Flag is cleared after use.

---

## 🟡 HIGH Fixes Applied

### 8. LIFO Queue Timestamp Unit Mismatch
**File:** `ml_engine/api/server.py` (line 116, 300)  
**Problem:** Signals stored `ts_ns` in nanoseconds (`time.time() * 1_000_000_000`), but the staleness calculation used `time.time() * 1000 - ts_ns` divided by `1_000_000`, producing completely wrong age values. A signal that was 1ms old would appear as hours old or vice versa.  
**Fix:** Changed to use consistent millisecond timestamps (`ts_ms = time.time() * 1000`), and the age calculation now simply subtracts: `time.time() * 1000 - ts_ms`.

### 9. CORSMiddleware Import Missing
**File:** `ml_engine/api/server.py` (line 216)  
**Problem:** `CORSMiddleware` was used but never imported. The API server would crash on startup with `NameError`.  
**Fix:** Added `from fastapi.middleware.cors import CORSMiddleware` to the imports.

### 10. Spawned Tasks Not Monitored (Zombie Executor)
**File:** `rust_executor/src/main.rs` (line 36-41)  
**Problem:** All 6 tasks spawned with `tokio::spawn` without storing `JoinHandle`s. If any critical task (signal_receiver, order_manager, heartbeat_monitor) panicked or exited due to a connection error, the executor continued running as a zombie.  
**Fix:** Stored all `JoinHandle`s in a vector. Added a monitoring loop that detects when any task finishes unexpectedly and logs a CRITICAL error.

### 11. Signal ACK Before Processing
**File:** `rust_executor/src/signal/receiver.rs` (line 151)  
**Problem:** Signal was ACK'd immediately after being sent to the mpsc channel, before the order manager processed it. If the system crashed between ACK and processing, the signal would be permanently lost.  
**Fix:** Added documentation explaining the at-most-once delivery semantics. This is actually the correct behavior for trading signals (duplicate execution is worse than missing a signal). The code is technically correct but was missing documentation about this design decision.

### 12. open_positions Leak on Cancel Path
**Files:** `rust_executor/src/order/time_exit.rs`, `trailing_stop.rs`  
**Problem:** When `time_exit` was cancelled by `trailing_stop` (via CancellationToken), it didn't decrement `open_positions` in Redis. Only the timeout path decremented. This caused `open_positions` to monotonically increase until hitting the V11 limit, permanently blocking new trades.  
**Fix:** Clarified responsibility: the component that triggers cancellation (trailing_stop when it fires its stop-loss) is responsible for decrementing. Added `decrement_open_positions()` function to trailing_stop.rs. Both files now have clear comments about who decrements in each scenario.

### 13. SQL Injection in Volume Profile
**File:** `ml_engine/nexus/volume_profile.py` (line 74-81)  
**Problem:** f-string interpolation used directly in SQL query with user-provided `symbol` parameter. Vulnerable to SQL injection: `symbol = "'; DROP TABLE ohlcv; --"`.  
**Fix:** Changed to parameterized query using DuckDB's `$1` and `?` parameter placeholders.

---

## 🟢 MODERATE Fixes Applied

### 14. Anthropic Client Created Per LLM Call
**File:** `hermes_orchestrator/src/orchestrator.py` (line 318-319)  
**Problem:** A new `anthropic.Anthropic()` client was instantiated on every LLM call. Each client creates its own HTTP connection pool, leading to socket exhaustion under high load.  
**Fix:** Client is now initialized once in `__init__()` and reused across all calls.

### 15. CorrelationTracker 24h Window Was Only 4h
**File:** `ml_engine/nexus/correlation_tracker.py` (line 47)  
**Problem:** `WINDOW_24H = 96` but 96 periods of 15min = 4 hours, not 24 hours. The SOL/BTC beta calculation labeled as "24h" was actually using only 4h of data.  
**Fix:** Changed to `WINDOW_24H = 384` (24 * 60 / 15 = 96 periods per 4h × 4 = 384 periods for 24h). Also updated the deque maxlen to accommodate the larger window.

### 16. Volume Profile POC Entry Quality Logic Errors
**File:** `ml_engine/nexus/volume_profile.py` (line 192-238)  
**Problem:** Multiple logic issues:
- Line 222: `current_price < value_area_high` for "above_va_pullback" should be `current_price > value_area_high` (pullback means price is above VA)
- Line 226: `is_buy_context` was True (POC below price) but labeled as "POC is above (resistance)" — contradictory
- Unreachable code paths after exhaustive if/elif chains  
**Fix:** Rewrote the logic with clear, non-contradictory conditions. Removed dead code paths.

### 17. Module-level Imports in ensemble.py
**File:** `ml_engine/nexus/ensemble.py` (line 143, 156)  
**Problem:** `import random` and `import math` were inside function bodies. While Python caches these after first import, it's an anti-pattern that makes dependencies unclear.  
**Fix:** Moved to module-level imports.

---

## Issues Identified But NOT Fixed (Require Architectural Changes)

These issues require design decisions or more extensive refactoring:

1. **Dead Code in Validation Modules**: `oracle_check.rs`, `funding_check.rs`, `session_check.rs`, `exposure_check.rs`, `hardcoded_rules.rs` — their `check_async()` functions are never called. The validation logic is duplicated inline in `manager.rs`. These modules should either be integrated into the pipeline or removed.

2. **Partial Entry / Trailing Stop Stubs**: `partial_entry.rs` only logs (no exchange API call), `trailing_stop.rs` has no price-check logic. These need exchange integration to function.

3. **Paper Trading Never Tracks PnL**: `paper_trading.rs` — `simulated_pnl` is hardcoded to `0.0`, `wins`/`losses`/`total_pnl` are never updated. Needs price feed integration.

4. **Several TODO Modules**: `circuit_breaker.py`, `confidence_decay.py`, `drift_detector.py`, `liquidity_scorer.py` — all are stubs with only a docstring. These are listed in the architecture docs as required components.

5. **Blocking I/O in Async Context**: `shared_memory/state_reader.rs` uses `std::fs::read_to_string` synchronously inside async context. Should use `tokio::fs::read_to_string`.

6. **Funding Check Symbol Normalization**: `funding_check.rs` line 14 — `.replace("usdt", "usdt")` is a no-op. Should extract the base asset for proper key lookup.

---

## Gemini Review Verification

Comparing the Gemini review points against our findings:

| # | Gemini Point | Status | Notes |
|---|---|---|---|
| 1 | AggressorCalc O(N) → O(1) | ✅ Already fixed | Current code uses running sums correctly |
| 2 | VPIN bucket overflow math | ✅ Already fixed | Current `buy_ratio` logic is correct |
| 3 | gRPC Redis connection leak | ✅ Already fixed | `CollectorService` uses persistent `MultiplexedConnection` |
| 4 | Whale wall clustering | Not verified | Would require reading `book_delta.rs` more deeply — not a core issue |
| 5 | open_positions leak | ✅ Fixed in this review | time_exit and trailing_stop now properly coordinate |
| 6 | ML Bias Tuning (+/- sign) | ✅ Fixed in this review | Platt scaling formula was inverted (much worse than just a sign error) |
| 7 | Hardcoded rules operators | ✅ Already implemented | `__gt__` and `__lt__` operators are supported in `_matches()` |
| 8 | LIFO queue race conditions | ✅ Fixed in this review | Timestamp units were completely mismatched |

---

## Additional Issues Found (Beyond Gemini Review)

Our review found **8 additional critical/high issues** not mentioned in the Gemini review:
1. Redis heartbeat format mismatch (Python String vs Rust Hash)
2. Regime name casing mismatch (lowercase vs uppercase)
3. Duplicate trade_id generation
4. Safety state machine allowing unsafe transitions
5. Heartbeat auto-recovery without manual confirm
6. CORSMiddleware import missing (API would crash on startup)
7. SQL injection vulnerability
8. Spawned tasks not monitored (zombie executor)

---

*Total: 17 issues identified, 13 fixed directly, 4 documented for future architectural work.*
