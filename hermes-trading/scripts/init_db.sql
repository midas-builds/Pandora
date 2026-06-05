-- ═══════════════════════════════════════════════════════════════════════════════
-- HERMES TRADING SYSTEM — TimescaleDB Schema Completo
-- Prompt 3: TIMESCALEDB SCHEMA COMPLETO
-- ═══════════════════════════════════════════════════════════════════════════════

-- ── Extensions ─────────────────────────────────────────────────────────────────
CREATE EXTENSION IF NOT EXISTS timescaledb;
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- ═══════════════════════════════════════════════════════════════════════════════
-- 1. OHLCV (hypertable, chunk_time_interval 7 days)
-- ═══════════════════════════════════════════════════════════════════════════════
CREATE TABLE IF NOT EXISTS ohlcv (
    time                TIMESTAMPTZ NOT NULL,
    symbol              VARCHAR(20) NOT NULL,
    timeframe           VARCHAR(10) NOT NULL,
    open                DOUBLE PRECISION,
    high                DOUBLE PRECISION,
    low                 DOUBLE PRECISION,
    close               DOUBLE PRECISION,
    volume              DOUBLE PRECISION,
    quote_volume        DOUBLE PRECISION,
    trades              BIGINT,
    taker_buy_volume    DOUBLE PRECISION,
    PRIMARY KEY (time, symbol, timeframe)
);

SELECT create_hypertable('ohlcv', 'time',
    chunk_time_interval => INTERVAL '7 days',
    if_not_exists => TRUE
);

CREATE INDEX IF NOT EXISTS idx_ohlcv_symbol_time ON ohlcv (symbol, time DESC);

-- ═══════════════════════════════════════════════════════════════════════════════
-- 2. TRADES (hypertable) — incluir TODAS as colunas novas
-- ═══════════════════════════════════════════════════════════════════════════════
CREATE TABLE IF NOT EXISTS trades (
    trade_id                        UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    opened_at                       TIMESTAMPTZ NOT NULL,
    closed_at                       TIMESTAMPTZ,
    symbol                          VARCHAR(20) NOT NULL,
    side                            VARCHAR(10) NOT NULL,
    entry_price                     DOUBLE PRECISION,
    exit_price                      DOUBLE PRECISION,
    stop_loss                       DOUBLE PRECISION,
    take_profit                     DOUBLE PRECISION,
    size_pct                        DOUBLE PRECISION,
    size_usd                        DOUBLE PRECISION,
    leverage                        INT,
    pnl_usd                         DOUBLE PRECISION,
    pnl_pct                         DOUBLE PRECISION,
    status                          VARCHAR(20) DEFAULT 'open',
    close_reason                    VARCHAR(50),
    ml_regime                       VARCHAR(30),
    ml_confidence                   DOUBLE PRECISION,

    -- Novas colunas do prompt 3
    session_at_entry                VARCHAR(20),
    movement_energy_at_entry        DOUBLE PRECISION,
    poc_entry_quality               VARCHAR(30),
    poc_price_at_entry              DOUBLE PRECISION,
    inside_value_area_at_entry      BOOLEAN DEFAULT FALSE,
    tranche_split                   BOOLEAN DEFAULT FALSE,
    tranche2_executed               BOOLEAN DEFAULT FALSE,
    tranche2_price                  DOUBLE PRECISION,
    news_impact_at_entry            DOUBLE PRECISION,
    deribit_pc_at_entry             DOUBLE PRECISION,
    vpin_at_entry                   DOUBLE PRECISION,
    conflict_score_at_entry         DOUBLE PRECISION,
    btc_eth_corr_at_entry           DOUBLE PRECISION,
    economic_event_near             BOOLEAN DEFAULT FALSE,
    funding_timing_risk             VARCHAR(10),
    hardcoded_rules_applied         UUID[] DEFAULT '{}',
    shadow_pnl_pct                  DOUBLE PRECISION,
    autopsy_performed               BOOLEAN DEFAULT FALSE,
    rag_trades_used                 INT DEFAULT 0,
    hermes_reasoning                TEXT,
    veto_checks_passed              TEXT[] DEFAULT '{}',
    model_version                   VARCHAR(50)
);

SELECT create_hypertable('trades', 'opened_at',
    chunk_time_interval => INTERVAL '7 days',
    if_not_exists => TRUE
);

CREATE INDEX IF NOT EXISTS idx_trades_symbol_time ON trades (symbol, opened_at DESC);
CREATE INDEX IF NOT EXISTS idx_trades_status ON trades (symbol, status);
CREATE INDEX IF NOT EXISTS idx_trades_session ON trades (session_at_entry);
CREATE INDEX IF NOT EXISTS idx_trades_regime ON trades (ml_regime);
CREATE INDEX IF NOT EXISTS idx_trades_poc_quality ON trades (poc_entry_quality);
CREATE INDEX IF NOT EXISTS idx_trades_conflict ON trades (conflict_score_at_entry);

-- ═══════════════════════════════════════════════════════════════════════════════
-- 3. SHADOW_TRADES (hypertable) — mesmas colunas + signal_id para JOIN
-- ═══════════════════════════════════════════════════════════════════════════════
CREATE TABLE IF NOT EXISTS shadow_trades (
    shadow_trade_id                 UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    signal_id                       UUID NOT NULL,
    live_trade_id                   UUID,
    opened_at                       TIMESTAMPTZ NOT NULL,
    closed_at                       TIMESTAMPTZ,
    symbol                          VARCHAR(20) NOT NULL,
    side                            VARCHAR(10) NOT NULL,
    entry_price                     DOUBLE PRECISION,
    exit_price                      DOUBLE PRECISION,
    stop_loss                       DOUBLE PRECISION,
    take_profit                     DOUBLE PRECISION,
    size_pct                        DOUBLE PRECISION,
    size_usd                        DOUBLE PRECISION,
    leverage                        INT,
    pnl_usd                         DOUBLE PRECISION,
    pnl_pct                         DOUBLE PRECISION,
    status                          VARCHAR(20) DEFAULT 'open',
    close_reason                    VARCHAR(50),
    ml_regime                       VARCHAR(30),
    ml_confidence                   DOUBLE PRECISION,
    session_at_entry                VARCHAR(20),
    movement_energy_at_entry        DOUBLE PRECISION,
    poc_entry_quality               VARCHAR(30),
    poc_price_at_entry              DOUBLE PRECISION,
    inside_value_area_at_entry      BOOLEAN DEFAULT FALSE,
    tranche_split                   BOOLEAN DEFAULT FALSE,
    tranche2_executed               BOOLEAN DEFAULT FALSE,
    tranche2_price                  DOUBLE PRECISION,
    news_impact_at_entry            DOUBLE PRECISION,
    deribit_pc_at_entry             DOUBLE PRECISION,
    vpin_at_entry                   DOUBLE PRECISION,
    conflict_score_at_entry         DOUBLE PRECISION,
    btc_eth_corr_at_entry           DOUBLE PRECISION,
    economic_event_near             BOOLEAN DEFAULT FALSE,
    funding_timing_risk             VARCHAR(10),
    hardcoded_rules_applied         UUID[] DEFAULT '{}',
    shadow_pnl_pct                  DOUBLE PRECISION,
    autopsy_performed               BOOLEAN DEFAULT FALSE,
    rag_trades_used                 INT DEFAULT 0,
    hermes_reasoning                TEXT,
    veto_checks_passed              TEXT[] DEFAULT '{}',
    model_version                   VARCHAR(50)
);

SELECT create_hypertable('shadow_trades', 'opened_at',
    chunk_time_interval => INTERVAL '7 days',
    if_not_exists => TRUE
);

CREATE INDEX IF NOT EXISTS idx_shadow_signal ON shadow_trades (signal_id);
CREATE INDEX IF NOT EXISTS idx_shadow_live ON shadow_trades (live_trade_id);
CREATE INDEX IF NOT EXISTS idx_shadow_symbol_time ON shadow_trades (symbol, opened_at DESC);

-- ═══════════════════════════════════════════════════════════════════════════════
-- 4. SIGNALS — incluir colunas novas
-- ═══════════════════════════════════════════════════════════════════════════════
CREATE TABLE IF NOT EXISTS signals (
    signal_id                   UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    generated_at                TIMESTAMPTZ NOT NULL,
    symbol                      VARCHAR(20) NOT NULL,
    timeframe                   VARCHAR(10) NOT NULL,
    side                        VARCHAR(10) NOT NULL,
    confidence                  DOUBLE PRECISION,
    entry_price                 DOUBLE PRECISION,
    stop_loss                   DOUBLE PRECISION,
    take_profit                 DOUBLE PRECISION,
    regime                      VARCHAR(30),
    executed                    BOOLEAN DEFAULT FALSE,
    rejected                    BOOLEAN DEFAULT FALSE,

    -- Novas colunas do prompt 3
    session_at_signal           VARCHAR(20),
    poc_entry_quality           VARCHAR(30),
    movement_energy             DOUBLE PRECISION,
    rejection_layer             VARCHAR(50),
    rejection_reason            TEXT,
    hardcoded_rule_blocked      UUID
);

CREATE INDEX IF NOT EXISTS idx_signals_symbol_time ON signals (symbol, generated_at DESC);
CREATE INDEX IF NOT EXISTS idx_signals_executed ON signals (executed, rejected);

-- ═══════════════════════════════════════════════════════════════════════════════
-- 5. NEWS_RAW (hypertable, chunk 1 day)
-- ═══════════════════════════════════════════════════════════════════════════════
CREATE TABLE IF NOT EXISTS news_raw (
    time                TIMESTAMPTZ NOT NULL,
    source              VARCHAR(20),
    headline            TEXT,
    url                 TEXT,
    impact_score        DOUBLE PRECISION,
    symbol_mentioned    VARCHAR(20)
);

SELECT create_hypertable('news_raw', 'time',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists => TRUE
);

CREATE INDEX IF NOT EXISTS idx_news_time ON news_raw (time DESC);
CREATE INDEX IF NOT EXISTS idx_news_symbol ON news_raw (symbol_mentioned, time DESC);

-- ═══════════════════════════════════════════════════════════════════════════════
-- 6. NEWS_SCORES (hypertable)
-- ═══════════════════════════════════════════════════════════════════════════════
CREATE TABLE IF NOT EXISTS news_scores (
    time                    TIMESTAMPTZ NOT NULL,
    symbol                  VARCHAR(20) NOT NULL,
    news_impact_score       DOUBLE PRECISION,
    news_sentiment          VARCHAR(20),
    news_catalyst_near      BOOLEAN,
    top_headlines           TEXT[],
    haiku_summary           TEXT,
    PRIMARY KEY (time, symbol)
);

SELECT create_hypertable('news_scores', 'time',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists => TRUE
);

CREATE INDEX IF NOT EXISTS idx_news_scores_symbol ON news_scores (symbol, time DESC);

-- ═══════════════════════════════════════════════════════════════════════════════
-- 7. VOLUME_PROFILE_HISTORY (hypertable)
-- ═══════════════════════════════════════════════════════════════════════════════
CREATE TABLE IF NOT EXISTS volume_profile_history (
    time                TIMESTAMPTZ NOT NULL,
    symbol              VARCHAR(20) NOT NULL,
    poc_price           DOUBLE PRECISION,
    poc_strength        DOUBLE PRECISION,
    value_area_high     DOUBLE PRECISION,
    value_area_low      DOUBLE PRECISION,
    PRIMARY KEY (time, symbol)
);

SELECT create_hypertable('volume_profile_history', 'time',
    chunk_time_interval => INTERVAL '7 days',
    if_not_exists => TRUE
);

CREATE INDEX IF NOT EXISTS idx_volume_profile_symbol ON volume_profile_history (symbol, time DESC);

-- ═══════════════════════════════════════════════════════════════════════════════
-- 8. MICROSTRUCTURE_HISTORY (hypertable)
-- ═══════════════════════════════════════════════════════════════════════════════
CREATE TABLE IF NOT EXISTS microstructure_history (
    time                    TIMESTAMPTZ NOT NULL,
    symbol                  VARCHAR(20) NOT NULL,
    vpin                    DOUBLE PRECISION,
    buy_sell_aggressor_ratio DOUBLE PRECISION,
    book_delta_velocity     DOUBLE PRECISION,
    absorption_score        DOUBLE PRECISION,
    micro_slope             DOUBLE PRECISION,
    movement_energy         DOUBLE PRECISION,
    PRIMARY KEY (time, symbol)
);

SELECT create_hypertable('microstructure_history', 'time',
    chunk_time_interval => INTERVAL '7 days',
    if_not_exists => TRUE
);

CREATE INDEX IF NOT EXISTS idx_micro_symbol ON microstructure_history (symbol, time DESC);

-- ═══════════════════════════════════════════════════════════════════════════════
-- 9. LOSS_AUTOPSY — incluir colunas novas
-- ═══════════════════════════════════════════════════════════════════════════════
CREATE TABLE IF NOT EXISTS loss_autopsy (
    autopsy_id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    trade_id                    UUID NOT NULL,
    performed_at                TIMESTAMPTZ DEFAULT NOW(),
    symbol                      VARCHAR(20) NOT NULL,
    timeframe                   VARCHAR(10),
    ml_regime                   VARCHAR(30),
    warning_flags               TEXT[],
    vpin_at_entry               DOUBLE PRECISION,
    drift_score_at_entry        DOUBLE PRECISION,
    deribit_pc_ratio            DOUBLE PRECISION,
    btc_eth_corr_at_entry       DOUBLE PRECISION,

    -- Novas colunas do prompt 3
    conflict_score              DOUBLE PRECISION,
    poc_entry_quality           VARCHAR(30),
    movement_energy_at_entry    DOUBLE PRECISION,

    pattern_matched             BOOLEAN DEFAULT FALSE,
    notes                       TEXT
);

CREATE INDEX IF NOT EXISTS idx_autopsy_trade ON loss_autopsy (trade_id);
CREATE INDEX IF NOT EXISTS idx_autopsy_symbol_regime ON loss_autopsy (symbol, ml_regime);
CREATE INDEX IF NOT EXISTS idx_autopsy_flags ON loss_autopsy USING GIN (warning_flags);

-- ═══════════════════════════════════════════════════════════════════════════════
-- 10. HARDCODED_RULES
-- ═══════════════════════════════════════════════════════════════════════════════
CREATE TABLE IF NOT EXISTS hardcoded_rules (
    rule_id                 UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    rule_name               VARCHAR(100) NOT NULL UNIQUE,
    rule_source_flag        VARCHAR(50),
    rule_condition_json     JSONB,
    accuracy_pct            DOUBLE PRECISION,
    sample_size             INT,
    active                  BOOLEAN DEFAULT TRUE,
    created_at              TIMESTAMPTZ DEFAULT NOW(),
    approved_by             VARCHAR(50),
    applied_count           INT DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_rules_active ON hardcoded_rules (active);
CREATE INDEX IF NOT EXISTS idx_rules_accuracy ON hardcoded_rules (accuracy_pct DESC);

-- ═══════════════════════════════════════════════════════════════════════════════
-- 11. ECONOMIC_EVENTS
-- ═══════════════════════════════════════════════════════════════════════════════
CREATE TABLE IF NOT EXISTS economic_events (
    event_id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    event_name          VARCHAR(100),
    datetime_utc        TIMESTAMPTZ NOT NULL,
    impact              VARCHAR(10)
);

CREATE INDEX IF NOT EXISTS idx_events_datetime ON economic_events (datetime_utc);

-- ═══════════════════════════════════════════════════════════════════════════════
-- 12. CORRELATION_HISTORY (hypertable)
-- ═══════════════════════════════════════════════════════════════════════════════
CREATE TABLE IF NOT EXISTS correlation_history (
    time                    TIMESTAMPTZ NOT NULL,
    btc_eth_corr_4h         DOUBLE PRECISION,
    btc_eth_corr_1h         DOUBLE PRECISION,
    eth_btc_ratio_slope     DOUBLE PRECISION,
    sol_btc_beta_24h        DOUBLE PRECISION,
    btc_dominance_pct       DOUBLE PRECISION,
    btc_dominance_delta_1h  DOUBLE PRECISION,
    PRIMARY KEY (time)
);

SELECT create_hypertable('correlation_history', 'time',
    chunk_time_interval => INTERVAL '7 days',
    if_not_exists => TRUE
);

-- ═══════════════════════════════════════════════════════════════════════════════
-- 13. DERIBIT_HISTORY (hypertable)
-- ═══════════════════════════════════════════════════════════════════════════════
CREATE TABLE IF NOT EXISTS deribit_history (
    time                    TIMESTAMPTZ NOT NULL,
    symbol                  VARCHAR(20) NOT NULL,
    put_call_ratio          DOUBLE PRECISION,
    max_pain_usd            DOUBLE PRECISION,
    iv_30d                  DOUBLE PRECISION,
    total_put_oi            DOUBLE PRECISION,
    total_call_oi           DOUBLE PRECISION,
    signal                  VARCHAR(20),
    PRIMARY KEY (time, symbol)
);

SELECT create_hypertable('deribit_history', 'time',
    chunk_time_interval => INTERVAL '7 days',
    if_not_exists => TRUE
);

CREATE INDEX IF NOT EXISTS idx_deribit_symbol ON deribit_history (symbol, time DESC);

-- ═══════════════════════════════════════════════════════════════════════════════
-- 14. ML_FEATURES_HISTORY (hypertable, retention 7 days)
-- ═══════════════════════════════════════════════════════════════════════════════
CREATE TABLE IF NOT EXISTS ml_features_history (
    time                    TIMESTAMPTZ NOT NULL,
    symbol                  VARCHAR(20) NOT NULL,
    regime                  VARCHAR(30),
    regime_confidence       DOUBLE PRECISION,
    direction_prob_up       DOUBLE PRECISION,
    direction_prob_down     DOUBLE PRECISION,
    movement_energy         DOUBLE PRECISION,
    anomaly_detected        BOOLEAN,
    drift_score             DOUBLE PRECISION,
    liquidity_score         DOUBLE PRECISION,
    feature_stability_index DOUBLE PRECISION,
    PRIMARY KEY (time, symbol)
);

SELECT create_hypertable('ml_features_history', 'time',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists => TRUE
);

CREATE INDEX IF NOT EXISTS idx_ml_features_symbol ON ml_features_history (symbol, time DESC);

-- Retention policy: 7 days
SELECT add_retention_policy('ml_features_history', INTERVAL '7 days', if_not_exists => TRUE);

-- ═══════════════════════════════════════════════════════════════════════════════
-- VIEWS OBRIGATÓRIAS
-- ═══════════════════════════════════════════════════════════════════════════════

-- 1. SESSION_PERFORMANCE_ANALYSIS — win_rate e PnL por sessão e símbolo
CREATE OR REPLACE VIEW session_performance_analysis AS
SELECT
    session_at_entry,
    symbol,
    COUNT(*) AS total_trades,
    SUM(CASE WHEN pnl_pct > 0 THEN 1 ELSE 0 END) AS wins,
    ROUND(100.0 * SUM(CASE WHEN pnl_pct > 0 THEN 1 ELSE 0 END) / COUNT(*), 2) AS win_rate_pct,
    ROUND(AVG(pnl_pct), 3) AS avg_pnl_pct,
    ROUND(SUM(pnl_usd), 2) AS total_pnl_usd,
    ROUND(AVG(CASE WHEN pnl_pct > 0 THEN pnl_pct END), 3) AS avg_win_pct,
    ROUND(AVG(CASE WHEN pnl_pct < 0 THEN pnl_pct END), 3) AS avg_loss_pct
FROM trades
WHERE status = 'closed' AND session_at_entry IS NOT NULL
GROUP BY session_at_entry, symbol
ORDER BY session_at_entry, symbol;

-- 2. SHADOW_VS_LIVE — slippage semanal live vs shadow
CREATE OR REPLACE VIEW shadow_vs_live AS
SELECT
    date_trunc('week', t.opened_at) AS week,
    t.symbol,
    COUNT(t.trade_id) AS live_trades,
    ROUND(AVG(t.pnl_pct), 3) AS live_avg_pnl_pct,
    COUNT(s.shadow_trade_id) AS shadow_trades,
    ROUND(AVG(s.pnl_pct), 3) AS shadow_avg_pnl_pct,
    ROUND(AVG(t.pnl_pct) - AVG(s.pnl_pct), 3) AS slippage_pct
FROM trades t
LEFT JOIN shadow_trades s ON s.live_trade_id = t.trade_id
WHERE t.status = 'closed' AND s.status = 'closed'
GROUP BY week, t.symbol
ORDER BY week DESC, t.symbol;

-- 3. LOSS_AUTOPSY_PATTERNS — flags mais comuns por regime
CREATE OR REPLACE VIEW loss_autopsy_patterns AS
SELECT
    ml_regime,
    unnest(warning_flags) AS flag,
    COUNT(*) AS occurrences,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (PARTITION BY ml_regime), 2) AS pct_of_regime_losses
FROM loss_autopsy
WHERE warning_flags IS NOT NULL AND array_length(warning_flags, 1) > 0
GROUP BY ml_regime, flag
ORDER BY ml_regime, occurrences DESC;

-- 4. HARDCODED_RULES_EFFECTIVENESS — efetividade das regras
CREATE OR REPLACE VIEW hardcoded_rules_effectiveness AS
SELECT
    r.rule_id,
    r.rule_name,
    r.accuracy_pct,
    r.sample_size,
    r.applied_count,
    r.active,
    COUNT(t.trade_id) AS trades_with_rule,
    ROUND(100.0 * SUM(CASE WHEN t.pnl_pct > 0 THEN 1 ELSE 0 END) / NULLIF(COUNT(t.trade_id), 0), 2) AS actual_win_rate_pct,
    ROUND(AVG(t.pnl_pct), 3) AS avg_pnl_pct
FROM hardcoded_rules r
LEFT JOIN trades t ON r.rule_id = ANY(t.hardcoded_rules_applied)
WHERE t.status = 'closed'
GROUP BY r.rule_id, r.rule_name, r.accuracy_pct, r.sample_size, r.applied_count, r.active
ORDER BY r.applied_count DESC;

-- 5. PERFORMANCE_BY_REGIME — métricas por regime
CREATE OR REPLACE VIEW performance_by_regime AS
SELECT
    ml_regime,
    COUNT(*) AS total_trades,
    SUM(CASE WHEN pnl_pct > 0 THEN 1 ELSE 0 END) AS wins,
    ROUND(100.0 * SUM(CASE WHEN pnl_pct > 0 THEN 1 ELSE 0 END) / COUNT(*), 2) AS win_rate_pct,
    ROUND(AVG(pnl_pct), 3) AS avg_pnl_pct,
    ROUND(SUM(pnl_usd), 2) AS total_pnl_usd,
    ROUND(AVG(ml_confidence), 3) AS avg_confidence,
    ROUND(AVG(CASE WHEN pnl_pct > 0 THEN pnl_pct END), 3) AS avg_win_pct,
    ROUND(AVG(CASE WHEN pnl_pct < 0 THEN pnl_pct END), 3) AS avg_loss_pct,
    ROUND(AVG(CASE WHEN pnl_pct > 0 THEN pnl_pct END) /
          NULLIF(ABS(AVG(CASE WHEN pnl_pct < 0 THEN pnl_pct END)), 0), 2) AS profit_factor
FROM trades
WHERE status = 'closed' AND ml_regime IS NOT NULL
GROUP BY ml_regime
ORDER BY total_trades DESC;

-- 6. DAILY_PERFORMANCE — PnL diário
CREATE OR REPLACE VIEW daily_performance AS
SELECT
    date_trunc('day', opened_at) AS day,
    symbol,
    COUNT(*) AS trades,
    SUM(CASE WHEN pnl_pct > 0 THEN 1 ELSE 0 END) AS wins,
    ROUND(100.0 * SUM(CASE WHEN pnl_pct > 0 THEN 1 ELSE 0 END) / COUNT(*), 2) AS win_rate_pct,
    ROUND(SUM(pnl_usd), 2) AS daily_pnl_usd,
    ROUND(AVG(pnl_pct), 3) AS avg_pnl_pct,
    ROUND(MAX(pnl_pct), 3) AS best_trade_pct,
    ROUND(MIN(pnl_pct), 3) AS worst_trade_pct
FROM trades
WHERE status = 'closed'
GROUP BY day, symbol
ORDER BY day DESC, symbol;

-- ═══════════════════════════════════════════════════════════════════════════════
-- COMPRESSION & RETENTION POLICIES
-- ═══════════════════════════════════════════════════════════════════════════════

SELECT add_compression_policy('ohlcv', INTERVAL '7 days', if_not_exists => TRUE);
SELECT add_compression_policy('trades', INTERVAL '30 days', if_not_exists => TRUE);
SELECT add_compression_policy('shadow_trades', INTERVAL '30 days', if_not_exists => TRUE);
SELECT add_compression_policy('microstructure_history', INTERVAL '7 days', if_not_exists => TRUE);
SELECT add_compression_policy('volume_profile_history', INTERVAL '14 days', if_not_exists => TRUE);
SELECT add_compression_policy('correlation_history', INTERVAL '14 days', if_not_exists => TRUE);
SELECT add_compression_policy('deribit_history', INTERVAL '14 days', if_not_exists => TRUE);

SELECT add_retention_policy('news_raw', INTERVAL '90 days', if_not_exists => TRUE);
SELECT add_retention_policy('news_scores', INTERVAL '90 days', if_not_exists => TRUE);

-- ═══════════════════════════════════════════════════════════════════════════════
-- FIM DO SCHEMA
-- ═══════════════════════════════════════════════════════════════════════════════

-- Validação rápida
DO $$
DECLARE
    table_count INT;
    view_count INT;
BEGIN
    SELECT COUNT(*) INTO table_count FROM information_schema.tables
    WHERE table_schema = 'public' AND table_type = 'BASE TABLE';

    SELECT COUNT(*) INTO view_count FROM information_schema.views
    WHERE table_schema = 'public';

    RAISE NOTICE 'Schema criado com sucesso!';
    RAISE NOTICE 'Tabelas: %', table_count;
    RAISE NOTICE 'Views: %', view_count;

    IF table_count < 14 THEN
        RAISE WARNING 'Esperado >= 14 tabelas, encontrado %', table_count;
    END IF;

    IF view_count < 6 THEN
        RAISE WARNING 'Esperado >= 6 views, encontrado %', view_count;
    END IF;
END $$;
