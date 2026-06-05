//! Binance Futures WebSocket streams.
//!
//! Per-symbol streams:
//!   {sym}@kline_1m       → OHLCV 1M (accumulated into 5M/15M/1H/4H/1D)
//!   {sym}@aggTrade       → Aggressive trades → VPIN + Aggressor calc
//!   {sym}@depth20@100ms  → L2 order book → Book Delta + Whale walls

use crate::config::AppConfig;
use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::broadcast;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{debug, error, info, warn};

// ── Backoff constants ─────────────────────────────────────────────────────────
const BACKOFF_STEPS: [u64; 7] = [5, 10, 20, 40, 80, 160, 300]; // seconds

// ── Whale wall threshold (USD) ────────────────────────────────────────────────
const WHALE_WALL_USD: f64 = 500_000.0;

// ── Timeframe accumulator windows (number of 1M candles) ─────────────────────
const TF_5M:  u32 = 5;
const TF_15M: u32 = 15;
const TF_1H:  u32 = 60;
const TF_4H:  u32 = 240;
const TF_1D:  u32 = 1440;

// ─────────────────────────────────────────────────────────────────────────────
// Raw Binance message shapes
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
struct CombinedStream {
    stream: String,
    data: Value,
}

#[derive(Debug, Deserialize)]
struct KlineData {
    #[serde(rename = "k")]
    k: KlineInner,
}

#[derive(Debug, Deserialize)]
struct KlineInner {
    #[serde(rename = "t")]  ts_open_ms: i64,
    #[serde(rename = "T")]  ts_close_ms: i64,
    #[serde(rename = "s")]  symbol: String,
    #[serde(rename = "o")]  open: String,
    #[serde(rename = "h")]  high: String,
    #[serde(rename = "l")]  low: String,
    #[serde(rename = "c")]  close: String,
    #[serde(rename = "v")]  volume: String,
    #[serde(rename = "x")]  is_closed: bool,
}

#[derive(Debug, Deserialize)]
struct AggTrade {
    #[serde(rename = "s")]  symbol: String,
    #[serde(rename = "p")]  price: String,
    #[serde(rename = "q")]  qty: String,
    #[serde(rename = "T")]  ts_ms: i64,
    #[serde(rename = "m")]  is_buyer_maker: bool,
}

#[derive(Debug, Deserialize)]
struct DepthUpdate {
    #[serde(rename = "s")]  symbol: String,
    #[serde(rename = "b")]  bids: Vec<[String; 2]>,
    #[serde(rename = "a")]  asks: Vec<[String; 2]>,
    #[serde(rename = "T")]  ts_ms: Option<i64>,
}

// ─────────────────────────────────────────────────────────────────────────────
// Candle accumulator for higher timeframes
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Default, Clone)]
struct Accumulator {
    open:   Option<f64>,
    high:   f64,
    low:    f64,
    close:  f64,
    volume: f64,
    count:  u32,
    ts_open_ms: i64,
}

impl Accumulator {
    fn push(&mut self, k: &KlineInner) {
        let o: f64 = k.open.parse().unwrap_or(0.0);
        let h: f64 = k.high.parse().unwrap_or(0.0);
        let l: f64 = k.low.parse().unwrap_or(0.0);
        let c: f64 = k.close.parse().unwrap_or(0.0);
        let v: f64 = k.volume.parse().unwrap_or(0.0);

        if self.open.is_none() {
            self.open       = Some(o);
            self.ts_open_ms = k.ts_open_ms;
        }
        self.high   = self.high.max(h);
        self.low    = if self.low == 0.0 { l } else { self.low.min(l) };
        self.close  = c;
        self.volume += v;
        self.count  += 1;
    }

    fn is_complete(&self, window: u32) -> bool {
        self.count >= window
    }

    fn to_ohlcv(&self, symbol: &str, timeframe: &str) -> Value {
        json!({
            "event_type": "new_candle",
            "symbol":     symbol,
            "timeframe":  timeframe,
            "ts_open_ms": self.ts_open_ms,
            "open":       self.open.unwrap_or(0.0),
            "high":       self.high,
            "low":        self.low,
            "close":      self.close,
            "volume":     self.volume,
        })
    }

    fn reset(&mut self) {
        *self = Accumulator::default();
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Per-symbol state
// ─────────────────────────────────────────────────────────────────────────────

struct SymbolState {
    acc_5m:  Accumulator,
    acc_15m: Accumulator,
    acc_1h:  Accumulator,
    acc_4h:  Accumulator,
    acc_1d:  Accumulator,
}

impl SymbolState {
    fn new() -> Self {
        Self {
            acc_5m:  Accumulator::default(),
            acc_15m: Accumulator::default(),
            acc_1h:  Accumulator::default(),
            acc_4h:  Accumulator::default(),
            acc_1d:  Accumulator::default(),
        }
    }

    fn push_1m(&mut self, k: &KlineInner) -> Vec<Value> {
        let sym = &k.symbol;
        let mut out = Vec::new();

        self.acc_5m.push(k);
        self.acc_15m.push(k);
        self.acc_1h.push(k);
        self.acc_4h.push(k);
        self.acc_1d.push(k);

        // Emit accumulated candles when window is complete
        if self.acc_5m.is_complete(TF_5M) {
            out.push(self.acc_5m.to_ohlcv(sym, "5m"));
            self.acc_5m.reset();
        }
        if self.acc_15m.is_complete(TF_15M) {
            out.push(self.acc_15m.to_ohlcv(sym, "15m"));
            self.acc_15m.reset();
        }
        if self.acc_1h.is_complete(TF_1H) {
            out.push(self.acc_1h.to_ohlcv(sym, "1h"));
            self.acc_1h.reset();
        }
        if self.acc_4h.is_complete(TF_4H) {
            out.push(self.acc_4h.to_ohlcv(sym, "4h"));
            self.acc_4h.reset();
        }
        if self.acc_1d.is_complete(TF_1D) {
            out.push(self.acc_1d.to_ohlcv(sym, "1d"));
            self.acc_1d.reset();
        }

        out
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Main run loop
// ─────────────────────────────────────────────────────────────────────────────

pub async fn run(cfg: AppConfig, tx: broadcast::Sender<Value>) -> Result<()> {
    let symbols: Vec<String> = cfg.general.symbols
        .iter()
        .map(|s| s.to_lowercase())
        .collect();

    // Build combined stream URL
    // wss://fstream.binance.com/stream?streams=btcusdt@kline_1m/btcusdt@aggTrade/...
    let streams: Vec<String> = symbols.iter().flat_map(|s| {
        vec![
            format!("{}@kline_1m", s),
            format!("{}@aggTrade", s),
            format!("{}@depth20@100ms", s),
        ]
    }).collect();

    let base_url  = &cfg.websocket.binance_ws;
    let stream_path = streams.join("/");
    let url = format!("{}?streams={}", base_url, stream_path);

    let mut backoff_idx  = 0usize;
    let mut sym_state: HashMap<String, SymbolState> = symbols
        .iter()
        .map(|s| (s.clone(), SymbolState::new()))
        .collect();

    info!(url = %url, "Binance WS connecting");

    loop {
        match connect_async(&url).await {
            Ok((ws_stream, _)) => {
                info!("Binance WS connected");
                backoff_idx = 0; // reset on success

                let (_sink, mut source) = ws_stream.split();

                while let Some(msg_res) = source.next().await {
                    match msg_res {
                        Ok(Message::Text(text)) => {
                            if let Ok(combined) = serde_json::from_str::<CombinedStream>(&text) {
                                process_message(&combined, &mut sym_state, &tx);
                            }
                        }
                        Ok(Message::Ping(data)) => {
                            debug!("Binance WS ping received");
                            // tungstenite auto-responds to pings
                            let _ = data;
                        }
                        Ok(Message::Close(f)) => {
                            warn!(frame = ?f, "Binance WS close frame received");
                            break;
                        }
                        Err(e) => {
                            error!(error = %e, "Binance WS message error");
                            break;
                        }
                        _ => {}
                    }
                }

                warn!("Binance WS disconnected — will reconnect");
            }
            Err(e) => {
                error!(error = %e, "Binance WS connection failed");
            }
        }

        // Exponential backoff
        let delay = BACKOFF_STEPS[backoff_idx];
        warn!(delay_s = delay, "Binance WS reconnecting after backoff");
        tokio::time::sleep(Duration::from_secs(delay)).await;
        if backoff_idx < BACKOFF_STEPS.len() - 1 {
            backoff_idx += 1;
        }
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Message dispatcher
// ─────────────────────────────────────────────────────────────────────────────

fn process_message(
    msg: &CombinedStream,
    sym_state: &mut HashMap<String, SymbolState>,
    tx: &broadcast::Sender<Value>,
) {
    let stream = &msg.stream;

    if stream.contains("@kline_1m") {
        handle_kline(&msg.data, sym_state, tx);
    } else if stream.contains("@aggTrade") {
        handle_agg_trade(&msg.data, tx);
    } else if stream.contains("@depth20") {
        handle_depth(&msg.data, tx);
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// kline_1m handler
// ─────────────────────────────────────────────────────────────────────────────

fn handle_kline(
    data: &Value,
    sym_state: &mut HashMap<String, SymbolState>,
    tx: &broadcast::Sender<Value>,
) {
    let kd: KlineData = match serde_json::from_value(data.clone()) {
        Ok(v) => v,
        Err(e) => {
            warn!(error = %e, "Failed to parse kline");
            return;
        }
    };

    let k = &kd.k;
    let sym_key = k.symbol.to_lowercase();

    // Always broadcast the raw 1M candle (closed only)
    if k.is_closed {
        let candle_1m = json!({
            "event_type": "new_candle",
            "symbol":     &k.symbol,
            "timeframe":  "1m",
            "ts_open_ms": k.ts_open_ms,
            "open":       k.open.parse::<f64>().unwrap_or(0.0),
            "high":       k.high.parse::<f64>().unwrap_or(0.0),
            "low":        k.low.parse::<f64>().unwrap_or(0.0),
            "close":      k.close.parse::<f64>().unwrap_or(0.0),
            "volume":     k.volume.parse::<f64>().unwrap_or(0.0),
        });
        let _ = tx.send(candle_1m);

        // Accumulate for higher timeframes
        if let Some(state) = sym_state.get_mut(&sym_key) {
            let higher_tf_candles = state.push_1m(k);
            for candle in higher_tf_candles {
                debug!(symbol = %k.symbol, timeframe = candle["timeframe"].as_str().unwrap_or("?"), "Emitting accumulated candle");
                let _ = tx.send(candle);
            }
        }
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// aggTrade handler → feeds VPIN + Aggressor
// ─────────────────────────────────────────────────────────────────────────────

fn handle_agg_trade(data: &Value, tx: &broadcast::Sender<Value>) {
    let trade: AggTrade = match serde_json::from_value(data.clone()) {
        Ok(v) => v,
        Err(e) => {
            warn!(error = %e, "Failed to parse aggTrade");
            return;
        }
    };

    let price: f64 = trade.price.parse().unwrap_or(0.0);
    let qty:   f64 = trade.qty.parse().unwrap_or(0.0);
    let qty_usd    = price * qty;

    // Broadcast event for VPIN and Aggressor calculators
    let event = json!({
        "event_type":     "agg_trade",
        "symbol":         trade.symbol,
        "price":          price,
        "qty":            qty,
        "qty_usd":        qty_usd,
        "is_buyer_maker": trade.is_buyer_maker,
        "ts_ms":          trade.ts_ms,
    });
    let _ = tx.send(event);
}

// ─────────────────────────────────────────────────────────────────────────────
// depth20@100ms handler → Book Delta + Whale walls
// ─────────────────────────────────────────────────────────────────────────────

fn handle_depth(data: &Value, tx: &broadcast::Sender<Value>) {
    let depth: DepthUpdate = match serde_json::from_value(data.clone()) {
        Ok(v) => v,
        Err(e) => {
            warn!(error = %e, "Failed to parse depth20");
            return;
        }
    };

    let ts_ms = depth.ts_ms.unwrap_or_else(|| {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64
    });

    // Aggregate bid / ask volumes
    let bid_vol: f64 = depth.bids.iter()
        .map(|[p, q]| {
            let price: f64 = p.parse().unwrap_or(0.0);
            let qty:   f64 = q.parse().unwrap_or(0.0);
            price * qty
        })
        .sum();

    let ask_vol: f64 = depth.asks.iter()
        .map(|[p, q]| {
            let price: f64 = p.parse().unwrap_or(0.0);
            let qty:   f64 = q.parse().unwrap_or(0.0);
            price * qty
        })
        .sum();

    // Detect clustered whale walls (orders spread across close price ticks within 0.1%)
    // Bids are sorted descending by price, asks are sorted ascending by price
    let mut whale_bid_wall = 0.0;
    if !depth.bids.is_empty() {
        let best_bid: f64 = depth.bids[0][0].parse().unwrap_or(0.0);
        let bid_cluster_vol: f64 = depth.bids.iter()
            .map(|[p, q]| {
                let price: f64 = p.parse().unwrap_or(0.0);
                let qty:   f64 = q.parse().unwrap_or(0.0);
                if best_bid > 0.0 && (best_bid - price) / best_bid <= 0.001 { // 0.1% band
                    price * qty
                } else {
                    0.0
                }
            })
            .sum();
        whale_bid_wall = bid_cluster_vol;
    }

    let mut whale_ask_wall = 0.0;
    if !depth.asks.is_empty() {
        let best_ask: f64 = depth.asks[0][0].parse().unwrap_or(0.0);
        let ask_cluster_vol: f64 = depth.asks.iter()
            .map(|[p, q]| {
                let price: f64 = p.parse().unwrap_or(0.0);
                let qty:   f64 = q.parse().unwrap_or(0.0);
                if best_ask > 0.0 && (price - best_ask) / best_ask <= 0.001 { // 0.1% band
                    price * qty
                } else {
                    0.0
                }
            })
            .sum();
        whale_ask_wall = ask_cluster_vol;
    }

    let event = json!({
        "event_type":      "book_snapshot",
        "symbol":          depth.symbol,
        "ts_ms":           ts_ms,
        "bid_vol_usd":     bid_vol,
        "ask_vol_usd":     ask_vol,
        "whale_bid_wall":  if whale_bid_wall > WHALE_WALL_USD { whale_bid_wall } else { 0.0 },
        "whale_ask_wall":  if whale_ask_wall > WHALE_WALL_USD { whale_ask_wall } else { 0.0 },
    });
    let _ = tx.send(event);
}
