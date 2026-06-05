//! gRPC Server — expõe CollectorData service para ML Engine e Executor.
//!
//! RPCs implementados:
//!   GetMicrostructure(MicroRequest)  → MicroResponse   — lê hermes:microstructure:{sym}
//!   GetOracleSnapshot(OracleRequest) → OracleSnapshot  — lê hermes:oracle_snapshot + session_state
//!   GetLatestOHLCV(OHLCVRequest)     → OHLCVResponse   — lê hermes:ohlcv:{sym}:{tf} (stream Redis)
//!   StreamTicks(TickRequest)         → stream Tick      — stub (retorna stream vazio)
//!
//! Escuta em 0.0.0.0:{cfg.general.grpc_port} (padrão 50051).

use crate::config::AppConfig as Config;
use anyhow::Result;
use redis::AsyncCommands;
use serde_json::Value;
use std::net::SocketAddr;
use std::pin::Pin;
use tokio::sync::broadcast;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{transport::Server, Request, Response, Status};
use tracing::{info, warn};

// ─────────────────────────────────────────────────────────────────────────────
// Generated protobuf code (tonic_build via build.rs)
// ─────────────────────────────────────────────────────────────────────────────

pub mod collector {
    tonic::include_proto!("collector");
}

use collector::{
    collector_data_server::{CollectorData, CollectorDataServer},
    Candle, MicroRequest, MicroResponse, OhlcvRequest, OhlcvResponse, OracleRequest,
    OracleSnapshot, Tick, TickRequest,
};

// ─────────────────────────────────────────────────────────────────────────────
// Service implementation
// ─────────────────────────────────────────────────────────────────────────────

struct CollectorService {
    conn: redis::aio::MultiplexedConnection,
}

impl CollectorService {
    async fn new(redis_url: String) -> Result<Self> {
        let conn = redis::Client::open(redis_url.as_str())?
            .get_multiplexed_tokio_connection()
            .await?;
        Ok(Self { conn })
    }

    fn get_conn(&self) -> redis::aio::MultiplexedConnection {
        self.conn.clone()
    }
}

// Helper: extract f64 field from hgetall result
fn hget_f64(fields: &[(String, String)], name: &str, default: f64) -> f64 {
    fields
        .iter()
        .find(|(k, _)| k == name)
        .and_then(|(_, v)| v.parse().ok())
        .unwrap_or(default)
}

fn hget_str(fields: &[(String, String)], name: &str, default: &str) -> String {
    fields
        .iter()
        .find(|(k, _)| k == name)
        .map(|(_, v)| v.clone())
        .unwrap_or_else(|| default.to_string())
}

// ─────────────────────────────────────────────────────────────────────────────
// Trait implementation
// ─────────────────────────────────────────────────────────────────────────────

#[tonic::async_trait]
impl CollectorData for CollectorService {
    // ── GetMicrostructure ──────────────────────────────────────────────────
    async fn get_microstructure(
        &self,
        request: Request<MicroRequest>,
    ) -> std::result::Result<Response<MicroResponse>, Status> {
        let sym = request.into_inner().symbol.to_lowercase();
        let key = format!("hermes:microstructure:{}", sym);
        let mut conn = self.get_conn();

        let fields: Vec<(String, String)> = conn
            .hgetall::<_, Vec<(String, String)>>(&key)
            .await
            .unwrap_or_default();

        Ok(Response::new(MicroResponse {
            symbol:                   sym,
            vpin:                     hget_f64(&fields, "vpin", 0.5),
            buy_sell_aggressor_ratio: hget_f64(&fields, "buy_sell_aggressor_ratio", 0.5),
            book_delta_velocity:      hget_f64(&fields, "book_delta_velocity", 0.0),
            absorption_score:         hget_f64(&fields, "absorption_score", 0.0),
            micro_slope:              hget_f64(&fields, "micro_slope", 0.0),
            movement_energy:          hget_f64(&fields, "movement_energy", 0.5),
            updated_at_ms:            hget_f64(&fields, "updated_at_ms", 0.0) as i64,
        }))
    }

    // ── GetOracleSnapshot ──────────────────────────────────────────────────
    async fn get_oracle_snapshot(
        &self,
        request: Request<OracleRequest>,
    ) -> std::result::Result<Response<OracleSnapshot>, Status> {
        let sym = request.into_inner().symbol.to_lowercase();
        let mut conn = self.get_conn();

        let oracle_f: Vec<(String, String)> = conn
            .hgetall::<_, Vec<(String, String)>>("hermes:oracle_snapshot")
            .await
            .unwrap_or_default();

        let sess_f: Vec<(String, String)> = conn
            .hgetall::<_, Vec<(String, String)>>("hermes:session_state")
            .await
            .unwrap_or_default();

        // Prices: try sym-specific key first, fall back to generic
        let bybit_price = {
            let k = format!("{}_bybit_price", sym);
            hget_f64(&oracle_f, &k, hget_f64(&oracle_f, "bybit_price", 0.0))
        };
        let pyth_price = {
            let k = format!("{}_pyth_price", sym);
            hget_f64(&oracle_f, &k, hget_f64(&oracle_f, "pyth_price", 0.0))
        };
        let chainlink_price = {
            let k = format!("{}_chainlink_price", sym);
            hget_f64(&oracle_f, &k, hget_f64(&oracle_f, "chainlink_price", 0.0))
        };

        let pyth_dev     = hget_f64(&oracle_f, &format!("{}_pyth_deviation_pct", sym), 0.0);
        let cl_dev       = hget_f64(&oracle_f, &format!("{}_chainlink_deviation_pct", sym), 0.0);
        let cl_gradient  = hget_f64(&oracle_f, &format!("{}_gradient_10m", sym), 0.0);
        let conflict     = hget_f64(&oracle_f, &format!("{}_conflict_score", sym), 0.0);

        // Dynamically evaluate oracle safety based on explicit safety flag AND deviation thresholds (1.0%)
        let oracle_safe  = hget_str(&oracle_f, &format!("{}_oracle_safe", sym), "true") == "true"
            && pyth_dev.abs() <= 1.0
            && cl_dev.abs() <= 1.0;
        let pause_active = hget_str(&sess_f,   "pause_active", "false") == "true";
        let next_reset: i32 = sess_f.iter()
            .find(|(k, _)| k == "next_funding_reset_min")
            .and_then(|(_, v)| v.parse().ok())
            .unwrap_or(999);

        Ok(Response::new(OracleSnapshot {
            bybit_price,
            pyth_price,
            chainlink_price,
            pyth_deviation_pct:         pyth_dev,
            chainlink_deviation_pct:    cl_dev,
            chainlink_dev_gradient_10m: cl_gradient,
            price_oracle_safe:          oracle_safe,
            conflict_score:             conflict,
            next_funding_reset_min:     next_reset,
            funding_timing_risk:        hget_str(&sess_f, "funding_risk", "low"),
            session_state:              hget_str(&sess_f, "session_state", "unknown"),
            pause_window_active:        pause_active,
            updated_at_ms:              hget_f64(&sess_f, "updated_at_ms", 0.0) as i64,
        }))
    }

    // ── GetLatestOHLCV ─────────────────────────────────────────────────────
    async fn get_latest_ohlcv(
        &self,
        request: Request<OhlcvRequest>,
    ) -> std::result::Result<Response<OhlcvResponse>, Status> {
        let req   = request.into_inner();
        let sym   = req.symbol.to_lowercase();
        let tf    = req.timeframe.to_lowercase();

        let mut conn = self.get_conn();

        // Read from the hash published by binance.rs: hermes:ohlcv:{sym}
        // Fields: last_{tf}_open, last_{tf}_high, last_{tf}_low, last_{tf}_close,
        //         last_{tf}_volume, last_{tf}_ts_ms
        let hash_key = format!("hermes:ohlcv:{}", sym);
        let hash_f: Vec<(String, String)> = conn
            .hgetall::<_, Vec<(String, String)>>(&hash_key)
            .await
            .unwrap_or_default();

        let mut candles: Vec<Candle> = Vec::new();

        if !hash_f.is_empty() {
            let prefix = format!("last_{}_", tf);
            let get_hf = |name: &str| -> f64 {
                hget_f64(&hash_f, &format!("{}{}", prefix, name), 0.0)
            };
            let ts_ms = hget_f64(&hash_f, &format!("{}ts_ms", prefix), 0.0) as i64;
            if ts_ms > 0 {
                candles.push(Candle {
                    timestamp_ms: ts_ms,
                    open:         get_hf("open"),
                    high:         get_hf("high"),
                    low:          get_hf("low"),
                    close:        get_hf("close"),
                    volume:       get_hf("volume"),
                });
            }
        }

        Ok(Response::new(OhlcvResponse {
            symbol:    req.symbol,
            timeframe: req.timeframe,
            candles,
        }))
    }

    // ── StreamTicks ────────────────────────────────────────────────────────
    type StreamTicksStream = Pin<Box<dyn tokio_stream::Stream<Item = std::result::Result<Tick, Status>> + Send + 'static>>;

    async fn stream_ticks(
        &self,
        request: Request<TickRequest>,
    ) -> std::result::Result<Response<Self::StreamTicksStream>, Status> {
        let sym = request.into_inner().symbol;
        warn!(symbol = %sym, "StreamTicks: forwarding from broadcast channel");

        // Return an empty stream — real-time ticks consumed by microstructure modules
        // A full implementation would subscribe to the broadcast channel here
        let (tx, rx) = tokio::sync::mpsc::channel::<std::result::Result<Tick, Status>>(16);
        drop(tx); // close immediately → empty stream
        let stream = ReceiverStream::new(rx);
        Ok(Response::new(Box::pin(stream) as Self::StreamTicksStream))
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Main entry point
// ─────────────────────────────────────────────────────────────────────────────

pub async fn serve(cfg: Config, mut _rx: broadcast::Receiver<Value>) -> Result<()> {
    let port = cfg.general.grpc_port;
    let addr: SocketAddr = format!("0.0.0.0:{}", port).parse()?;

    info!(port, "gRPC server starting on {}", addr);

    let svc = CollectorService::new(cfg.general.redis_url.clone()).await?;

    Server::builder()
        .add_service(CollectorDataServer::new(svc))
        .serve(addr)
        .await
        .map_err(|e| anyhow::anyhow!(e))
}
