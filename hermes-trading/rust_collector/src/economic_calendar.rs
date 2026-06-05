//! Economic Calendar Oracle — Loop 4h.
//!
//! Fontes:
//!   ForexFactory RSS — https://nfs.faireconomy.media/ff_calendar_thisweek.xml
//!   Datas fixas hardcoded — FOMC, CPI (2ª quarta/mês 13:30 UTC),
//!                           NFP (1ª sexta/mês 13:30 UTC)
//!
//! Calcula:
//!   current_risk_level — "normal" | "elevated" | "high"
//!   events_next_48h    — lista de eventos nas próximas 48h
//!
//! Publica:
//!   hermes:economic_calendar  (Hash, TTL 4h)
//!
//! Regras de risco:
//!   HIGH     — evento de impacto HIGH ≤ 120 min
//!   ELEVATED — evento HIGH ≤ 480 min  OU médio impacto ≤ 60 min
//!   NORMAL   — caso contrário
//!
//! Alerta hermes:alerts quando HIGH evento < 120 min.

use crate::config::AppConfig;
use anyhow::{Context, Result};
use chrono::{Datelike, NaiveDate, Timelike, Utc, Weekday};
use quick_xml::events::Event;
use quick_xml::Reader;
use redis::AsyncCommands;
use serde_json::{json, Value};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::broadcast;
use tracing::{debug, error, info, warn};

const LOOP_INTERVAL_S: u64 = 14_400; // 4h
const HTTP_TIMEOUT_S:  u64 = 15;
const REDIS_TTL:       i64 = 14_500; // 4h + buffer
const HIGH_ALERT_MIN:  i64 = 120;    // alert when HIGH event < 2h away
const HIGH_RISK_MIN:   i64 = 120;
const ELEVATED_RISK_MIN: i64 = 480;  // 8h

const FF_RSS_URL: &str =
    "https://nfs.faireconomy.media/ff_calendar_thisweek.xml";

// ─────────────────────────────────────────────────────────────────────────────
// Economic event representation
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone)]
struct EconEvent {
    name:       String,
    datetime_utc: chrono::DateTime<Utc>,
    impact:     String,  // "High" | "Medium" | "Low"
    source:     String,  // "forexfactory" | "hardcoded"
}

impl EconEvent {
    fn minutes_from_now(&self) -> i64 {
        let now = Utc::now();
        let diff = self.datetime_utc.signed_duration_since(now);
        diff.num_minutes()
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// ForexFactory RSS parser
// ─────────────────────────────────────────────────────────────────────────────

async fn fetch_forex_factory(http: &reqwest::Client) -> Vec<EconEvent> {
    let resp = match http
        .get(FF_RSS_URL)
        .timeout(Duration::from_secs(HTTP_TIMEOUT_S))
        .header("User-Agent", "Mozilla/5.0")
        .send()
        .await
    {
        Ok(r) if r.status().is_success() => r,
        Ok(r) => { warn!(status = %r.status(), "ForexFactory RSS HTTP error"); return vec![]; }
        Err(e) => { warn!(error = %e, "ForexFactory RSS request failed"); return vec![]; }
    };

    let xml = match resp.text().await {
        Ok(t) => t,
        Err(e) => { warn!(error = %e, "ForexFactory RSS text failed"); return vec![]; }
    };

    parse_ff_rss(&xml)
}

fn parse_ff_rss(xml: &str) -> Vec<EconEvent> {
    let mut events = Vec::new();
    let mut reader = Reader::from_str(xml);
    reader.config_mut().trim_text(true);

    let mut current_title  = String::new();
    let mut current_date   = String::new();
    let mut current_impact = String::new();
    let mut in_title       = false;
    let mut in_date        = false;
    let mut in_impact      = false;

    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => match e.name().as_ref() {
                b"title"    => in_title  = true,
                b"date"     => in_date   = true,
                b"impact"   => in_impact = true,
                b"item"     => {
                    // New item — flush previous if complete
                    if !current_title.is_empty() && !current_date.is_empty() {
                        if let Some(ev) = parse_ff_event(
                            &current_title, &current_date, &current_impact,
                        ) {
                            events.push(ev);
                        }
                        current_title.clear();
                        current_date.clear();
                        current_impact.clear();
                    }
                }
                _ => {}
            },
            Ok(Event::Text(e)) => {
                let t = e.unescape().unwrap_or_default().to_string();
                if in_title  { current_title  = t.clone(); }
                if in_date   { current_date   = t.clone(); }
                if in_impact { current_impact = t; }
            }
            Ok(Event::End(e)) => match e.name().as_ref() {
                b"title"  => in_title  = false,
                b"date"   => in_date   = false,
                b"impact" => in_impact = false,
                _ => {}
            },
            Ok(Event::Eof) | Err(_) => break,
            _ => {}
        }
    }

    // Flush last item
    if !current_title.is_empty() && !current_date.is_empty() {
        if let Some(ev) = parse_ff_event(&current_title, &current_date, &current_impact) {
            events.push(ev);
        }
    }

    debug!(count = events.len(), "ForexFactory events parsed");
    events
}

/// Parse a single FF event from its fields. Date format varies; try common patterns.
fn parse_ff_event(title: &str, date_str: &str, impact: &str) -> Option<EconEvent> {
    // Attempt RFC 2822 (used in RSS) and ISO 8601
    let dt = chrono::DateTime::parse_from_rfc2822(date_str)
        .map(|d| d.with_timezone(&Utc))
        .or_else(|_| {
            chrono::DateTime::parse_from_rfc3339(date_str)
                .map(|d| d.with_timezone(&Utc))
        })
        .ok()?;

    let impact_clean = match impact.to_lowercase().as_str() {
        s if s.contains("high")   => "High",
        s if s.contains("medium") => "Medium",
        s if s.contains("low")    => "Low",
        _                          => "Low",
    };

    Some(EconEvent {
        name:         title.to_string(),
        datetime_utc: dt,
        impact:       impact_clean.to_string(),
        source:       "forexfactory".to_string(),
    })
}

// ─────────────────────────────────────────────────────────────────────────────
// Hardcoded recurring events
// ─────────────────────────────────────────────────────────────────────────────

/// Returns events for current + next month that are hardcoded
/// (FOMC dates estimated, CPI 2nd Wed, NFP 1st Fri).
fn hardcoded_events() -> Vec<EconEvent> {
    let now  = Utc::now();
    let mut events = Vec::new();

    // Check current and next 2 months
    for month_offset in 0..=2i32 {
        let year  = now.year();
        let month = now.month() as i32 + month_offset;
        let (y, m) = if month > 12 {
            (year + 1, (month - 12) as u32)
        } else {
            (year, month as u32)
        };

        // CPI — 2nd Wednesday of the month at 13:30 UTC
        if let Some(cpi_dt) = nth_weekday_of_month(y, m, Weekday::Wed, 2) {
            let dt = cpi_dt.and_hms_opt(13, 30, 0).unwrap();
            let dt_utc = chrono::DateTime::<Utc>::from_naive_utc_and_offset(dt, Utc);
            if dt_utc > now - chrono::Duration::hours(1) {
                events.push(EconEvent {
                    name:         "US CPI (Core)".to_string(),
                    datetime_utc: dt_utc,
                    impact:       "High".to_string(),
                    source:       "hardcoded".to_string(),
                });
            }
        }

        // NFP — 1st Friday of the month at 13:30 UTC
        if let Some(nfp_dt) = nth_weekday_of_month(y, m, Weekday::Fri, 1) {
            let dt = nfp_dt.and_hms_opt(13, 30, 0).unwrap();
            let dt_utc = chrono::DateTime::<Utc>::from_naive_utc_and_offset(dt, Utc);
            if dt_utc > now - chrono::Duration::hours(1) {
                events.push(EconEvent {
                    name:         "US NFP (Non-Farm Payrolls)".to_string(),
                    datetime_utc: dt_utc,
                    impact:       "High".to_string(),
                    source:       "hardcoded".to_string(),
                });
            }
        }
    }

    // FOMC — approximate fixed 2025/2026 dates (8 meetings/year)
    // Actual dates from Fed schedule — kept up-to-date here
    let fomc_dates: &[(&str, &str)] = &[
        // 2025
        ("2025-01-29", "19:00"), ("2025-03-19", "18:00"),
        ("2025-05-07", "18:00"), ("2025-06-18", "18:00"),
        ("2025-07-30", "18:00"), ("2025-09-17", "18:00"),
        ("2025-10-29", "18:00"), ("2025-12-17", "19:00"),
        // 2026
        ("2026-01-28", "19:00"), ("2026-03-18", "18:00"),
        ("2026-04-29", "18:00"), ("2026-06-17", "18:00"),
        ("2026-07-29", "18:00"), ("2026-09-16", "18:00"),
        ("2026-10-28", "18:00"), ("2026-12-16", "19:00"),
    ];

    for (date_str, time_str) in fomc_dates {
        let Ok(nd) = NaiveDate::parse_from_str(date_str, "%Y-%m-%d") else { continue };
        let parts: Vec<u32> = time_str.split(':').map(|p| p.parse().unwrap_or(0)).collect();
        let (h, min) = (parts.get(0).copied().unwrap_or(0), parts.get(1).copied().unwrap_or(0));
        let Some(ndt) = nd.and_hms_opt(h, min, 0) else { continue };
        let dt_utc = chrono::DateTime::<Utc>::from_naive_utc_and_offset(ndt, Utc);
        if dt_utc > now - chrono::Duration::hours(1) {
            events.push(EconEvent {
                name:         "FOMC Rate Decision".to_string(),
                datetime_utc: dt_utc,
                impact:       "High".to_string(),
                source:       "hardcoded".to_string(),
            });
        }
    }

    events
}

/// Returns the Nth occurrence of a given weekday in a given month/year.
fn nth_weekday_of_month(year: i32, month: u32, weekday: Weekday, n: u32) -> Option<NaiveDate> {
    let first = NaiveDate::from_ymd_opt(year, month, 1)?;
    let first_wd = first.weekday();
    // Days until target weekday from the 1st
    let days_ahead = (weekday.num_days_from_monday() as i32
        - first_wd.num_days_from_monday() as i32)
        .rem_euclid(7) as u32;
    let first_occurrence = first + chrono::Duration::days(days_ahead as i64);
    // nth occurrence = first + (n-1)*7 days
    let target = first_occurrence + chrono::Duration::days(((n - 1) * 7) as i64);
    if target.month() == month { Some(target) } else { None }
}

// ─────────────────────────────────────────────────────────────────────────────
// Risk classification
// ─────────────────────────────────────────────────────────────────────────────

fn classify_risk(events: &[EconEvent]) -> &'static str {
    for ev in events {
        let mins = ev.minutes_from_now();
        if mins < 0 { continue; } // past events
        if ev.impact == "High" && mins <= HIGH_RISK_MIN {
            return "high";
        }
    }
    for ev in events {
        let mins = ev.minutes_from_now();
        if mins < 0 { continue; }
        if ev.impact == "High"   && mins <= ELEVATED_RISK_MIN { return "elevated"; }
        if ev.impact == "Medium" && mins <= 60               { return "elevated"; }
    }
    "normal"
}

// ─────────────────────────────────────────────────────────────────────────────
// Helpers
// ─────────────────────────────────────────────────────────────────────────────

fn now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as i64
}

async fn get_redis(url: &str) -> Result<redis::aio::MultiplexedConnection> {
    redis::Client::open(url)?.get_multiplexed_tokio_connection().await.context("Redis")
}

// ─────────────────────────────────────────────────────────────────────────────
// Main run loop
// ─────────────────────────────────────────────────────────────────────────────

pub async fn run(cfg: AppConfig, tx: broadcast::Sender<Value>) -> Result<()> {
    info!("economic_calendar starting — loop {}s", LOOP_INTERVAL_S);

    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(HTTP_TIMEOUT_S))
        .user_agent("Mozilla/5.0 hermes-collector/0.1")
        .build()?;

    let mut conn = get_redis(&cfg.general.redis_url).await?;
    let mut interval = tokio::time::interval(Duration::from_secs(LOOP_INTERVAL_S));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        interval.tick().await;

        // Collect events from all sources
        let mut events: Vec<EconEvent> = Vec::new();

        // ForexFactory RSS
        let ff_events = fetch_forex_factory(&http).await;
        events.extend(ff_events);

        // Hardcoded events
        events.extend(hardcoded_events());

        // Keep only events in the next 48h
        let now = Utc::now();
        let cutoff = now + chrono::Duration::hours(48);
        events.retain(|e| e.datetime_utc >= now && e.datetime_utc <= cutoff);

        // Sort by time
        events.sort_by_key(|e| e.datetime_utc);

        let risk_level = classify_risk(&events);

        // Serialize events for Redis
        let events_json: Vec<Value> = events.iter().map(|e| json!({
            "name":         e.name,
            "datetime_utc": e.datetime_utc.to_rfc3339(),
            "impact":       e.impact,
            "minutes_away": e.minutes_from_now(),
            "source":       e.source,
        })).collect();

        let ts_ms = now_ms();
        let key   = "hermes:economic_calendar";

        let _: Result<(), _> = conn.hset_multiple(key, &[
            ("current_risk_level", risk_level.to_string()),
            ("events_next_48h",    serde_json::to_string(&events_json).unwrap_or_default()),
            ("event_count",        events.len().to_string()),
            ("updated_at_ms",      ts_ms.to_string()),
        ]).await;
        let _: Result<i64, _> = conn.expire::<_, i64>(key, REDIS_TTL).await;

        // Broadcast
        let event_out = json!({
            "event_type":          "economic_calendar_update",
            "current_risk_level":  risk_level,
            "events_next_48h":     events_json,
            "event_count":         events.len(),
        });
        let _ = tx.send(event_out);

        info!(
            risk_level, event_count = events.len(),
            "Economic calendar updated"
        );

        // ── Alert: HIGH event < 120 min ──────────────────────────────────
        for ev in &events {
            let mins = ev.minutes_from_now();
            if ev.impact == "High" && mins >= 0 && mins <= HIGH_ALERT_MIN {
                let alert = json!({
                    "alert_type":   "ECONOMIC_EVENT_UPCOMING",
                    "event_name":   ev.name,
                    "impact":       ev.impact,
                    "minutes_away": mins,
                    "datetime_utc": ev.datetime_utc.to_rfc3339(),
                    "severity":     "high",
                    "ts_ms":        ts_ms,
                });
                let _: Result<(), _> = conn.xadd_maxlen(
                    "hermes:alerts",
                    redis::streams::StreamMaxlen::Approx(500),
                    "*",
                    &[("data", alert.to_string())],
                ).await;
                warn!(
                    event = %ev.name, mins_away = mins,
                    "ECONOMIC_EVENT_UPCOMING alert published"
                );
            }
        }
    }
}
