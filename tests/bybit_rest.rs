#![cfg(all(feature = "test-transport", not(feature = "production-transport")))]

use fccli::{
    clock::ManualClock,
    error::ProviderError,
    model::{
        HistoryRequest, Instrument, InstrumentSpec, Market, MonoInstant, ProviderId, RateGateState,
        Timeframe,
    },
    provider::bybit::{BybitProvider, BybitTestConfig},
};
use serde_json::json;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path, query_param},
};

const NOW_MS: i64 = 1_800_000_000_000;

fn provider(server: &MockServer) -> BybitProvider {
    let mut config = BybitTestConfig::loopback(server.uri());
    config.now_ms = Some(NOW_MS);
    BybitProvider::new_test_with_config_and_clock(
        config,
        Arc::new(ManualClock::new(MonoInstant::ZERO)),
    )
    .unwrap()
}
fn instrument(market: Market, quote: &str, symbol: &str) -> Instrument {
    Instrument::new(
        ProviderId::new("bybit").unwrap(),
        market,
        "BTC",
        quote,
        symbol,
    )
    .unwrap()
}
fn envelope(category: &str, symbol: &str, rows: serde_json::Value) -> String {
    json!({"retCode":0,"retMsg":"OK","result":{"category":category,"symbol":symbol,"list":rows},"retExtInfo":{},"time":NOW_MS}).to_string()
}
fn row(open: i64) -> serde_json::Value {
    json!([open.to_string(), "10", "12", "9", "11", "5", "55"])
}

#[tokio::test]
async fn latest_older_and_forward_bounded_gap_use_exact_v5_queries() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v5/market/kline"))
        .and(query_param("category", "spot"))
        .and(query_param("symbol", "BTCUSDT"))
        .and(query_param("interval", "1"))
        .and(query_param("limit", "2"))
        .respond_with(
            ResponseTemplate::new(200).set_body_string(include_str!("fixtures/bybit_klines.json")),
        )
        .expect(1)
        .mount(&server)
        .await;
    let candles = provider(&server)
        .history(
            &instrument(Market::Spot, "USDT", "BTCUSDT"),
            Timeframe::Minute1,
            HistoryRequest::latest(2).unwrap(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(
        candles
            .iter()
            .map(|candle| candle.open_time())
            .collect::<Vec<_>>(),
        [1_700_000_040_000, 1_700_000_100_000]
    );

    let server = MockServer::start().await;
    Mock::given(path("/v5/market/kline"))
        .and(query_param("end", "1700000039999"))
        .respond_with(ResponseTemplate::new(200).set_body_string(envelope(
            "spot",
            "BTCUSDT",
            json!([row(1_699_999_980_000)]),
        )))
        .expect(1)
        .mount(&server)
        .await;
    provider(&server)
        .history(
            &instrument(Market::Spot, "USDT", "BTCUSDT"),
            Timeframe::Minute1,
            HistoryRequest::older(1_700_000_040_000, 3).unwrap(),
            CancellationToken::new(),
        )
        .await
        .unwrap();

    let server = MockServer::start().await;
    Mock::given(path("/v5/market/kline"))
        .and(query_param("start", "1700000040000"))
        .and(query_param("end", "1700000160000"))
        .respond_with(ResponseTemplate::new(200).set_body_string(envelope(
            "linear",
            "BTCUSDT",
            json!([
                row(1_700_000_160_000),
                row(1_700_000_100_000),
                row(1_700_000_040_000)
            ]),
        )))
        .expect(1)
        .mount(&server)
        .await;
    provider(&server)
        .history(
            &instrument(Market::Perpetual, "USDT", "BTCUSDT"),
            Timeframe::Minute1,
            HistoryRequest::gap(1_700_000_040_000, NOW_MS, 3).unwrap(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
}

#[test]
fn canonicalization_covers_spot_usdt_and_usdc_linear_symbols() {
    let provider = BybitProvider::new_test(
        "http://127.0.0.1:1",
        Arc::new(ManualClock::new(MonoInstant::ZERO)),
    )
    .unwrap();
    for (market, quote, expected) in [
        (Market::Spot, "USDT", "BTCUSDT"),
        (Market::Perpetual, "USDT", "BTCUSDT"),
        (Market::Perpetual, "USDC", "BTCPERP"),
    ] {
        let spec = InstrumentSpec::new_with_market(
            ProviderId::new("bybit").unwrap(),
            market,
            "BTC",
            Some(quote),
        )
        .unwrap();
        assert_eq!(
            provider.canonicalize(&spec).unwrap().provider_symbol(),
            expected
        );
    }
}

#[tokio::test]
async fn unsupported_intervals_fail_before_io() {
    let provider = BybitProvider::new_test(
        "http://127.0.0.1:1",
        Arc::new(ManualClock::new(MonoInstant::ZERO)),
    )
    .unwrap();
    for timeframe in [Timeframe::Second1, Timeframe::Hour8, Timeframe::Day3] {
        assert!(
            provider
                .history(
                    &instrument(Market::Spot, "USDT", "BTCUSDT"),
                    timeframe,
                    HistoryRequest::latest(1).unwrap(),
                    CancellationToken::new()
                )
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn empty_result_errors_preserve_codes_and_rate_gate() {
    let server = MockServer::start().await;
    Mock::given(path("/v5/market/kline"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "retCode": 10029,
            "retMsg": "invalid symbol",
            "result": {},
            "retExtInfo": {},
            "time": NOW_MS
        })))
        .mount(&server)
        .await;
    let error = provider(&server)
        .history(
            &instrument(Market::Spot, "USDT", "BTCUSDT"),
            Timeframe::Minute1,
            HistoryRequest::latest(1).unwrap(),
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        ProviderError::InvalidSymbol { code: 10029, .. }
    ));

    let server = MockServer::start().await;
    Mock::given(path("/v5/market/kline"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "retCode": 10006,
            "retMsg": "Too many visits!",
            "result": {},
            "retExtInfo": {},
            "time": NOW_MS
        })))
        .mount(&server)
        .await;
    let provider = provider(&server);
    let error = provider
        .history(
            &instrument(Market::Spot, "USDT", "BTCUSDT"),
            Timeframe::Minute1,
            HistoryRequest::latest(1).unwrap(),
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        ProviderError::RateLimited { status: 200, .. }
    ));
    assert!(matches!(
        provider.rate_gate().current(),
        Ok(RateGateState::TimedUntil(_))
    ));
}
