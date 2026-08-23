#![cfg(all(feature = "test-transport", not(feature = "production-transport")))]

use fccli::{
    clock::ManualClock,
    model::{
        HistoryRequest, Instrument, InstrumentSpec, Market, MonoInstant, ProviderId, Timeframe,
    },
    provider::bitget::{BitgetProvider, BitgetTestConfig},
};
use serde_json::json;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{path, query_param},
};

const NOW_MS: i64 = 1_800_000_000_000;

fn provider(server: &MockServer) -> BitgetProvider {
    let mut config = BitgetTestConfig::loopback(server.uri());
    config.now_ms = Some(NOW_MS);
    BitgetProvider::new_test_with_config_and_clock(
        config,
        Arc::new(ManualClock::new(MonoInstant::ZERO)),
    )
    .unwrap()
}

fn instrument(market: Market, quote: &str) -> Instrument {
    Instrument::new(
        ProviderId::new("bitget").unwrap(),
        market,
        "BTC",
        quote,
        format!("BTC{quote}"),
    )
    .unwrap()
}

#[tokio::test]
async fn spot_latest_and_mix_history_use_exact_classic_v2_fields() {
    let server = MockServer::start().await;
    Mock::given(path("/api/v2/spot/market/candles"))
        .and(query_param("symbol", "BTCUSDT"))
        .and(query_param("granularity", "1min"))
        .and(query_param("limit", "2"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_string(include_str!("fixtures/bitget_candles.json")),
        )
        .expect(1)
        .mount(&server)
        .await;
    let candles = provider(&server)
        .history(
            &instrument(Market::Spot, "USDT"),
            Timeframe::Minute1,
            HistoryRequest::latest(2).unwrap(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(
        candles.iter().map(|c| c.open_time()).collect::<Vec<_>>(),
        [1_700_000_040_000, 1_700_000_100_000]
    );

    let server = MockServer::start().await;
    Mock::given(path("/api/v2/mix/market/history-candles"))
        .and(query_param("symbol", "BTCUSDC"))
        .and(query_param("productType", "USDC-FUTURES"))
        .and(query_param("granularity", "1m"))
        .and(query_param("startTime", "1700000040000"))
        .and(query_param("endTime", "1700000160000"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"code":"00000","msg":"success","requestTime":NOW_MS,"data":[["1700000040000","10","12","9","11","5","55"],["1700000100000","11","13","10","12","6","72"]]})))
        .expect(1).mount(&server).await;
    provider(&server)
        .history(
            &instrument(Market::Perpetual, "USDC"),
            Timeframe::Minute1,
            HistoryRequest::gap(1_700_000_040_000, NOW_MS, 3).unwrap(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn spot_gap_uses_recent_candles_while_older_uses_history() {
    let server = MockServer::start().await;
    Mock::given(path("/api/v2/spot/market/candles"))
        .and(query_param("startTime", "1700000040000"))
        .and(query_param("endTime", "1700000100000"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(
                json!({"code":"00000","msg":"success","requestTime":NOW_MS,"data":[]}),
            ),
        )
        .expect(1)
        .mount(&server)
        .await;
    provider(&server)
        .history(
            &instrument(Market::Spot, "USDT"),
            Timeframe::Minute1,
            HistoryRequest::gap(1_700_000_040_000, NOW_MS, 2).unwrap(),
            CancellationToken::new(),
        )
        .await
        .unwrap();

    let server = MockServer::start().await;
    Mock::given(path("/api/v2/spot/market/history-candles"))
        .and(query_param("endTime", "1700000039999"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(
                json!({"code":"00000","msg":"success","requestTime":NOW_MS,"data":[]}),
            ),
        )
        .expect(1)
        .mount(&server)
        .await;
    provider(&server)
        .history(
            &instrument(Market::Spot, "USDT"),
            Timeframe::Minute1,
            HistoryRequest::older(1_700_000_040_000, 2).unwrap(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn long_boundaries_use_utc_granularity() {
    for (market, timeframe, expected) in [
        (Market::Spot, Timeframe::Hour6, "6Hutc"),
        (Market::Spot, Timeframe::Month1, "1Mutc"),
        (Market::Perpetual, Timeframe::Day3, "3Dutc"),
        (Market::Perpetual, Timeframe::Week1, "1Wutc"),
    ] {
        let server = MockServer::start().await;
        Mock::given(path(if market == Market::Spot {
            "/api/v2/spot/market/candles"
        } else {
            "/api/v2/mix/market/candles"
        }))
        .and(query_param("granularity", expected))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(
                json!({"code":"00000","msg":"success","requestTime":NOW_MS,"data":[]}),
            ),
        )
        .expect(1)
        .mount(&server)
        .await;
        provider(&server)
            .history(
                &instrument(market, "USDT"),
                timeframe,
                HistoryRequest::latest(1).unwrap(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
    }
}

#[test]
fn canonicalization_and_capabilities_preserve_bitget_product_identity() {
    let provider = BitgetProvider::new_test(
        "http://127.0.0.1:1",
        Arc::new(ManualClock::new(MonoInstant::ZERO)),
    )
    .unwrap();
    for (market, quote, expected) in [
        (Market::Spot, "USDT", "BTCUSDT"),
        (Market::Perpetual, "USDT", "BTCUSDT"),
        (Market::Perpetual, "USDC", "BTCUSDC"),
    ] {
        let spec = InstrumentSpec::new_with_market(
            ProviderId::new("bitget").unwrap(),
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
    let capabilities = fccli::provider::MarketDataProvider::capabilities(&provider);
    assert_eq!(capabilities.history_page_limit, 200);
    assert!(!capabilities.timeframes.contains(&Timeframe::Minute3));
    assert!(!capabilities.timeframes.contains(&Timeframe::Hour2));
    assert!(capabilities.timeframes.contains(&Timeframe::Day3));
}

#[test]
fn test_transport_rejects_non_loopback_rest_bases() {
    let clock = Arc::new(ManualClock::new(MonoInstant::ZERO));
    assert!(BitgetProvider::new_test("https://api.bitget.com", clock).is_err());
}

#[tokio::test]
async fn body_row_and_json_bounds_fail_closed() {
    let server = MockServer::start().await;
    Mock::given(path("/api/v2/spot/market/candles"))
        .respond_with(ResponseTemplate::new(200).set_body_string("not-json"))
        .mount(&server)
        .await;
    assert!(
        provider(&server)
            .history(
                &instrument(Market::Spot, "USDT"),
                Timeframe::Minute1,
                HistoryRequest::latest(1).unwrap(),
                CancellationToken::new()
            )
            .await
            .is_err()
    );

    let server = MockServer::start().await;
    Mock::given(path("/api/v2/spot/market/candles"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"code":"00000","msg":"success","requestTime":NOW_MS,"data":[["1700000040000","10","12","9","11","5","55"],["1700000100000","11","13","10","12","6","72"]]})))
        .mount(&server)
        .await;
    assert!(
        provider(&server)
            .history(
                &instrument(Market::Spot, "USDT"),
                Timeframe::Minute1,
                HistoryRequest::latest(1).unwrap(),
                CancellationToken::new()
            )
            .await
            .is_err()
    );

    let server = MockServer::start().await;
    Mock::given(path("/api/v2/spot/market/candles"))
        .respond_with(ResponseTemplate::new(200).set_body_string("x".repeat(64)))
        .mount(&server)
        .await;
    let mut config = BitgetTestConfig::loopback(server.uri());
    config.body_limit = 16;
    let bounded = BitgetProvider::new_test_with_config_and_clock(
        config,
        Arc::new(ManualClock::new(MonoInstant::ZERO)),
    )
    .unwrap();
    assert!(
        bounded
            .history(
                &instrument(Market::Spot, "USDT"),
                Timeframe::Minute1,
                HistoryRequest::latest(1).unwrap(),
                CancellationToken::new()
            )
            .await
            .is_err()
    );
}

#[tokio::test]
async fn hostile_exchange_messages_are_sanitized() {
    let server = MockServer::start().await;
    Mock::given(path("/api/v2/spot/market/candles"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"code":"40034","msg":"invalid\nsecret\u{0000}symbol","requestTime":NOW_MS,"data":[]})))
        .mount(&server)
        .await;
    let error = provider(&server)
        .history(
            &instrument(Market::Spot, "USDT"),
            Timeframe::Minute1,
            HistoryRequest::latest(1).unwrap(),
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    let rendered = error.to_string();
    assert!(!rendered.contains('\n'));
    assert!(!rendered.contains('\0'));
}
