#![cfg(all(feature = "test-transport", not(feature = "production-transport")))]

use fccli::{
    clock::{Clock, ManualClock, checked_deadline},
    model::{ConnectionStatus, Market, MarketEvent, MonoInstant, ProviderId, Timeframe},
    provider::{
        LiveRequest, MarketDataProvider, ReconcileAck, accepted_watermark_channel,
        bitget::{BitgetLiveConfig, BitgetProvider, BitgetTestConfig},
        reconcile_ack_channel,
    },
};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::{net::TcpListener, time::timeout};
use tokio_tungstenite::{accept_async, tungstenite::Message};
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::path};

#[test]
fn live_startup_configuration_accepts_loopback_and_rejects_invalid_timing() {
    let clock = Arc::new(ManualClock::new(MonoInstant::ZERO));
    let config =
        BitgetTestConfig::loopback("http://127.0.0.1:1").with_websocket_base("ws://127.0.0.1:2");
    assert!(BitgetProvider::new_test_live(config, clock).is_ok());
    let invalid_ack = BitgetLiveConfig {
        subscribe_ack_timeout: Duration::ZERO,
        ..BitgetLiveConfig::default()
    };
    assert!(invalid_ack.validate().is_err());
    let invalid_heartbeat = BitgetLiveConfig {
        application_heartbeat_interval_for_test: Duration::ZERO,
        ..BitgetLiveConfig::default()
    };
    assert!(invalid_heartbeat.validate().is_err());
}

#[tokio::test]
async fn loopback_live_startup_buffers_pre_ack_reconciles_and_closes_on_successor() {
    let rest = MockServer::start().await;
    Mock::given(path("/api/v2/spot/market/candles"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "code":"00000","msg":"success","requestTime":1_800_000_000_000_i64,
            "data":[["1700000040000","10","12","9","11","5","55","55"]]
        })))
        .mount(&rest)
        .await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_url = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        let Message::Text(subscribe) = socket.next().await.unwrap().unwrap() else {
            panic!("subscribe must be text")
        };
        let subscribe: Value = serde_json::from_str(&subscribe).unwrap();
        assert_eq!(
            subscribe,
            json!({"op":"subscribe","args":[{"instType":"SPOT","channel":"candle1m","instId":"BTCUSDT"}]})
        );
        socket
            .send(Message::Text(
                include_str!("fixtures/bitget_candle_open.json")
                    .trim()
                    .into(),
            ))
            .await
            .unwrap();
        socket.send(Message::Text(json!({"event":"subscribe","arg":{"instType":"SPOT","channel":"candle1m","instId":"BTCUSDT"},"connId":"loopback"}).to_string().into())).await.unwrap();
        tokio::time::sleep(Duration::from_millis(250)).await;
        socket.send(Message::Text(json!({"action":"update","arg":{"instType":"SPOT","channel":"candle1m","instId":"BTCUSDT"},"data":[["1700000100000","11","13","10","12","6","72","72"]],"ts":1700000101000_i64}).to_string().into())).await.unwrap();
        while let Some(message) = socket.next().await {
            if matches!(message, Ok(Message::Close(_))) {
                break;
            }
        }
    });
    let clock = Arc::new(ManualClock::new(MonoInstant::ZERO));
    let mut config = BitgetTestConfig::loopback(rest.uri()).with_websocket_base(ws_url);
    config.rest.now_ms = Some(1_800_000_000_000);
    let provider = Arc::new(BitgetProvider::new_test_live(config, clock.clone()).unwrap());
    let instrument = fccli::model::Instrument::new(
        ProviderId::new("bitget").unwrap(),
        Market::Spot,
        "BTC",
        "USDT",
        "BTCUSDT",
    )
    .unwrap();
    let (watermark_tx, watermark_rx) = accepted_watermark_channel(None);
    let (ack_tx, ack_rx) = reconcile_ack_channel();
    let cancellation = fccli::provider::CancellationToken::new();
    let mut feed = provider
        .open_live(LiveRequest {
            instrument,
            timeframe: Timeframe::Minute1,
            startup_watermark: None,
            accepted_watermark_rx: watermark_rx,
            reconcile_ack_rx: ack_rx,
            cancellation: cancellation.child_token(),
        })
        .await
        .unwrap();
    let mut connected = false;
    let mut closed_predecessor = false;
    let mut open_successor = false;
    timeout(Duration::from_secs(5), async {
        while !(connected && closed_predecessor && open_successor) {
            match feed.events.next().await.unwrap().unwrap() {
                MarketEvent::ReconcileBatch {
                    generation,
                    revision,
                    target_open_time,
                    ..
                } => {
                    watermark_tx.publish(Some(target_open_time)).unwrap();
                    ack_tx
                        .publish(ReconcileAck {
                            generation,
                            revision,
                            through: target_open_time,
                        })
                        .unwrap();
                }
                MarketEvent::Status {
                    status: ConnectionStatus::Connected,
                    ..
                } => connected = true,
                MarketEvent::Candle { candle, .. }
                    if candle.open_time() == 1_700_000_040_000 && candle.is_closed() =>
                {
                    closed_predecessor = true
                }
                MarketEvent::Candle { candle, .. }
                    if candle.open_time() == 1_700_000_100_000 && !candle.is_closed() =>
                {
                    open_successor = true
                }
                MarketEvent::TerminalError(error) => panic!("terminal error: {error}"),
                _ => {}
            }
        }
    })
    .await
    .expect("Bitget live startup did not complete");
    feed.request_shutdown();
    let deadline = checked_deadline(clock.now(), Duration::from_secs(1)).unwrap();
    feed.join(deadline).await.unwrap();
    server.await.unwrap();
}
