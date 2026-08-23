#![cfg(all(feature = "production-transport", not(feature = "test-transport")))]

use fccli::{
    clock::SystemClock,
    model::{HistoryRequest, InstrumentSpec, Market, ProviderId, Timeframe},
    provider::bybit::{BybitProvider, websocket_url},
};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::time::timeout;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tokio_util::sync::CancellationToken;

#[tokio::test]
#[ignore = "requires Bybit mainnet REST access"]
async fn bybit_mainnet_spot_usdt_and_usdc_linear_history_smoke() {
    let provider = BybitProvider::new(Arc::new(SystemClock)).unwrap();
    for (market, quote) in [
        (Market::Spot, "USDT"),
        (Market::Perpetual, "USDT"),
        (Market::Perpetual, "USDC"),
    ] {
        let spec = InstrumentSpec::new_with_market(
            ProviderId::new("bybit").unwrap(),
            market,
            if quote == "USDC" { "ETH" } else { "BTC" },
            Some(quote),
        )
        .unwrap();
        let instrument = provider.canonicalize(&spec).unwrap();
        let candles = provider
            .history(
                &instrument,
                Timeframe::Minute1,
                HistoryRequest::latest(2).unwrap(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert!(!candles.is_empty());
    }
}

#[tokio::test]
#[ignore = "requires Bybit mainnet WebSocket access"]
async fn bybit_mainnet_spot_websocket_smoke() {
    let provider = BybitProvider::new(Arc::new(SystemClock)).unwrap();
    let spec = InstrumentSpec::new_with_market(
        ProviderId::new("bybit").unwrap(),
        Market::Spot,
        "BTC",
        Some("USDT"),
    )
    .unwrap();
    let instrument = provider.canonicalize(&spec).unwrap();
    let url = websocket_url(&instrument, Timeframe::Minute1).unwrap();
    let (mut socket, _) = connect_async(url.as_str()).await.unwrap();
    socket
        .send(Message::Text(
            json!({"op":"subscribe","args":["kline.1.BTCUSDT"]})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    let mut acknowledged = false;
    let mut received_candle = false;
    timeout(Duration::from_secs(20), async {
        while !acknowledged || !received_candle {
            let message = socket.next().await.expect("WebSocket stream").unwrap();
            let Message::Text(text) = message else {
                continue;
            };
            let value: Value = serde_json::from_str(&text).unwrap();
            if value.get("op").and_then(Value::as_str) == Some("subscribe") {
                assert_eq!(value.get("success").and_then(Value::as_bool), Some(true));
                assert_eq!(
                    value.get("ret_msg").and_then(Value::as_str),
                    Some("subscribe")
                );
                acknowledged = true;
            } else if value.get("topic").and_then(Value::as_str) == Some("kline.1.BTCUSDT") {
                let row = &value["data"][0];
                assert!(row.get("start").and_then(Value::as_i64).is_some());
                assert!(row.get("confirm").and_then(Value::as_bool).is_some());
                received_candle = true;
            }
        }
    })
    .await
    .expect("Bybit WebSocket did not acknowledge and publish a candle");
    socket.send(Message::Close(None)).await.unwrap();
}
