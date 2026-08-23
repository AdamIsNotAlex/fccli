#![cfg(feature = "test-transport")]

use fccli::{
    model::{FinalityAuthority, Instrument, Market, ProviderId, Timeframe},
    provider::{
        bybit::{BybitWsCodec, decode_ws_frame, test_subscribe_message, test_websocket_url},
        test_transport::{BybitDecoded, DecodedFrame, WsConfig},
    },
};
use serde_json::{Value, json};
use std::collections::VecDeque;
use tokio_tungstenite::tungstenite::Message;

const NOW_MS: i64 = 1_800_000_000_000;

fn instrument(market: Market, quote: &str) -> Instrument {
    let symbol = if market == Market::Perpetual && quote == "USDC" {
        "BTCPERP"
    } else {
        "BTCUSDT"
    };
    Instrument::new(
        ProviderId::new("bybit").unwrap(),
        market,
        "BTC",
        quote,
        symbol,
    )
    .unwrap()
}

fn decode(
    codec: &mut BybitWsCodec,
    instrument: &Instrument,
    value: String,
) -> Vec<DecodedFrame<BybitDecoded>> {
    let mut frames = VecDeque::new();
    decode_ws_frame(
        codec,
        Message::Text(value.into()),
        instrument,
        Timeframe::Minute1,
        &WsConfig::production(),
        &mut frames,
    );
    frames.into_iter().collect()
}

fn ack() -> String {
    json!({"success":true,"ret_msg":"subscribe","conn_id":"c","op":"subscribe"}).to_string()
}

#[test]
fn spot_linear_urls_topics_and_usdc_wire_symbol_are_exact() {
    for (market, quote, expected) in [
        (Market::Spot, "USDT", "kline.1.BTCUSDT"),
        (Market::Perpetual, "USDT", "kline.1.BTCUSDT"),
        (Market::Perpetual, "USDC", "kline.1.BTCPERP"),
    ] {
        let instrument = instrument(market, quote);
        assert_eq!(
            test_websocket_url("ws://127.0.0.1:9", &instrument, Timeframe::Minute1)
                .unwrap()
                .as_str(),
            "ws://127.0.0.1:9/"
        );
        let payload: Value =
            serde_json::from_str(&test_subscribe_message(&instrument, Timeframe::Minute1)).unwrap();
        assert_eq!(payload, json!({"op":"subscribe","args":[expected]}));
    }
    for unsupported in [Timeframe::Second1, Timeframe::Hour8, Timeframe::Day3] {
        assert!(
            test_websocket_url(
                "ws://127.0.0.1:9",
                &instrument(Market::Spot, "USDT"),
                unsupported
            )
            .is_err()
        );
    }
}

#[test]
fn exact_ack_pre_ack_coalescing_confirm_and_json_pong_are_strict() {
    let instrument = instrument(Market::Spot, "USDT");
    let mut codec = BybitWsCodec::with_now_ms(NOW_MS);
    let open = include_str!("fixtures/bybit_kline_open.json")
        .trim()
        .to_owned();
    assert!(decode(&mut codec, &instrument, open.clone()).is_empty());
    let mut replacement: Value = serde_json::from_str(&open).unwrap();
    replacement["data"][0]["close"] = json!("11.5");
    assert!(decode(&mut codec, &instrument, replacement.to_string()).is_empty());
    match decode(&mut codec, &instrument, ack()).as_slice() {
        [DecodedFrame::Provider(BybitDecoded::SubscribeAccepted { buffered })] => {
            assert_eq!(buffered.len(), 1);
            assert_eq!(buffered[0].close(), 11.5);
            assert_eq!(
                buffered[0].authority(),
                FinalityAuthority::WsAuthoritativeOpen
            );
        }
        other => panic!("unexpected ack: {other:?}"),
    }
    let closed = include_str!("fixtures/bybit_kline_closed.json")
        .trim()
        .to_owned();
    assert!(
        matches!(decode(&mut codec, &instrument, closed).as_slice(), [DecodedFrame::Provider(BybitDecoded::Candle(candle))] if candle.authority() == FinalityAuthority::WsAuthoritativeClosed)
    );
    assert_eq!(
        decode(
            &mut codec,
            &instrument,
            json!({"success":true,"ret_msg":"pong","conn_id":"c","op":"ping"}).to_string()
        ),
        vec![DecodedFrame::Provider(BybitDecoded::ApplicationPong)]
    );
    assert!(matches!(
        decode(&mut codec, &instrument, ack()).as_slice(),
        [DecodedFrame::ProviderError(_)]
    ));
}
