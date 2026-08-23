#![cfg(all(feature = "test-transport", not(feature = "production-transport")))]

use fccli::{
    model::{Instrument, Market, ProviderId, Timeframe},
    provider::{
        bitget::{
            BitgetDecoded, BitgetWsCodec, decode_ws_frame, test_subscribe_message,
            test_websocket_url,
        },
        test_transport::{DecodedFrame, WsConfig},
    },
};
use serde_json::json;
use std::collections::VecDeque;
use tokio_tungstenite::tungstenite::Message;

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

fn decode_at(
    codec: &mut BitgetWsCodec,
    instrument: &Instrument,
    timeframe: Timeframe,
    text: String,
) -> Vec<DecodedFrame<BitgetDecoded>> {
    let mut output = VecDeque::new();
    decode_ws_frame(
        codec,
        Message::Text(text.into()),
        instrument,
        timeframe,
        &WsConfig::production(),
        &mut output,
    );
    output.into_iter().collect()
}

fn decode(
    codec: &mut BitgetWsCodec,
    instrument: &Instrument,
    text: String,
) -> Vec<DecodedFrame<BitgetDecoded>> {
    decode_at(codec, instrument, Timeframe::Minute1, text)
}

#[test]
fn urls_subscriptions_and_product_types_are_exact() {
    for (market, quote, inst_type) in [
        (Market::Spot, "USDT", "SPOT"),
        (Market::Perpetual, "USDT", "USDT-FUTURES"),
        (Market::Perpetual, "USDC", "USDC-FUTURES"),
    ] {
        let instrument = instrument(market, quote);
        assert_eq!(
            test_websocket_url("ws://127.0.0.1:1234", &instrument, Timeframe::Minute1)
                .unwrap()
                .as_str(),
            "ws://127.0.0.1:1234/"
        );
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&test_subscribe_message(
                &instrument,
                Timeframe::Minute1
            ))
            .unwrap(),
            json!({"op":"subscribe","args":[{"instType":inst_type,"channel":"candle1m","instId":format!("BTC{quote}")}]})
        );
    }
}

#[test]
fn long_boundaries_use_utc_channels() {
    let instrument = instrument(Market::Spot, "USDT");
    for (timeframe, channel) in [
        (Timeframe::Hour6, "candle6Hutc"),
        (Timeframe::Hour12, "candle12Hutc"),
        (Timeframe::Day1, "candle1Dutc"),
        (Timeframe::Day3, "candle3Dutc"),
        (Timeframe::Week1, "candle1Wutc"),
        (Timeframe::Month1, "candle1Mutc"),
    ] {
        let message: serde_json::Value =
            serde_json::from_str(&test_subscribe_message(&instrument, timeframe)).unwrap();
        assert_eq!(message["args"][0]["channel"], channel);
    }
}

#[test]
fn acknowledgement_accepts_optional_string_conn_id_only() {
    let instrument = instrument(Market::Spot, "USDT");
    let arg = json!({"instType":"SPOT","channel":"candle1m","instId":"BTCUSDT"});
    let mut codec = BitgetWsCodec::new();
    assert!(matches!(
        decode(
            &mut codec,
            &instrument,
            json!({"event":"subscribe","arg":arg.clone(),"connId":"connection"}).to_string()
        )
        .as_slice(),
        [DecodedFrame::Provider(
            BitgetDecoded::SubscribeAccepted { .. }
        )]
    ));
    for invalid in [
        json!({"event":"subscribe","arg":arg.clone(),"connId":7}),
        json!({"event":"subscribe","arg":arg,"unknown":true}),
    ] {
        let mut codec = BitgetWsCodec::new();
        assert!(matches!(
            decode(&mut codec, &instrument, invalid.to_string()).as_slice(),
            [DecodedFrame::ProviderError(_)]
        ));
    }
}

#[test]
fn ack_pre_ack_text_pong_and_successor_finality_are_exact() {
    let instrument = instrument(Market::Spot, "USDT");
    let mut codec = BitgetWsCodec::with_now_ms(1_800_000_000_000);
    let first = include_str!("fixtures/bitget_candle_open.json")
        .trim()
        .to_owned();
    assert!(decode(&mut codec, &instrument, first).is_empty());
    let ack = json!({"event":"subscribe","arg":{"instType":"SPOT","channel":"candle1m","instId":"BTCUSDT"}}).to_string();
    let frames = decode(&mut codec, &instrument, ack);
    let DecodedFrame::Provider(BitgetDecoded::SubscribeAccepted { buffered }) = &frames[0] else {
        panic!("expected acknowledgement")
    };
    assert_eq!(buffered.len(), 1);
    assert!(!buffered[0].is_closed());
    assert!(matches!(
        decode(&mut codec, &instrument, "pong".to_owned()).as_slice(),
        [DecodedFrame::Provider(BitgetDecoded::ApplicationPong)]
    ));

    let successor = json!({"action":"update","arg":{"instType":"SPOT","channel":"candle1m","instId":"BTCUSDT"},"data":[["1700000100000","11","13","10","12","6","72","72"]],"ts":1700000101000_i64}).to_string();
    let frames = decode(&mut codec, &instrument, successor);
    let DecodedFrame::Provider(BitgetDecoded::Candle(closed)) = &frames[0] else {
        panic!("expected closed predecessor")
    };
    let DecodedFrame::Provider(BitgetDecoded::Candle(open)) = &frames[1] else {
        panic!("expected open successor")
    };
    assert_eq!(closed.open_time(), 1_700_000_040_000);
    assert!(closed.is_closed());
    assert_eq!(open.open_time(), 1_700_000_100_000);
    assert!(!open.is_closed());
}

#[test]
fn malformed_duplicate_oversized_and_pre_ack_overflow_are_rejected() {
    let instrument = instrument(Market::Spot, "USDT");
    let mut codec = BitgetWsCodec::new();
    assert!(matches!(
        decode(&mut codec, &instrument, "not-json".to_owned()).as_slice(),
        [DecodedFrame::ProviderError(_)]
    ));

    let ack = json!({"event":"subscribe","arg":{"instType":"SPOT","channel":"candle1m","instId":"BTCUSDT"}}).to_string();
    assert!(matches!(
        decode(&mut codec, &instrument, ack.clone()).as_slice(),
        [DecodedFrame::Provider(
            BitgetDecoded::SubscribeAccepted { .. }
        )]
    ));
    assert!(matches!(
        decode(&mut codec, &instrument, ack).as_slice(),
        [DecodedFrame::ProviderError(_)]
    ));

    let mut config = WsConfig::production();
    config.max_message_size = 4;
    let mut output = VecDeque::new();
    decode_ws_frame(
        &mut BitgetWsCodec::new(),
        Message::Text("12345".into()),
        &instrument,
        Timeframe::Minute1,
        &config,
        &mut output,
    );
    assert!(matches!(
        output.front(),
        Some(DecodedFrame::ProviderError(_))
    ));

    let mut codec = BitgetWsCodec::with_now_ms(1_800_000_000_000);
    for index in 0..16 {
        let open = 1_700_000_040_000_i64 + index * 60_000;
        let message = json!({"action":"update","arg":{"instType":"SPOT","channel":"candle1m","instId":"BTCUSDT"},"data":[[open.to_string(),"10","12","9","11","5","55","55"]],"ts":open + 1}).to_string();
        assert!(decode(&mut codec, &instrument, message).is_empty());
    }
    let open = 1_700_001_000_000_i64;
    let overflow = json!({"action":"update","arg":{"instType":"SPOT","channel":"candle1m","instId":"BTCUSDT"},"data":[[open.to_string(),"10","12","9","11","5","55","55"]],"ts":open + 1}).to_string();
    assert!(matches!(
        decode(&mut codec, &instrument, overflow).as_slice(),
        [DecodedFrame::ProviderError(_)]
    ));
}
