//! Exercise the boundary between the live engine and exchanges whose REST
//! pages must start on an actual candle open.

#![cfg(all(feature = "test-transport", not(feature = "production-transport")))]

use std::{sync::Arc, time::Duration};

use fccli::{
    cli::parse_market_target,
    clock::{Clock, SystemClock, checked_deadline},
    model::{ConnectionStatus, MarketEvent, Timeframe},
    provider::{
        CancellationToken, LiveRequest, MarketDataProvider, ReconcileAck,
        accepted_watermark_channel,
        bitget::{BitgetProvider, BitgetTestConfig},
        bybit::{BybitProvider, BybitTestConfig},
        okx::{OkxProvider, OkxTestConfig},
        reconcile_ack_channel,
    },
};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::{
    net::TcpListener,
    time::{Instant, timeout, timeout_at},
};
use tokio_tungstenite::{accept_async, tungstenite::Message};
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, query_param},
};

const MINUTE: i64 = 60_000;
const WAIT: Duration = Duration::from_secs(5);

struct Exchange {
    provider: Box<dyn MarketDataProvider>,
    first_live: &'static str,
    ack: Value,
    target: i64,
    cursor: &'static str,
    offset: i64,
    response: fn(Vec<Value>) -> Value,
    row: fn(i64) -> Value,
}

impl Exchange {
    async fn reconcile(self, rest: MockServer, listener: TcpListener, clock: Arc<dyn Clock>) {
        let limit = self.provider.capabilities().history_page_limit;
        let start = self.target - i64::from(limit) * MINUTE;
        // The first page is full. The second page has just the target candle.
        for (lower, count) in [(start, limit), (self.target, 1)] {
            let rows = (0..count)
                .rev()
                .map(|index| (self.row)(lower + i64::from(index) * MINUTE))
                .collect();
            Mock::given(method("GET"))
                .and(query_param(self.cursor, (lower + self.offset).to_string()))
                .respond_with(ResponseTemplate::new(200).set_body_json((self.response)(rows)))
                .expect(1)
                .mount(&rest)
                .await;
        }
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = accept_async(stream).await.unwrap();
            assert!(matches!(socket.next().await, Some(Ok(Message::Text(_)))));
            // Deliver the acknowledgement and first candle in a single flush.
            // The first candle must survive the handoff to gap reconciliation.
            socket
                .feed(Message::Text(self.ack.to_string().into()))
                .await
                .unwrap();
            socket
                .send(Message::Text(self.first_live.trim().into()))
                .await
                .unwrap();
            // Keep the socket open until the feed shuts down.
            while let Some(Ok(message)) = socket.next().await {
                if message.is_close() {
                    break;
                }
            }
        });
        let spec = parse_market_target(&format!("{}:btc 1m", self.provider.id())).unwrap();
        let instrument = self.provider.canonicalize(&spec.instrument).unwrap();
        let (watermark, accepted_watermark_rx) = accepted_watermark_channel(Some(start));
        let (ack, reconcile_ack_rx) = reconcile_ack_channel();
        let mut feed = self
            .provider
            .open_live(LiveRequest {
                instrument,
                timeframe: Timeframe::Minute1,
                startup_watermark: Some(start),
                accepted_watermark_rx,
                reconcile_ack_rx,
                cancellation: CancellationToken::new(),
            })
            .await
            .unwrap();

        let deadline = Instant::now() + WAIT;
        let mut reconciled = false;
        loop {
            match timeout_at(deadline, feed.events.next())
                .await
                .expect("live feed did not finish reconciliation")
                .expect("live feed closed before connecting")
                .expect("live feed returned an error")
            {
                MarketEvent::ReconcileBatch {
                    generation,
                    revision,
                    target_open_time,
                    candles,
                } => {
                    assert_eq!(target_open_time, self.target);
                    assert_eq!(candles.len(), usize::from(limit) + 1);
                    for (index, candle) in candles.iter().enumerate() {
                        assert_eq!(candle.open_time(), start + index as i64 * MINUTE);
                    }
                    watermark.publish(Some(target_open_time)).unwrap();
                    ack.publish(ReconcileAck {
                        generation,
                        revision,
                        through: target_open_time,
                    })
                    .unwrap();
                    reconciled = true;
                }
                MarketEvent::Status {
                    status: ConnectionStatus::Connected,
                    ..
                } => break,
                MarketEvent::TerminalError(error) | MarketEvent::RecoverableError { error, .. } => {
                    panic!("gap failed: {error}")
                }
                _ => {}
            }
        }
        assert!(reconciled, "feed connected without reconciling the gap");
        feed.request_shutdown();
        feed.join(checked_deadline(clock.now(), WAIT).unwrap())
            .await
            .unwrap();
        timeout(WAIT, server).await.unwrap().unwrap();
        rest.verify().await;
    }
}

async fn endpoints() -> (MockServer, TcpListener, String, Arc<dyn Clock>) {
    let rest = MockServer::start().await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    (rest, listener, url, Arc::new(SystemClock))
}

#[tokio::test]
async fn okx_continues_at_next_open_with_exclusive_before_cursor() {
    let (rest, listener, url, clock) = endpoints().await;
    let config = OkxTestConfig::loopback(rest.uri()).with_websocket_base(url);
    Exchange {
        provider: Box::new(OkxProvider::new_test_live(config, clock.clone()).unwrap()),
        first_live: include_str!("fixtures/okx_candle_open.json"),
        ack: json!({"id":"fccli1","event":"subscribe","arg":{"channel":"candle1m","instId":"BTC-USDT"}}),
        target: 1_704_067_200_000,
        cursor: "before",
        offset: -1,
        response: |rows| json!({"code":"0","msg":"","data":rows}),
        row: |open| json!([open.to_string(),"10","12","9","11","5","6","7","1"]),
    }.reconcile(rest, listener, clock).await;
}

#[tokio::test]
async fn bybit_continues_at_next_open() {
    let (rest, listener, url, clock) = endpoints().await;
    let config = BybitTestConfig::loopback(rest.uri()).with_websocket_base(url);
    Exchange {
        provider: Box::new(BybitProvider::new_test_live(config, clock.clone()).unwrap()),
        first_live: include_str!("fixtures/bybit_kline_open.json"),
        ack: json!({"op":"subscribe","success":true,"ret_msg":"subscribe"}),
        target: 1_700_000_040_000,
        cursor: "start",
        offset: 0,
        response: |rows| json!({"retCode":0,"retMsg":"OK","result":{"category":"spot","symbol":"BTCUSDT","list":rows},"retExtInfo":{},"time":1800000000000_i64}),
        row: |open| json!([open.to_string(),"10","12","9","11","5","55"]),
    }.reconcile(rest, listener, clock).await;
}

#[tokio::test]
async fn bitget_continues_at_next_open() {
    let (rest, listener, url, clock) = endpoints().await;
    let config = BitgetTestConfig::loopback(rest.uri()).with_websocket_base(url);
    Exchange {
        provider: Box::new(BitgetProvider::new_test_live(config, clock.clone()).unwrap()),
        first_live: include_str!("fixtures/bitget_candle_open.json"),
        ack: json!({"event":"subscribe","arg":{"instType":"SPOT","channel":"candle1m","instId":"BTCUSDT"}}),
        target: 1_700_000_040_000,
        cursor: "startTime",
        offset: 0,
        response: |rows| json!({"code":"00000","msg":"success","requestTime":1800000000000_i64,"data":rows}),
        row: |open| json!([open.to_string(),"10","12","9","11","5","55","55"]),
    }.reconcile(rest, listener, clock).await;
}
