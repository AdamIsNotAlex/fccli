#![cfg(all(feature = "production-transport", not(feature = "test-transport")))]

use fccli::{
    clock::SystemClock,
    model::{HistoryRequest, InstrumentSpec, Market, ProviderId, Timeframe},
    provider::bitget::BitgetProvider,
};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

#[tokio::test]
#[ignore = "requires Bitget Classic mainnet public REST access"]
async fn bitget_mainnet_public_spot_usdt_and_usdc_perpetual_history_smoke() {
    let provider = BitgetProvider::new(Arc::new(SystemClock)).unwrap();
    for (market, quote) in [
        (Market::Spot, "USDT"),
        (Market::Perpetual, "USDT"),
        (Market::Perpetual, "USDC"),
    ] {
        let spec = InstrumentSpec::new_with_market(
            ProviderId::new("bitget").unwrap(),
            market,
            "BTC",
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
