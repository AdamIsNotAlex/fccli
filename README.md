# fccli

Terminal candlestick charts for Binance, Bitget, Bybit, Hyperliquid, and OKX Spot and Perpetual markets.

_Example: `fccli btc 1h`_

![fccli rendering a BTC/USDT 1h candlestick chart](assets/fccli-demo.png)

## Install

Requires Rust 1.96 or newer.

```sh
cargo install --locked --git https://github.com/AdamIsNotAlex/fccli
```

## Usage

```text
fccli [OPTIONS] [INSTRUMENT] [TIMEFRAME]
```

By default, `fccli` renders one chart snapshot. With no positionals, it uses `binance:btc`
at `1h`. With one positional, that value is always the instrument and the timeframe remains
`1h`. Add `-i` or `--interactive` to open the interactive terminal UI.

```sh
fccli
fccli eth
fccli btc h
fccli btc.p
fccli binance:btc/usdc 1h
fccli BTCUSDT.p M --interactive
fccli hyperliquid:btc.p 1h
fccli hyperliquid:hype
fccli hyperliquid:xyz:XYZ100.p 15m
fccli hl:btc.p 1h
fccli okx:btc 1h
fccli okx:btc.p 15m
fccli bybit:btc 1h
fccli bitget:btc 1h
fccli bitget:btc.p 15m
fccli bitget:eth/usdc.p 1h
fccli bybit:btc.p 15m
fccli bybit:eth/usdc.p 1h
```

An instrument may be an asset (`btc`, quoted in the selected provider's default), pair (`btc/usdc` or `btc-usdt`), concatenated symbol (`BTCUSDT`), or provider-prefixed pair (`binance:btc/usdc`). Append `.p` (or `.P`) to select perpetual instead of Spot. Bitget uses `BASEQUOTE` wire symbols for Spot and for both USDT and USDC perpetuals, with perpetual product types selected separately as `USDT-FUTURES` or `USDC-FUTURES`. Bybit uses `BASEQUOTE` for Spot and USDT linear perpetuals; USDC perpetuals display as `BASE/USDC` but use the native `BASEPERP` wire symbol. OKX uses native `BASE-QUOTE` Spot identifiers and `BASE-QUOTE-SWAP` perpetual identifiers. On Hyperliquid, `hyperliquid:btc` is remapped UBTC/USDC spot and `hyperliquid:btc.p` is the BTC perpetual; HIP-3 builder DEX perps use `hyperliquid:<dex>:<coin>.p`. Bare assets default to `USDT` on Binance, Bitget, OKX, and Bybit; `USD` on Coinbase and Kraken; and `USDC` on Hyperliquid. Provider capability checks reject canonical timeframes that a selected transport does not support.

Use lowercase `hl:` as shorthand for `hyperliquid:` at startup or when switching markets interactively. It accepts all the same targets, including spot indices such as `hl:@107` and HIP-3 perps such as `hl:xyz:XYZ100.p`.

Supported canonical timeframes: `1s`, `1m`, `3m`, `5m`, `15m`, `30m`, `1h`, `2h`, `4h`, `6h`, `8h`, `12h`, `1d`, `3d`, `1w`, `1M`. The unit-only aliases `s`, `m`, `h`, `d`, `w`, and `M` mean one unit. Timeframes are case-sensitive: `m` is one minute and `M` is one month.

### Interactive controls

- `:`: open the market/timeframe command line
- `A` / `D` or `←` / `→`: pan through time
- `W` / `S` or `↑` / `↓`: pan the price range
- `h` / `H`: zoom time in / out
- `v` / `V`: zoom price in / out
- `End`: return to live data
- `r`: reset the view
- `q`, `Esc`, `Ctrl-C`, or `Ctrl-D`: quit

While the command line is open, enter a target using the same zero-, one-, or two-field grammar as
the startup command, then press `Enter`. Empty input selects `binance:btc 1h`; one field is always
the instrument and uses timeframe `1h`:

```text
:
:eth
:btc m
:btc.p
:binance:btc/usdc 1h
:hl:btc.p 15m
:BTCUSDT M
```

The current chart remains live while the new market loads. A successful switch resets the chart
view to the new market; if loading fails, the current chart remains active and the error is shown
in the footer. Submitting the currently displayed market and timeframe is a no-op.

Command-line editing supports `Backspace`, `Delete`, `←`, `→`, `Home`, and `End`. `Esc` cancels
command entry without quitting; `Ctrl-C` and `Ctrl-D` always quit.

Run `fccli --help` for command-line help.

## Development

See the [architecture guide](docs/architecture.md) for the snapshot and live data paths,
market switching, exchange integration points, and offline verification commands.
