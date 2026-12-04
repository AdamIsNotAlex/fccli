# Hyperliquid CLI alias

## Acceptance criteria

1. `hl:` resolves to the same canonical instrument as `hyperliquid:` for spot, perpetual and HIP-3 queries, on both startup and interactive market switch paths.
2. The long form keeps working; the shorthand obeys the same validation, default quote, and market rules. Document the shorthand and verify equivalence with local tests.

## Work items

- Alias support (impl; AC 1–2): done. Both parser entry points, the canonical identity, and accepted/rejected forms passed regression tests; independent whole-change review converged.

## Decision log

- Use one input alias for the existing provider, not a second registered provider. The parser and provider dispatch already distinguish the canonical `hyperliquid` identifier (`src/cli.rs`, `src/provider/hyperliquid.rs`); internal identity and provider behavior must not change.

## Findings

- Independent whole-change review against `e7909d4`: converged, no required fixes. Traced startup (`src/app.rs:295–316`) and interactive switching (`src/app.rs:638–663,759–762`) to the shared parser and canonical registry lookup, then to unchanged Hyperliquid remapping.
- Optional extra app-level switch test: Discard (out of scope). Alias behavior is tested through both parser entry points, and the unchanged editor-to-registry call path was independently traced.
- Production gate evidence: `cargo fmt --check`, all-targets `cargo check`, warning-denying production Clippy, and all-targets production tests passed in the loopback-only namespace. The 32 CLI tests include `hyperliquid_alias_matches_long_prefix_at_startup_and_in_market_switches` and `hyperliquid_alias_preserves_validation_and_is_lowercase_only`.
- Final local gates passed: formatting, all-targets production check, all-targets Clippy with `-D warnings` and all-targets tests for each transport configuration, plus the expected dedicated dual-feature rejection. Tests ran offline in a loopback-only namespace; intentionally ignored mainnet/manual probes stayed ignored.

## Iteration log

- Implement through one worker; no design round because this is an additive input alias. If entry points use separate parsing rules, cover both rather than aliasing a single command path.
- Implementation worker reports shared-parser alias, CLI docs, and 32 passing CLI tests. Run local build/test/lint gates and independent whole-change review in parallel; no further edits unless review or gates expose a gap.
- Close the single slice after both transport gates and independent review passed. No corrective round, blocker, or deferred work remains.
