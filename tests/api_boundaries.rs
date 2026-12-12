use std::{
    fs,
    path::{Path, PathBuf},
    process::Command,
    sync::atomic::{AtomicU64, Ordering},
};

static FIXTURE_ID: AtomicU64 = AtomicU64::new(0);

struct CompileFixture {
    root: PathBuf,
}

impl CompileFixture {
    fn new(name: &str, dependency_feature: &str, source: &str) -> Self {
        Self::new_with_features(name, &[dependency_feature], source)
    }

    fn new_with_features(name: &str, dependency_features: &[&str], source: &str) -> Self {
        let id = FIXTURE_ID.fetch_add(1, Ordering::Relaxed);
        let root = std::env::temp_dir().join(format!(
            "fccli-api-boundary-{name}-{}-{id}",
            std::process::id()
        ));
        fs::create_dir_all(root.join("src")).expect("create compile fixture");

        let package_name = format!("fccli-api-boundary-{name}");
        let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
        let dependency_path = toml_string(manifest_dir);
        let features = dependency_features
            .iter()
            .map(|feature| format!("{feature:?}"))
            .collect::<Vec<_>>()
            .join(", ");
        let manifest = format!(
            r#"[package]
name = {package_name:?}
version = "0.0.0"
edition = "2024"
publish = false

[dependencies.fccli]
path = {dependency_path}
default-features = false
features = [{features}]
"#
        );
        fs::write(root.join("Cargo.toml"), manifest).expect("write compile fixture manifest");
        // A fresh dependency resolution can fail before rustc sees the API
        // (e.g. a pinned version was yanked). Seed the same versions that
        // the parent build fetched. Cargo adds just the local fixture offline.
        fs::write(root.join("Cargo.lock"), include_bytes!("../Cargo.lock"))
            .expect("seed compile fixture with the project lockfile");
        fs::write(root.join("src/main.rs"), source).expect("write compile fixture source");

        Self { root }
    }

    // All fixtures are independent crates, with fresh manifests and sources.
    // Share only Cargo's build cache under this integration target. Keeping it
    // separate from the parent build avoids nesting its target-directory lock.
    #[track_caller]
    fn compile_error(&self) -> String {
        let target = Path::new(env!("CARGO_TARGET_TMPDIR")).join("api-boundaries");
        let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
        let output = Command::new(cargo)
            .arg("check")
            .arg("--quiet")
            .arg("--offline")
            .env("CARGO_TARGET_DIR", target)
            .current_dir(&self.root)
            .output()
            .expect("run compile fixture");
        assert!(
            !output.status.success(),
            "forbidden API compiled in {}",
            self.root.display()
        );
        String::from_utf8_lossy(&output.stderr).into_owned()
    }
}

impl Drop for CompileFixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn toml_string(path: &Path) -> String {
    format!("{:?}", path.to_string_lossy())
}

// Match the code and the missing item in the same primary diagnostic.
// Notes can name other gated items, especially in the combined fixture.
fn diagnostics<'a>(stderr: &'a str, code: &'static str) -> impl Iterator<Item = &'a str> {
    stderr.match_indices(code).map(|(start, _)| {
        let tail = &stderr[start..];
        let end = [tail.find("\n\n"), tail.find("\nnote:")]
            .into_iter()
            .flatten()
            .min()
            .unwrap_or(tail.len());
        &tail[..end]
    })
}

#[track_caller]
fn assert_missing_associated_function(stderr: &str, ty: &str, name: &str) {
    let owner = format!("for struct `{ty}`");
    let symbol = format!("`{name}`");
    let missing = diagnostics(stderr, "error[E0599]").any(|diagnostic| {
        let no_function = diagnostic.contains("no function or associated item named")
            || diagnostic.contains("no associated function or constant named");
        no_function && diagnostic.contains(&owner) && diagnostic.contains(&symbol)
    });
    assert!(missing, "missing diagnostic for {ty}::{name}\n{stderr}");
}

#[track_caller]
fn assert_missing_function(stderr: &str, module: &str, name: &str) {
    let owner = format!("in module `fccli::provider::{module}`");
    let symbol = format!("`{name}`");
    let missing = diagnostics(stderr, "error[E0425]").any(|diagnostic| {
        diagnostic.contains("cannot find function")
            && diagnostic.contains(&symbol)
            && diagnostic.contains(&owner)
    });
    assert!(missing, "missing diagnostic for {module}::{name}\n{stderr}");
}

#[cfg(feature = "test-transport")]
const FEATURE: &str = "test-transport";
#[cfg(feature = "production-transport")]
const FEATURE: &str = "production-transport";

#[track_caller]
fn check_constructor(provider: &str) {
    let module = provider.to_ascii_lowercase();
    let ty = format!("{provider}Provider");
    #[cfg(feature = "test-transport")]
    let (constructor, args) = ("new", "Arc::new(SystemClock)");
    #[cfg(feature = "production-transport")]
    let (constructor, args) = ("new_test", r#""http://127.0.0.1:1", Arc::new(SystemClock)"#);
    let source = format!(
        r#"
use std::sync::Arc;
use fccli::{{clock::SystemClock, provider::{module}::{ty}}};
fn main() {{ let _ = {ty}::{constructor}({args}); }}
"#
    );
    let fixture = CompileFixture::new(&format!("{module}-rest"), FEATURE, &source);
    assert_missing_associated_function(&fixture.compile_error(), &ty, constructor);
}

#[track_caller]
fn check_websocket(provider: &str) {
    let module = provider.to_ascii_lowercase();
    #[cfg(feature = "test-transport")]
    let (connector, url) = ("connect_websocket", "websocket_url");
    #[cfg(feature = "production-transport")]
    let (connector, url) = ("connect_test_websocket", "test_websocket_url");
    let source = format!(
        r#"
fn main() {{
    let _ = fccli::provider::{module}::{connector}();
    let _ = fccli::provider::{module}::{url}();
}}
"#
    );
    let fixture = CompileFixture::new(&format!("{module}-websocket"), FEATURE, &source);
    let stderr = fixture.compile_error();
    assert_missing_function(&stderr, &module, connector);
    assert_missing_function(&stderr, &module, url);
}

#[track_caller]
fn check_transport(provider: &str) {
    check_constructor(provider);
    check_websocket(provider);
}

#[cfg(feature = "test-transport")]
#[test]
fn test_transport_cannot_construct_the_production_rest_client() {
    check_constructor("Binance");
}

#[cfg(feature = "test-transport")]
#[test]
fn test_transport_cannot_connect_the_production_websocket() {
    check_websocket("Binance");
}

#[cfg(feature = "test-transport")]
#[test]
fn test_transport_cannot_construct_or_connect_hyperliquid_production_transport() {
    check_transport("Hyperliquid");
}

#[cfg(feature = "test-transport")]
#[test]
fn test_transport_cannot_construct_or_connect_okx_production_transport() {
    check_transport("Okx");
}

#[cfg(feature = "test-transport")]
#[test]
fn test_transport_cannot_construct_or_connect_bybit_production_transport() {
    check_transport("Bybit");
}

#[cfg(feature = "test-transport")]
#[test]
fn test_transport_cannot_construct_or_connect_bitget_production_transport() {
    check_transport("Bitget");
}

#[cfg(feature = "production-transport")]
#[test]
fn production_transport_cannot_use_the_loopback_test_constructor() {
    check_constructor("Binance");
}

#[cfg(feature = "production-transport")]
#[test]
fn production_transport_cannot_connect_the_loopback_test_websocket() {
    check_websocket("Binance");
}

#[cfg(feature = "production-transport")]
#[test]
fn production_transport_cannot_construct_or_connect_hyperliquid_test_transport() {
    check_transport("Hyperliquid");
}

#[cfg(feature = "production-transport")]
#[test]
fn production_transport_cannot_construct_or_connect_okx_test_transport() {
    check_transport("Okx");
}

#[cfg(feature = "production-transport")]
#[test]
fn production_transport_cannot_construct_or_connect_bybit_test_transport() {
    check_transport("Bybit");
}

#[cfg(feature = "production-transport")]
#[test]
fn production_transport_cannot_construct_or_connect_bitget_test_transport() {
    check_transport("Bitget");
}

#[track_caller]
fn assert_registry_associated_function_is_absent(
    fixture_name: &str,
    forbidden_function: &str,
    source: &str,
) {
    let fixture = CompileFixture::new(fixture_name, "test-transport", source);
    assert_missing_associated_function(
        &fixture.compile_error(),
        "ProviderRegistry",
        forbidden_function,
    );
}

#[track_caller]
fn assert_combined_provider_boundaries_are_compiled_out(
    fixture_name: &str,
    dependency_feature: &str,
    forbidden_constructor: &str,
    forbidden_function: &str,
    source: &str,
) {
    let fixture = CompileFixture::new(fixture_name, dependency_feature, source);
    let stderr = fixture.compile_error();
    assert_missing_associated_function(&stderr, "BinanceProvider", forbidden_constructor);
    assert_missing_function(&stderr, "binance", forbidden_function);
}

#[test]
fn registry_has_no_provider_specific_accessor() {
    let fixture = CompileFixture::new(
        "registry-has-no-binance-accessor",
        "test-transport",
        r#"
use std::sync::Arc;

use fccli::provider::{MarketDataProvider, ProviderRegistry};

fn main() {
    let registry = ProviderRegistry::new(
        std::iter::empty::<Arc<dyn MarketDataProvider>>(),
    ).expect("empty registry");
    let _ = registry.binance();
}
"#,
    );
    let stderr = fixture.compile_error();
    assert!(
        stderr.contains("error[E0599]")
            && stderr.contains("no method named `binance`")
            && stderr.contains("ProviderRegistry"),
        "fixture failed for a reason other than the absent registry accessor:\n{stderr}"
    );
}

#[test]
fn registry_has_no_provider_specific_associated_functions() {
    assert_registry_associated_function_is_absent(
        "registry-has-no-with-hyperliquid",
        "with_hyperliquid",
        r#"
use fccli::provider::ProviderRegistry;

fn main() {
    let _ = ProviderRegistry::with_hyperliquid(todo!());
}
"#,
    );
    assert_registry_associated_function_is_absent(
        "registry-has-no-with-test-provider",
        "with_test_provider",
        r#"
use fccli::provider::ProviderRegistry;

fn main() {
    let _ = ProviderRegistry::with_test_provider(todo!());
}
"#,
    );
}

#[test]
fn combined_production_constructors_are_unnameable() {
    #[cfg(feature = "test-transport")]
    assert_combined_provider_boundaries_are_compiled_out(
        "test-registry-cannot-use-production-provider",
        "test-transport",
        "new",
        "connect_websocket",
        r#"
use std::sync::Arc;

use fccli::{
    clock::SystemClock,
    provider::{MarketDataProvider, ProviderRegistry, binance::BinanceProvider},
};

fn main() {
    let provider = Arc::new(
        BinanceProvider::new(Arc::new(SystemClock)).expect("production provider"),
    );
    let _registry = ProviderRegistry::new([provider as Arc<dyn MarketDataProvider>]);
    let _socket = fccli::provider::binance::connect_websocket();
}
"#,
    );

    #[cfg(feature = "production-transport")]
    assert_combined_provider_boundaries_are_compiled_out(
        "production-registry-cannot-use-test-provider",
        "production-transport",
        "new_test_live",
        "connect_test_websocket",
        r#"
use std::sync::Arc;

use fccli::{
    clock::SystemClock,
    provider::{MarketDataProvider, ProviderRegistry, binance::BinanceProvider},
};

fn main() {
    let provider = Arc::new(
        BinanceProvider::new_test_live(todo!(), Arc::new(SystemClock))
            .expect("test provider"),
    );
    let _registry = ProviderRegistry::new([provider as Arc<dyn MarketDataProvider>]);
    let _socket = fccli::provider::binance::connect_test_websocket();
}
"#,
    );
}

#[test]
fn mutually_exclusive_transports_emit_only_the_dedicated_compile_error() {
    let fixture = CompileFixture::new_with_features(
        "mutually-exclusive-transports",
        &["production-transport", "test-transport"],
        "fn main() {}\n",
    );
    let stderr = fixture.compile_error();
    let dedicated = "features `test-transport` and `production-transport` are mutually exclusive";
    assert!(
        stderr.contains(dedicated),
        "missing dedicated mutual-exclusion diagnostic:\n{stderr}"
    );
    assert!(
        !stderr.contains("error[E"),
        "mutual-exclusion failure emitted a secondary Rust type/name error:\n{stderr}"
    );
    assert_eq!(
        stderr.matches(&format!("error: {dedicated}")).count(),
        1,
        "dedicated mutual-exclusion error header was emitted more than once:\n{stderr}"
    );
}
