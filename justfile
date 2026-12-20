# List available recipes
default:
    @just --list

# Run the exact suite executed in GitHub Actions CI
ci: check package-check

# Run formatting check, clippy (native + wasm32), tests, and rustdoc
check: fmt-check lint test doc

# Format all Rust code in the workspace
fmt:
    cargo fmt --all

# Check Rust formatting without modifying files
fmt-check:
    cargo fmt --all -- --check

# Run clippy across the workspace (native + wasm32 demo target)
lint:
    cargo clippy --workspace --all-targets --all-features -- -D warnings
    cargo clippy -p ag-grid-datafusion-demo --target wasm32-unknown-unknown --config 'patch.crates-io.zstd.path="pkg/demo/patches/zstd-stub"' -- -D warnings

# Run tests for ag-grid-datafusion with all features enabled
test:
    cargo test -p ag-grid-datafusion --all-features

# Build rustdoc for ag-grid-datafusion with warnings denied
doc:
    RUSTDOCFLAGS="-D warnings" cargo doc -p ag-grid-datafusion --no-deps --all-features

# Build the WASM demo bundle into pkg/demo/web/pkg
build-demo:
    #!/usr/bin/env bash
    set -euo pipefail
    echo "Building ag-grid-datafusion-demo for wasm32-unknown-unknown (wasm-release)..."
    cargo build -p ag-grid-datafusion-demo --target wasm32-unknown-unknown --profile wasm-release --config 'patch.crates-io.zstd.path="pkg/demo/patches/zstd-stub"'
    mkdir -p pkg/demo/web/pkg
    echo "Generating wasm-bindgen JS bindings in pkg/demo/web/pkg..."
    wasm-bindgen \
        --target web \
        --out-dir pkg/demo/web/pkg \
        --no-typescript \
        target/wasm32-unknown-unknown/wasm-release/ag_grid_datafusion_demo.wasm
    if command -v wasm-opt >/dev/null 2>&1; then
        echo "Optimizing WASM binary with wasm-opt..."
        wasm-opt -Os --all-features --strip-debug --strip-producers \
            pkg/demo/web/pkg/ag_grid_datafusion_demo_bg.wasm \
            -o pkg/demo/web/pkg/ag_grid_datafusion_demo_bg.wasm
    fi
    ls -lh pkg/demo/web/pkg/ag_grid_datafusion_demo_bg.wasm

# Build and serve the WASM demo locally
serve-demo port="8080": build-demo
    uv run --no-project python -m http.server -d pkg/demo/web {{port}}

# Verify that ag-grid-datafusion packages cleanly for crates.io
package-check:
    cargo package -p ag-grid-datafusion --allow-dirty
