#!/usr/bin/env bash
#
# nextest setup script: build the Origin server binary so the cross-repo sync
# interop tests run against a wire-protocol build that MATCHES the current Lite
# source — never a stale, manually-linked binary.
#
# Locating the Origin source: we do NOT hardcode a sibling path. The Lite dev
# build already resolves the shared `nodedb-*` crates through cargo, and during
# internal development `.cargo/config.toml` patches `nodedb-types` to a local
# path inside the Origin repo. We ask cargo where `nodedb-types` actually
# resolves from (`cargo metadata`) and derive the Origin workspace root from its
# manifest path — a single source of truth, no duplicated path literal.
#
# Idempotent: `cargo build` rebuilds only when sources change.
#
# Skip vs fail — the distinction is deliberate:
#   - If the Origin source is NOT available locally (`nodedb-types` resolves from
#     the registry, or the workspace can't be located) we exit 0 WITHOUT
#     exporting NODEDB_BIN, so the interop tests skip rather than fail — a
#     Lite-only checkout still passes `cargo nextest run`.
#   - If the Origin source IS available but its build fails (or produces no
#     binary), we exit NON-ZERO so nextest fails the run. A broken Origin build
#     must surface loudly; silently skipping every interop test while the suite
#     reports green would hide exactly the cross-repo regressions these tests exist
#     to catch.
#
# nextest runs this from the workspace root and reads exported env vars from the
# file named by $NEXTEST_ENV.

set -uo pipefail

if [ -z "${NEXTEST_ENV:-}" ]; then
    echo "ensure-origin: \$NEXTEST_ENV unset — not running under nextest" >&2
    exit 1
fi

# Find where nodedb-types resolves on disk (its Cargo.toml manifest path).
types_manifest="$(cargo metadata --format-version 1 2>/dev/null \
    | grep -o '"manifest_path":"[^"]*/nodedb-types/Cargo.toml"' \
    | head -n1 \
    | sed 's/.*"manifest_path":"//; s/"$//')"

if [ -z "$types_manifest" ] || [ ! -f "$types_manifest" ]; then
    echo "ensure-origin: could not locate nodedb-types source; interop tests will skip" >&2
    exit 0
fi

# A registry checkout means the Origin source isn't available locally — skip.
case "$types_manifest" in
    */registry/*|*/.cargo/*)
        echo "ensure-origin: nodedb-types resolves from the registry (no local Origin source); interop tests will skip" >&2
        exit 0
        ;;
esac

# Origin workspace root = parent of the nodedb-types crate dir.
origin_root="$(cd "$(dirname "$types_manifest")/.." 2>/dev/null && pwd)"
if [ -z "$origin_root" ] || [ ! -f "$origin_root/Cargo.toml" ] || [ ! -f "$origin_root/nodedb/Cargo.toml" ]; then
    echo "ensure-origin: Origin workspace not found near $types_manifest; interop tests will skip" >&2
    exit 0
fi

# Past this point the Origin source IS present locally. A build failure or a
# missing binary is now a REAL error, not a "no Origin available" skip — failing
# here loudly is the whole point: a broken Origin build must fail the interop
# suite rather than silently skip every test while the run still reports green.
#
# Request the same features as Origin's own local test runs (`--all-features`).
# When this Origin tree shares a target dir with Origin's own builds, the same
# feature set reuses the closure they built. The profile stays `dev`: `ci` is
# the GitHub-runner profile and is never built locally.
# Build from inside the Origin workspace rather than via `--manifest-path` from
# here: cargo reads `.cargo/config.toml` relative to the CWD, so building from
# Lite applied LITE's `[patch.crates-io]` table to Origin — which is how the
# "patch `pagedb` was not used in the crate graph" warning appeared. Origin
# resolves correctly only under its own config.
echo "ensure-origin: building Origin binary (cargo build -p nodedb in $origin_root) ..." >&2
build_log="$(mktemp)"
trap 'rm -f "$build_log"' EXIT
if ! (cd "$origin_root" && cargo build -p nodedb --bin nodedb --all-features \
        --message-format=json-render-diagnostics) > "$build_log"; then
    echo "ensure-origin: Origin build FAILED; failing the interop suite (Origin source is present, so this is a real error, not a skip)" >&2
    exit 1
fi

# The build's own artifact record names the binary it produced and whether
# cargo rebuilt it. A target dir from `cargo metadata` is the wrong source:
# run from this repo, it answers with Lite's target dir, not Origin's.
artifact="$(grep '"executable":"[^"]' "$build_log" | grep '"name":"nodedb"' | tail -n1)"
bin="$(printf '%s' "$artifact" | grep -o '"executable":"[^"]*"' | sed 's/^"executable":"//; s/"$//')"
fresh="$(printf '%s' "$artifact" | grep -o '"fresh":[a-z]*' | sed 's/^"fresh"://')"
if [ -z "$bin" ] || [ ! -x "$bin" ]; then
    echo "ensure-origin: Origin build reported success but named no nodedb binary (got '$bin'); failing the interop suite" >&2
    exit 1
fi

# A target dir shared by several Origin trees holds one `debug/nodedb`. The
# tree that builds last replaces it, and a fresh build of another tree does
# not write it again. A hard link named for this Origin root, made when this
# tree rebuilds its binary, keeps that binary: cargo writes `debug/nodedb`
# as a new file, and the link holds the old one.
root_tag="$(printf '%s' "$origin_root" | cksum | cut -d' ' -f1)"
pinned_bin="$(dirname "$bin")/nodedb-interop-$root_tag"
if [ "$fresh" != "true" ] || [ ! -x "$pinned_bin" ]; then
    if ! ln -f "$bin" "$pinned_bin"; then
        echo "ensure-origin: could not link $bin to $pinned_bin; failing the interop suite" >&2
        exit 1
    fi
fi

echo "NODEDB_BIN=$pinned_bin" >> "$NEXTEST_ENV"
echo "ensure-origin: NODEDB_BIN=$pinned_bin (built from $origin_root)" >&2
