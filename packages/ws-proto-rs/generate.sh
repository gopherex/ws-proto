#!/usr/bin/env bash
# Regenerates the committed Rust outputs: the wire envelope (ws-proto-frame) and the echo schema the tests use.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT

cargo build --quiet --manifest-path "$here/Cargo.toml" -p protoc-gen-ws-rs
plugins="$here/target/debug"

generate() {
  local schema=$1 out=$2 config=$3
  rm -rf "$scratch/schema" && mkdir -p "$scratch/schema"
  cp -r "$schema" "$scratch/schema/"
  printf '%s\n' "$config" > "$scratch/schema/easyp.gen.yaml"
  (cd "$scratch/schema" && PATH="$plugins:$PATH" easyp generate)
  rm -rf "$out" && mkdir -p "$out"
  cp -r "$scratch/schema/gen/." "$out/"
}

generate "$root/transport" "$here/ws-proto-frame/src/gen" 'version: v1
generate:
  paths: [transport]
plugins:
  - name: prost
    out: gen
    opts:
      bytes: "."
      btree_map: "."
  - name: prost-crate
    out: gen
    opts:
      no_features: true'

generate "$root/example/proto" "$here/tests/echo/src/gen" 'version: v1
generate:
  paths: [proto]
plugins:
  - name: prost
    out: gen
    opts:
      btree_map: "."
  - name: ws-rs
    out: gen
  - name: prost-crate
    out: gen
    opts:
      no_features: true'
