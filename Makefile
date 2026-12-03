SHELL := bash
.ONESHELL:
.SHELLFLAGS := -eu -o pipefail -c

ROOT_MODULE := github.com/gopherex/ws-proto
# Max major allowed. v2+ needs semantic import versioning (/vN in the module
# path), which we don't support yet — keep releases on v0/v1.
MAX_MAJOR := 1

.PHONY: help gen build-gen gen-example gen-rs fmt test test-ts test-rs test-swift test-kotlin test-kotlin-ios test-kmp-swift test-android release

help:
	@echo "make gen          - regenerate transport/*.pb.go via easyp"
	@echo "make build-gen    - build Go, Swift and Kotlin protoc plugins into bin/"
	@echo "make gen-example  - regenerate the golden example/"
	@echo "make test         - gofmt check + go vet + go test ./..."
	@echo "make test-ts      - build + test the npm workspaces"
	@echo "make gen-rs       - regenerate the Rust envelope and echo bindings"
	@echo "make test-rs      - Rust fmt, clippy, tests, wasm build, Go interoperability"
	@echo "make test-swift   - Swift tests against the Go interoperability server"
	@echo "make test-cpp     - native tests and WASM client in Firefox against Go"
	@echo "make test-kotlin  - Kotlin tests against the Go interoperability server"
	@echo "make test-kotlin-ios - shared Kotlin tests on iOS Simulator (macOS)"
	@echo "make test-kmp-swift - Swift/SKIE consumer against Go (macOS)"
	@echo "make test-android - compile and dex the Android consumer (Android SDK required)"
	@echo "make release      - interactive tag-driven release (all packages share one version)"

# --- codegen / build ---------------------------------------------------------

# Needs protoc-gen-go on PATH.
gen:
	easyp generate

build-gen:
	go build -o bin/protoc-gen-go-ws ./cmd/protoc-gen-go-ws
	go build -o bin/protoc-gen-ws-swift ./cmd/protoc-gen-ws-swift
	go build -o bin/protoc-gen-ws-kotlin ./cmd/protoc-gen-ws-kotlin

gen-example: build-gen
	cd example && PATH="$(CURDIR)/bin:$$PATH" easyp generate

gen-rs:
	packages/ws-proto-rs/generate.sh

fmt:
	gofmt -w .

# --- test --------------------------------------------------------------------

test:
	gofmt -l .
	go vet ./...
	go test -race ./...

test-ts:
	npm ci
	npm run -ws build
	npm run -ws test

test-rs:
	cd packages/ws-proto-rs
	cargo fmt --all --check
	cargo clippy --workspace --all-targets --all-features -- -D warnings
	cargo test --workspace --all-features
	cargo build -p ws-proto-echo --lib --target wasm32-unknown-unknown
	cargo build -p ws-proto-echo --lib --features otel --target wasm32-unknown-unknown
	tree="$$(cargo tree -p ws-proto-echo --features otel --target wasm32-unknown-unknown -e normal)"
	if grep -E ' (tokio|mio|socket2) v' <<< "$$tree"; then exit 1; fi
	../../scripts/with-mobile-server.sh cargo test -p ws-proto-echo --features otel --test interop -- --include-ignored

test-swift:
	scripts/with-mobile-server.sh swift test

.PHONY: test-cpp
test-cpp:
	scripts/test-cpp.sh

test-kotlin:
	scripts/with-mobile-server.sh packages/ws-proto-kotlin/gradlew -p packages/ws-proto-kotlin --no-daemon jvmTest

test-kotlin-ios:
	scripts/with-ios-simulator.sh scripts/with-mobile-server.sh packages/ws-proto-kotlin/gradlew -p packages/ws-proto-kotlin --no-daemon iosSimulatorArm64Test

test-kmp-swift:
	scripts/with-mobile-server.sh scripts/test-kmp-swift.sh

test-android:
	packages/ws-proto-kotlin/gradlew -p tests/android-consumer --no-daemon assembleDebug

# --- release -----------------------------------------------------------------
# One version drives everything: the Go module is tagged vX.Y.Z, both npm
# packages (@gopherex/ws-proto-transport, @gopherex/protoc-gen-ws-es) are
# bumped to the same X.Y.Z. Pushing the tag triggers .github/workflows/release.yml, which
# builds the protoc plugin binaries and publishes npm/Maven packages to GitHub Packages.
# SwiftPM uses the same tag, and the Kotlin publication receives the tag version.
release:
	@set -euo pipefail
	cd "$$(git rev-parse --show-toplevel)"

	if [ -n "$$(git status --porcelain)" ]; then
	  echo "✗ Working tree is not clean — commit or stash first:"
	  git status --short
	  exit 1
	fi

	cur="$$(git tag -l 'v[0-9]*.[0-9]*.[0-9]*' | sed 's/^v//' | sort -t. -k1,1n -k2,2n -k3,3n | tail -1)"
	cur="$${cur:-0.0.0}"
	head="$$(git rev-parse --short HEAD)"
	echo "Latest release: v$$cur    HEAD: $$head"
	echo
	echo "  1) bump version"
	echo "  2) recreate last tag (v$$cur) on HEAD   [force]"
	echo "  3) cancel"
	read -r -p "> " action

	set_npm_version() { # $1 = version (without v); bumps both npm workspaces + lockfile and the Rust workspace
	  npm version "$$1" --no-git-tag-version --workspaces >/dev/null
	  sed -i.bak -E '/^\[workspace.package\]/,/^\[/ s/^version = "[^"]*"/version = "'"$$1"'"/; s/^(ws-proto(-frame)? = \{ version = )"[^"]*"/\1"'"$$1"'"/' packages/ws-proto-rs/Cargo.toml
	  rm packages/ws-proto-rs/Cargo.toml.bak
	  (cd packages/ws-proto-rs && cargo update --workspace --offline >/dev/null)
	}

	case "$$action" in
	1)
	  IFS=. read -r MA MI PA <<< "$$cur"
	  echo
	  echo "  1) major  -> v$$((MA+1)).0.0"
	  echo "  2) minor  -> v$$MA.$$((MI+1)).0"
	  echo "  3) patch  -> v$$MA.$$MI.$$((PA+1))"
	  read -r -p "> " comp
	  case "$$comp" in
	    1) MA=$$((MA+1)); MI=0; PA=0 ;;
	    2) MI=$$((MI+1)); PA=0 ;;
	    3) PA=$$((PA+1)) ;;
	    *) echo "Aborted."; exit 0 ;;
	  esac
	  if [ "$$MA" -gt "$(MAX_MAJOR)" ]; then
	    echo "✗ v$$MA requires semantic import versioning (/v$$MA in the module path)."
	    echo "  Not supported yet — stay on v0/v1."
	    exit 1
	  fi
	  new="$$MA.$$MI.$$PA"
	  echo
	  echo "Release v$$new — will:"
	  echo "  - set version $$new in both npm packages (+ lockfile) and the Rust workspace (+ Cargo.lock)"
	  echo "  - commit 'chore(release): publish v$$new'"
	  echo "  - create tag v$$new and push HEAD + tag (triggers CI release)"
	  read -r -p "Type 'yes' to proceed: " ok
	  [ "$$ok" = "yes" ] || { echo "Aborted."; exit 0; }

	  set_npm_version "$$new"
	  git add -A
	  git diff --cached --quiet || git commit -m "chore(release): publish v$$new"
	  git tag -a "v$$new" -m "v$$new"
	  git push origin HEAD
	  git push origin "v$$new"
	  echo "✓ Released v$$new."
	  ;;
	2)
	  if [ "$$cur" = "0.0.0" ] && ! git tag -l 'v0.0.0' | grep -q .; then
	    echo "✗ No release tag to recreate."; exit 1
	  fi
	  echo
	  echo "Will DELETE and recreate tag v$$cur on $$head, then force-push."
	  read -r -p "Type 'yes' to proceed: " ok
	  [ "$$ok" = "yes" ] || { echo "Aborted."; exit 0; }
	  git tag -d "v$$cur" 2>/dev/null || true
	  git push origin ":refs/tags/v$$cur" 2>/dev/null || true
	  git tag -a "v$$cur" -m "v$$cur"
	  git push origin --force "v$$cur"
	  echo "✓ Recreated v$$cur on $$head."
	  ;;
	*)
	  echo "Cancelled."
	  ;;
	esac
