export TUMPEL_TARGET := env("TUMPEL_TARGET", "x86_64-unknown-linux-gnu")

default:
    @just --list

install:
    npm ci --no-audit --no-fund

lint:
    npx biome check .
    node npm-scripts/comments-check.mjs
    node npm-scripts/secrets-check.mjs

pins:
    node npm-scripts/release.mjs pins

fmt-check:
    cargo fmt --all --check

check: lint pins fmt-check

fmt:
    npx biome check --write .
    cargo fmt --all

test:
    node --test npm-scripts/release.test.mjs

host-test:
    cargo test -p tumpel-supervisor --features host-tests --profile ci -- --test-threads=1

guest-build:
    RUSTFLAGS="-C target-feature=+crt-static" cargo build --release -p tumpel-guest --target {{TUMPEL_TARGET}}

guest-drive:
    node npm-scripts/guest-drive.mjs

supervisor-build: guest-build guest-drive
    TUMPEL_GUEST_DRIVE="$PWD/.tmp/guest-drive/{{TUMPEL_TARGET}}.squashfs" RUSTFLAGS="-C target-feature=+crt-static" cargo build --release -p tumpel-supervisor --target {{TUMPEL_TARGET}}
