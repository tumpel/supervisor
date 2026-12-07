default:
    @just --list

install:
    npm ci --no-audit --no-fund

lint:
    npm run lint
    npm run comments:check
    npm run secrets:check

check-docs: lint

check: checks clippy

checks:
    npm run check

clippy:
    cargo clippy --workspace --all-targets --profile ci -- -D warnings

fmt:
    npm run fix

test:
    node --test npm-scripts/release.test.mjs
    cargo test --workspace --profile ci

supervisor-build:
    npm run supervisor:build
