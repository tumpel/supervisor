# Agent rules

Always follow `rules/errors.md` and `rules/coding-standards.md`.

- When writing Rust, follow `rules/rust.md`.
- When writing or changing a test, follow `rules/tests.md`.
- When committing or opening a pull request, follow `rules/commits-and-prs.md`.
- When writing text a user reads, docs, an issue or a PR body, follow `rules/writing.md`.
- When decoding control-plane messages or changing release handoffs, follow `rules/unknown-values.md`.
- No comments in code.
- The API types come from `tumpel-protocol`, which progenitor generates at build time from the `openapi.json` of the pinned tumpel/protocol release. Change them in tumpel/protocol, release it, then bump the pin.
- Pin a tumpel/protocol release in `package.json` as its `@tumpel/openapi` and `@tumpel/schemas` release tarballs. `package-lock.json` holds their digests, and `just pins` refuses two different releases.
- Each frozen channel version comes from an `@tumpel/openapi-channel-N` tarball, the last release whose newest channel was N.

## Commands

- `just install` installs dependencies.
- Never run `cargo build`, `cargo test`, `cargo clippy` or `cargo check` locally, including through recipes. Push your branch, let CI run Rust checks in a release profile, and read the results on the pull request.
- `just check` checks lint, pins and formatting. `just fmt` formats.
- `just test` runs the release script tests.
- Releases are mechanical; never bump a version, tag or publish by hand. A merge to `main` that changes a shipped file publishes a GitHub pre-release `vX.Y.Z-rc.N`, versioned from the conventional commit types (breaking major, `feat` minor, `fix` and `perf` patch). Only the manual `promote` workflow ships a release candidate as the stable GitHub release `vX.Y.Z`. A rerun releases the same version.
