<p align="center"><img src="doc/assets/mascot.svg" alt="The tumpel salamander" width="160"></p>

# tumpel supervisor

The tumpel host supervisor. It enrols a Linux machine with KVM as a tumpel host, boots Firecracker boxes and runs coding agent turns for the control plane.

## Crates

- `tumpel-supervisor`: the host binary.
- `tumpel-guest`: the agent inside each box, shipped inside the supervisor on its guest drive.
- `tumpel-channel`: the wire protocol between the control plane and a supervisor.

The API types come from `tumpel-protocol`, generated at build time from the `openapi.json` that [tumpel/protocol](https://github.com/tumpel/protocol) releases.

## Install and enrol

A host installs either a stable release or a release candidate. Both are GitHub releases. Set `version` to a stable release such as `0.3.0` or a release candidate such as `0.3.0-rc.12`, then download that release's binary and check it:

```sh
version=0.3.0
base=https://github.com/tumpel/supervisor/releases/download/v$version
curl -fL -O "$base/tumpel-supervisor-x86_64-linux" -O "$base/tumpel-supervisor-x86_64-linux.sha256"
sha256sum -c tumpel-supervisor-x86_64-linux.sha256
install -m 0755 tumpel-supervisor-x86_64-linux ./tumpel-supervisor
```

The [releases page](https://github.com/tumpel/supervisor/releases) lists every version; the release candidates are its pre-releases.

Mint an enrolment token on your own machine and pipe it to the installer on the host. Run the installer as the user that will own the boxes, never as root:

```sh
tumpel host mint-token --expires-in 600 | ssh <host> ./tumpel-supervisor install --endpoint <supervisor API url> --token-file -
```

`tumpel host mint-token` also prints the install command with that address filled in.

An enrolled host updates itself to the supervisor its control plane stage pins, stable or release candidate, so a development host follows the release candidate its stage pins.

## Restart and stop

Each box runs in its own systemd user scope, `tumpel-box<k>.scope`, outside the `tumpel-supervisor` unit, and systemd holds the box's connections while it runs. Each new box scope runs under `tumpel-boxes.slice`, and the supervisor writes that slice unit with `MemoryMax` at the memory of the host less 4,096 MiB. An out-of-memory kill the cap triggers stays inside the boxes and spares the supervisor and host services. Each new box scope also sets `MemorySwapMax=0`, so the memory of its box never goes to swap. A box scope that already runs keeps its own slice and swap settings until its box exits. Install and the update refuse a user manager that runs without the memory controller. Restarting the user manager to add it stops every box scope, so drain the host before you restart the user manager. `install` asks for the same restart when the supervisor's services cannot open `/dev/kvm`. A restart of the unit, a rerun of `install`, a stop and start or a crash leaves the boxes running, and the next start takes them over. After a restart, each running turn continues where it was. After a crash, a turn that was running fails and the control plane offers it again, and its box stays warm for the next turn. The next start stops every box it cannot take over. A stopped unit leaves its boxes running until it starts again. To end every box, run `systemctl --user stop 'tumpel-box*.scope'`.

## Echo

`run --echo` is a supervisor that starts no boxes and calls no model: it echoes each prompt back as the transcript of its turn. It connects, queues and reports like any host, with one slot. It needs no KVM, root or systemd, so it runs as an ordinary process with a state directory of its own. On a machine that also has a real supervisor, run the echo as a user of its own: a plain `run` without `--echo` takes over the box scopes, the supervisor unit and the default data directory of its user, and would end the real supervisor's boxes.

```sh
export TUMPEL_SUPERVISOR_DIR=<a new directory>
tumpel-supervisor enrol --endpoint <supervisor API url> --token-file <file>
tumpel-supervisor run --echo
```

| Input | What the echo does |
| --- | --- |
| any prompt | Each line comes back as one transcript line, then the turn ends as done. |
| a prompt that starts with `wait` | The same lines come back, then the turn stays open. |
| a steer in an open turn | It comes back as a line. The steer `end` also ends the turn as done. |
| a stop in an open turn | The turn ends as stopped. |
| the prompt `fail` | The turn fails with `HarnessExited` and `echo: fail`. |

Use a persona on Claude Code, because the echo writes Claude Code's transcript lines. The echo never updates itself.

## Releases

Only a change to a shipped file makes a new version: a crate source, a Cargo manifest, `package.json`, the toolchain or the guest drive build. Docs, tests and CI never do. The conventional commits that changed shipped files since the latest stable tag pick the next version: a breaking change bumps major, `feat` bumps minor, and `fix` or `perf` bumps patch. Other types ride along with the next release.

- Release candidate: a push to `main` with such a change publishes the GitHub pre-release `vX.Y.Z-rc.N`, where `N` counts the commits since the latest stable tag.
- Stable release: a person runs the `promote` workflow and names one release candidate. It tags that commit `vX.Y.Z` and publishes the GitHub release as Latest. To ship several changes together, merge them and promote the last release candidate.

Every release attaches `tumpel-supervisor-x86_64-linux`, `tumpel-guest-x86_64-linux`, their `.sha256` files and `release.json`, which names the version, the protocol windows and the sha256 of the supervisor.

A failed run is rerun as it is and releases the same version. A rerun reuses the stable tag and finishes a draft release, and a published release is never overwritten.

## Development

```sh
just install
just check
just test
```

Push a branch and read the Rust check results on the pull request. The release workflow builds the static guest and supervisor.

The KVM host tests require a CI runner with KVM, a TAP device, test images and a dedicated systemd user manager that runs no supervisor. The standard PR job runs the workspace tests and checks the host tests with Clippy.

## Licence

Apache-2.0. See `LICENSE` and `NOTICE`.
