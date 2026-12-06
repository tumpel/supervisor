import assert from "node:assert/strict";
import { test } from "node:test";
import { releaseManifest, schemasPin, tumpelApiPin } from "./release.mjs";

test("the protocol pins read an exact crates.io pin and refuse a git dependency", () => {
  assert.equal(tumpelApiPin('sendfd = "0.4.5"\ntumpel-api = "=0.8.5"\n'), "0.8.5");
  assert.equal(tumpelApiPin('tumpel-api = "=0.21.0-rc.14"\n'), "0.21.0-rc.14");
  assert.throws(
    () => tumpelApiPin('tumpel-api = { git = "https://github.com/tumpel/protocol", tag = "v0.21.0-rc.14" }\n'),
    /a git dependency is refused/,
  );
  const schemas = (url) => schemasPin(JSON.stringify({ dependencies: { "@tumpel/schemas": url } }));
  assert.equal(
    schemas("https://github.com/tumpel/protocol/releases/download/v0.8.5/tumpel-schemas-0.8.5.tgz"),
    "0.8.5",
  );
  assert.equal(
    schemas("https://github.com/tumpel/protocol/releases/download/v0.21.0-rc.14/tumpel-schemas-0.21.0-rc.14.tgz"),
    "0.21.0-rc.14",
  );
});

test("the release manifest names the channel the supervisor implements, not the pinned protocol's newest", () => {
  const manifest = (channelSource) =>
    releaseManifest({
      version: "1.2.0-rc.3",
      api: "1.0.0-rc.86",
      channelSource,
      ChannelProtocol: { Oldest: 39, Version: 46 },
      GuestProtocol: { Oldest: 9, Version: 14 },
      supervisor: { sha256: "a".repeat(64), sizeBytes: 1024 },
    });
  assert.deepEqual(manifest("pub enum Ask {}\npub const CHANNEL_VERSION: u16 = 45;\n"), {
    supervisorVersion: "1.2.0-rc.3",
    tumpelApiVersion: "1.0.0-rc.86",
    channelProtocolOldest: 39,
    channelProtocolVersion: 45,
    guestProtocolOldest: 9,
    guestProtocolVersion: 14,
    binaries: [{ architecture: "Amd64", sha256: "a".repeat(64), sizeBytes: 1024 }],
  });
  assert.throws(() => manifest("pub const CHANNEL_VERSION: u16 = 47;\n"), /outside/);
  assert.throws(() => manifest("pub enum Ask {}\n"), /names no CHANNEL_VERSION/);
});
