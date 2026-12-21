import assert from "node:assert/strict";
import { test } from "node:test";
import { openapiPin, releaseManifest, schemasPin } from "./release.mjs";

test("the protocol pins read the release tarball versions and refuse any other source", () => {
  const openapi = (url) => openapiPin(JSON.stringify({ dependencies: { "@tumpel/openapi": url } }));
  assert.equal(
    openapi("https://github.com/tumpel/protocol/releases/download/v2.0.0-rc.53/tumpel-openapi-2.0.0-rc.53.tgz"),
    "2.0.0-rc.53",
  );
  assert.throws(() => openapi("github:tumpel/protocol#v2.0.0-rc.53"), /pins no @tumpel\/openapi release tarball/);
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

test("the release manifest names the channel and guest protocol the supervisor implements, not the pinned protocol's newest", () => {
  const manifest = (channelSource) =>
    releaseManifest({
      version: "1.2.0-rc.3",
      api: "1.0.0-rc.86",
      channelSource,
      ChannelProtocol: { Oldest: 39, Version: 46 },
      GuestProtocol: { Oldest: 9, Version: 14 },
      supervisor: { sha256: "a".repeat(64), sizeBytes: 1024 },
    });
  assert.deepEqual(
    manifest("pub enum Ask {}\npub const CHANNEL_VERSION: u16 = 45;\npub const GUEST_PROTOCOL_VERSION: u16 = 13;\n"),
    {
      supervisorVersion: "1.2.0-rc.3",
      tumpelApiVersion: "1.0.0-rc.86",
      channelProtocolOldest: 39,
      channelProtocolVersion: 45,
      guestProtocolOldest: 9,
      guestProtocolVersion: 13,
      binaries: [{ architecture: "Amd64", sha256: "a".repeat(64), sizeBytes: 1024 }],
    },
  );
  assert.throws(
    () => manifest("pub const CHANNEL_VERSION: u16 = 47;\npub const GUEST_PROTOCOL_VERSION: u16 = 13;\n"),
    /outside/,
  );
  assert.throws(
    () => manifest("pub const CHANNEL_VERSION: u16 = 45;\npub const GUEST_PROTOCOL_VERSION: u16 = 15;\n"),
    /guest protocol 15, outside/,
  );
  assert.throws(() => manifest("pub enum Ask {}\n"), /names no CHANNEL_VERSION/);
  assert.throws(() => manifest("pub const CHANNEL_VERSION: u16 = 45;\n"), /names no GUEST_PROTOCOL_VERSION/);
});
