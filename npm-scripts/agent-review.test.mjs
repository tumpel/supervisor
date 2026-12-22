import assert from "node:assert/strict";
import { test } from "node:test";
import { agentVerdict, docsOnly, humanVerdict, keeps, latestVerdict } from "./agent-review.mjs";

const reviewer = { login: "tumpel-dev[bot]", type: "Bot" };
const human = { login: "someone", type: "User" };

test("passes the comment the reviewer posts on its own pull request when its verdict header is approve", () => {
  assert.equal(agentVerdict({ user: reviewer, state: "COMMENTED", body: "Verdict: APPROVED\n\nNone." }), "success");
  assert.equal(agentVerdict({ user: reviewer, state: "COMMENTED", body: "**Verdict: APPROVE.** Note." }), "success");
  assert.equal(agentVerdict({ user: reviewer, state: "APPROVED", body: "" }), "success");
});

test("fails on any other verdict from the reviewer", () => {
  assert.equal(agentVerdict({ user: reviewer, state: "COMMENTED", body: "Verdict: no\nVerdict: approve" }), "failure");
  assert.equal(agentVerdict({ user: reviewer, state: "COMMENTED", body: "Verdict: not approved" }), "failure");
  assert.equal(agentVerdict({ user: reviewer, state: "CHANGES_REQUESTED", body: "Verdict: approve" }), "failure");
});

test("reads no verdict from a plain comment, a dismissed review or another reviewer", () => {
  assert.equal(agentVerdict({ user: reviewer, state: "COMMENTED", body: "I approve. Verdict: approve" }), undefined);
  assert.equal(agentVerdict({ user: reviewer, state: "COMMENTED", body: null }), undefined);
  assert.equal(agentVerdict({ user: reviewer, state: "DISMISSED", body: "Verdict: approve" }), undefined);
  assert.equal(agentVerdict({ user: { login: "other-app[bot]" }, state: "APPROVED", body: "" }), undefined);
  assert.equal(agentVerdict({ user: human, state: "COMMENTED", body: "Verdict: approve" }), undefined);
});

test("judges the last verdict on the head commit and skips the replies after it", () => {
  const approval = { user: reviewer, commit_id: "head", state: "COMMENTED", body: "Verdict: approve" };
  const changes = { user: reviewer, commit_id: "head", state: "COMMENTED", body: "Verdict: changes" };
  const reply = { user: reviewer, commit_id: "head", state: "COMMENTED", body: "" };
  const old = { user: reviewer, commit_id: "old", state: "APPROVED" };
  assert.equal(latestVerdict([approval, changes, reply, old], "head", agentVerdict), changes);
  assert.equal(latestVerdict([changes, approval, reply, old], "head", agentVerdict), approval);
  assert.equal(latestVerdict([approval, old], "new", agentVerdict), undefined);
});

test("moves the status with the verdict and keeps only the reviewer's own failure or error", () => {
  const workflow = { login: "github-actions[bot]" };
  assert.equal(keeps(undefined, "pending"), false);
  assert.equal(keeps({ state: "success", creator: reviewer }, "pending"), false);
  assert.equal(keeps({ state: "success", creator: workflow }, "failure"), false);
  assert.equal(keeps({ state: "failure", creator: workflow }, "pending"), false);
  assert.equal(keeps({ state: "failure", creator: workflow }, "failure"), true);
  assert.equal(keeps({ state: "error", creator: reviewer }, "pending"), true);
  assert.equal(keeps({ state: "error", creator: reviewer }, "failure"), true);
  assert.equal(keeps({ state: "error", creator: reviewer }, "success"), false);
});

test("counts a pull request as docs only when every file is markdown or an image under doc", () => {
  assert.equal(docsOnly(["doc/adr/011.md", "AGENTS.md", "doc/assets/mascot.svg", "docs/a.png"]), true);
  assert.equal(docsOnly(["doc/a.md", "src/a.ts"]), false);
  assert.equal(docsOnly(["doc/personas/proof/settings.json"]), false);
  assert.equal(docsOnly(["src/logo.svg"]), false);
});

test("takes only a maintainer's own approval as the human review", () => {
  assert.equal(humanVerdict({ user: human, author_association: "OWNER", state: "APPROVED" }), "success");
  assert.equal(humanVerdict({ user: human, author_association: "OWNER", state: "DISMISSED" }), undefined);
  assert.equal(humanVerdict({ user: human, author_association: "MEMBER", state: "COMMENTED" }), undefined);
  assert.equal(humanVerdict({ user: human, author_association: "NONE", state: "APPROVED" }), undefined);
  assert.equal(humanVerdict({ user: reviewer, author_association: "OWNER", state: "APPROVED" }), undefined);
});
