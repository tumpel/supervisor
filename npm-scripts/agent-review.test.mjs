import assert from "node:assert/strict";
import { test } from "node:test";
import { approves, docsOnly, humanApproval, latestReview } from "./agent-review.mjs";

const reviewer = { login: "tumpel-dev[bot]" };

test("approves the comment the reviewer posts on its own pull request when its verdict header is approve", () => {
  assert.equal(approves({ user: reviewer, state: "COMMENTED", body: "Verdict: APPROVED\n\nNo blockers." }), true);
  assert.equal(
    approves({ user: reviewer, state: "COMMENTED", body: "**Verdict: APPROVE.** Posted as a comment." }),
    true,
  );
  assert.equal(approves({ user: reviewer, state: "APPROVED", body: "" }), true);
});

test("leaves the status alone for changes requested, a plain comment or another reviewer", () => {
  assert.equal(approves({ user: reviewer, state: "COMMENTED", body: "Verdict: CHANGES_REQUESTED" }), false);
  assert.equal(
    approves({ user: reviewer, state: "COMMENTED", body: "Verdict: CHANGES_REQUESTED\n\n> Verdict: approve" }),
    false,
  );
  assert.equal(approves({ user: reviewer, state: "COMMENTED", body: "I approve. Verdict: approve" }), false);
  assert.equal(approves({ user: reviewer, state: "COMMENTED", body: null }), false);
  assert.equal(approves({ user: reviewer, state: "CHANGES_REQUESTED", body: "Verdict: approve" }), false);
  assert.equal(approves({ user: { login: "other-app[bot]" }, state: "APPROVED", body: "" }), false);
  assert.equal(approves({ user: { login: "someone" }, state: "COMMENTED", body: "Verdict: approve" }), false);
});

test("judges the reviewer's last review of the head commit", () => {
  const reviews = [
    { user: reviewer, commit_id: "head", state: "APPROVED" },
    { user: reviewer, commit_id: "head", state: "COMMENTED", body: "Verdict: CHANGES_REQUESTED" },
    { user: { login: "someone" }, commit_id: "head", state: "APPROVED" },
    { user: reviewer, commit_id: "old", state: "APPROVED" },
  ];
  assert.equal(latestReview(reviews, "head").state, "COMMENTED");
  assert.equal(latestReview(reviews, "new"), undefined);
});

test("counts a pull request as docs only when every file, old name included, is under doc or markdown", () => {
  assert.equal(docsOnly([{ filename: "doc/adr/011.md" }, { filename: "AGENTS.md" }, { filename: "doc/a.svg" }]), true);
  assert.equal(docsOnly([{ filename: "doc/a.md" }, { filename: "src/a.ts" }]), false);
  assert.equal(docsOnly([{ filename: "doc/a.ts", previous_filename: "src/a.ts" }]), false);
});

test("takes a maintainer's approval of the head commit as the human review", () => {
  const human = { login: "someone", type: "User" };
  const bot = { login: "tumpel-dev[bot]", type: "Bot" };
  const reviews = [
    { user: human, author_association: "COLLABORATOR", commit_id: "old", state: "APPROVED" },
    { user: human, author_association: "NONE", commit_id: "head", state: "APPROVED" },
    { user: bot, author_association: "NONE", commit_id: "head", state: "APPROVED" },
    { user: human, author_association: "MEMBER", commit_id: "head", state: "COMMENTED" },
  ];
  assert.equal(humanApproval(reviews, "head"), undefined);
  reviews.push({ user: human, author_association: "OWNER", commit_id: "head", state: "APPROVED" });
  assert.equal(humanApproval(reviews, "head").author_association, "OWNER");
});
