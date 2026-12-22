import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";

const REVIEWER = "tumpel-dev[bot]";
const VERDICT_HEADER = /^\W*verdict:\W*(\w+)/i;
const DOC = /^doc\/|\.md$/;
const MAINTAINER = ["OWNER", "MEMBER", "COLLABORATOR"];

export const docsOnly = (files) =>
  files.every((file) => [file.filename, file.previous_filename ?? file.filename].every((name) => DOC.test(name)));

export const humanApproval = (reviews, sha) =>
  reviews.find(
    (review) =>
      review.commit_id === sha &&
      review.state === "APPROVED" &&
      review.user.type !== "Bot" &&
      MAINTAINER.includes(review.author_association),
  );

export const approves = (review) => {
  if (review.user.login !== REVIEWER) return false;
  if (review.state === "APPROVED") return true;
  if (review.state !== "COMMENTED") return false;
  const header = (review.body ?? "").trim().split("\n")[0];
  return /^approved?$/i.test(header.match(VERDICT_HEADER)?.[1] ?? "");
};

export const latestReview = (reviews, sha) =>
  reviews.filter((review) => review.commit_id === sha && review.user.login === REVIEWER).at(-1);

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const { GITHUB_REPOSITORY: repository, PULL: pull } = process.env;
  const gh = (...args) => JSON.parse(execFileSync("gh", ["api", ...args], { encoding: "utf8" }));
  const mark = (sha, state, description, ...extra) =>
    gh(
      `repos/${repository}/statuses/${sha}`,
      "-f",
      `state=${state}`,
      "-f",
      "context=agent-review",
      "-f",
      `description=${description}`,
      ...extra,
    );
  const sha = gh(`repos/${repository}/pulls/${pull}`).head.sha;
  const reviews = gh("--paginate", "--slurp", `repos/${repository}/pulls/${pull}/reviews`).flat();
  const files = execFileSync(
    "gh",
    ["api", "--paginate", "--jq", ".[] | {filename, previous_filename}", `repos/${repository}/pulls/${pull}/files`],
    { encoding: "utf8" },
  )
    .split("\n")
    .filter(Boolean)
    .map((line) => JSON.parse(line));
  if (docsOnly(files)) {
    const approval = humanApproval(reviews, sha);
    if (approval) {
      mark(sha, "success", `Docs approved by ${approval.user.login}`, "-f", `target_url=${approval.html_url}`);
    }
  } else {
    if (!gh(`repos/${repository}/commits/${sha}/statuses`).some((status) => status.context === "agent-review")) {
      mark(sha, "pending", "Waiting for agent review");
    }
    const review = latestReview(reviews, sha);
    if (review && approves(review)) {
      mark(sha, "success", `Approved by ${REVIEWER}`, "-f", `target_url=${review.html_url}`);
    }
  }
}
