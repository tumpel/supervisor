import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";

const REVIEWER = "tumpel-dev[bot]";
const VERDICT_HEADER = /^\W*verdict:\W*(\w+)/i;
const DOC = /\.md$|^docs?\/.*\.(png|svg)$/;
const MAINTAINER = ["OWNER", "MEMBER", "COLLABORATOR"];
const VERDICT = { APPROVED: "success", CHANGES_REQUESTED: "failure" };

export const touchedFiles = (range, cwd) => {
  const log = (...merges) => {
    const args = ["log", "--format=", "--name-only", "--no-renames", "-z", ...merges, range];
    return execFileSync("git", args, { cwd, encoding: "utf8", maxBuffer: Infinity }).split("\0").filter(Boolean);
  };
  return [...log("--remerge-diff"), ...log("--min-parents=3", "-m")];
};

export const docsOnly = (files) => files.every((file) => DOC.test(file));

export const humanVerdict = (review) =>
  review.user.type !== "Bot" && MAINTAINER.includes(review.author_association) ? VERDICT[review.state] : undefined;

export const agentVerdict = (review) => {
  if (review.user.login !== REVIEWER) return undefined;
  if (review.state !== "COMMENTED") return VERDICT[review.state];
  const word = (review.body ?? "").trim().split("\n")[0].match(VERDICT_HEADER)?.[1];
  if (!word) return undefined;
  return /^approved?$/i.test(word) ? "success" : "failure";
};

export const latestVerdict = (reviews, sha, verdict) =>
  reviews.findLast((review) => review.commit_id === sha && verdict(review));

export const keeps = (current, state) =>
  current?.state === state ||
  (state !== "success" && ["failure", "error"].includes(current?.state) && current.creator?.login === REVIEWER);

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const { GITHUB_REPOSITORY: repository, SHA: sha } = process.env;
  const run = (command, ...args) => execFileSync(command, args, { encoding: "utf8", maxBuffer: Infinity });
  const gh = (...args) => JSON.parse(run("gh", "api", ...args));
  const list = (path) => gh("--paginate", "--slurp", `repos/${repository}/${path}`).flat();
  const judge = (pull) => {
    run("git", "fetch", "--quiet", "origin", "main", sha);
    const docs = docsOnly(touchedFiles(`origin/main..${sha}`));
    const verdict = docs ? humanVerdict : agentVerdict;
    const review = latestVerdict(list(`pulls/${pull.number}/reviews`), sha, verdict);
    if (!review) return ["pending", `Waiting for ${docs ? "a maintainer's approval" : "agent review"}`, pull.html_url];
    const state = verdict(review);
    const outcome = state === "success" ? "Approved by" : "Changes requested by";
    return [state, `${outcome} ${review.user.login}`, review.html_url];
  };
  const [pull, other] = list("pulls?state=open&per_page=100").filter((open) => open.head.sha === sha);
  if (pull) {
    const [state, description, url] = other
      ? ["pending", "Several open pull requests share this commit", pull.html_url]
      : judge(pull);
    const current = list(`commits/${sha}/statuses?per_page=100`).find((status) => status.context === "agent-review");
    if (!keeps(current, state)) {
      gh(
        `repos/${repository}/statuses/${sha}`,
        "-f",
        `state=${state}`,
        "-f",
        "context=agent-review",
        "-f",
        `description=${description}`,
        "-f",
        `target_url=${url}`,
      );
    }
  }
}
