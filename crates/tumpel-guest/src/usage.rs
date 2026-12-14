use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File};
use std::io::{BufRead, BufReader, ErrorKind, Read};
use std::path::{Path, PathBuf};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tumpel_api::types::{GuestHarnessProtocol, GuestMetric, MetricKind, QuotaWindow, TokenKind};

const TOKENS: (&str, &str, &str) = (
    "turn.tokens",
    "{token}",
    "Tokens the harness reported a turn used, by kind",
);
const COST: (&str, &str, &str) = (
    "turn.cost",
    "uUSD",
    "What the harness reported a turn cost, in micro-US-dollars",
);
const CLAUDE_QUOTA: (&str, &str, &str) = (
    "claude.quota.used",
    "%",
    "Percentage of the Claude plan window used at the turn's last reading",
);
const CODEX_QUOTA: (&str, &str, &str) = (
    "codex.quota.used",
    "%",
    "Percentage of the Codex plan window used at the turn's last reading",
);
const WINDOWS: [(&str, QuotaWindow); 6] = [
    ("five_hour", QuotaWindow::FiveHour),
    ("seven_day", QuotaWindow::SevenDay),
    ("seven_day_opus", QuotaWindow::SevenDayOpus),
    ("seven_day_sonnet", QuotaWindow::SevenDaySonnet),
    ("seven_day_overage_included", QuotaWindow::SevenDayOverageIncluded),
    ("overage", QuotaWindow::Overage),
];

pub const CODEX_LIMITS_FILE: &str = "/var/lib/tumpel/codex-limits.json";
pub const VIBE_EXPORT_DIR: &str = "/var/lib/tumpel/vibe-export";
pub const VIBE_EXPORT_FILE: &str = "/var/lib/tumpel/vibe-export/export.json";

struct QuotaReading {
    percent: f64,
    resets_at: DateTime<Utc>,
}

fn claude_reading(window: &Value, field: &str, refused: bool) -> Result<QuotaReading, String> {
    let percent = if refused {
        100.0
    } else {
        window
            .get("utilization")
            .and_then(Value::as_f64)
            .filter(|value| *value >= 0.0)
            .ok_or_else(|| {
                format!("rate_limit_event field {field}.utilization must be a nonnegative number to report Claude plan quota")
            })?
            .min(1.0) * 100.0
    };
    let resets_at = window
        .get("resetsAt")
        .and_then(Value::as_i64)
        .and_then(|seconds| DateTime::from_timestamp(seconds, 0))
        .ok_or_else(|| {
            format!("rate_limit_event field {field}.resetsAt must be whole Unix seconds convertible to ISO 8601 to report Claude plan quota")
        })?;
    Ok(QuotaReading { percent, resets_at })
}

fn claude_quota(
    info: &Value,
    refused: bool,
    warning: &mut Option<String>,
    plan_limit_resets_at: &mut Option<DateTime<Utc>>,
) -> Result<BTreeMap<QuotaWindow, QuotaReading>, String> {
    let mut readings = BTreeMap::new();
    let unknown = || "Claude Code reported an unknown plan window".to_owned();
    let top_level = info.get("rateLimitType").and_then(Value::as_str);
    let refusal = if refused {
        let reading = claude_reading(info, "rate_limit_info", true)?;
        *plan_limit_resets_at = Some(reading.resets_at);
        Some(reading)
    } else {
        None
    };
    if !refused && (info.get("unifiedWindows").is_some() || top_level.is_none()) {
        let windows = info.get("unifiedWindows").and_then(Value::as_object).ok_or(
            "rate_limit_event field rate_limit_info.unifiedWindows must be an object to report Claude plan quota",
        )?;
        for (name, value) in windows {
            if let Some((_, window)) = WINDOWS.into_iter().find(|(key, _)| key == name) {
                readings.insert(window, claude_reading(value, &format!("unifiedWindows.{name}"), false)?);
            } else {
                warning.get_or_insert_with(unknown);
            }
        }
    }
    if let Some(name) = top_level {
        if let Some((_, window)) = WINDOWS.into_iter().find(|(key, _)| *key == name) {
            if let Some(reading) = refusal {
                readings.insert(window, reading);
            } else if info.get("utilization").is_some_and(|value| !value.is_null()) {
                readings.insert(window, claude_reading(info, "rate_limit_info", false)?);
            }
        } else {
            warning.get_or_insert_with(unknown);
        }
    }
    Ok(readings)
}

#[derive(Deserialize)]
struct CodexHookInput {
    transcript_path: PathBuf,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum RolloutLine {
    EventMsg {
        payload: RolloutEvent,
    },
    #[serde(other)]
    Other,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum RolloutEvent {
    TaskStarted {
        turn_id: String,
    },
    TokenCount {
        rate_limits: Option<CodexRateLimits>,
    },
    TaskComplete {
        turn_id: String,
        error: Option<CodexTurnError>,
    },
    #[serde(other)]
    Other,
}

#[derive(Deserialize)]
struct CodexTurnError {
    codex_error_info: Option<Value>,
}

#[derive(Default, Deserialize, Serialize)]
struct CodexLimits {
    rate_limits: Option<CodexRateLimits>,
    codex_error_info: Option<Value>,
}

#[derive(Deserialize, Serialize)]
struct CodexRateLimits {
    primary: Option<CodexWindow>,
    secondary: Option<CodexWindow>,
}

#[derive(Deserialize, Serialize)]
struct CodexWindow {
    used_percent: f64,
    window_minutes: Option<u64>,
    resets_at: Option<i64>,
}

pub fn install_codex_hook() -> Result<(), String> {
    let dir = "/etc/codex";
    let path = "/etc/codex/hooks.json";
    let hooks = r#"{"hooks":{"SessionEnd":[{"hooks":[{"type":"command","command":"/opt/tumpel/guest/tumpel-guest codex-session-end"}]}]}}"#;
    fs::create_dir_all(dir).map_err(|error| format!("creating {dir}: {error}"))?;
    fs::write(path, hooks).map_err(|error| format!("writing {path}: {error}"))
}

pub fn codex_session_end(input: impl Read, path: &Path) -> Result<(), String> {
    let input: CodexHookInput =
        serde_json::from_reader(input).map_err(|error| format!("reading Codex SessionEnd input: {error}"))?;
    let rollout = File::open(&input.transcript_path)
        .map_err(|error| format!("opening Codex rollout {}: {error}", input.transcript_path.display()))?;
    let mut limits = CodexLimits::default();
    let mut current_turn = None;
    for (index, line) in BufReader::new(rollout).lines().enumerate() {
        let line = line.map_err(|error| format!("reading Codex rollout line {}: {error}", index + 1))?;
        let event = serde_json::from_str(&line)
            .map_err(|error| format!("decoding Codex rollout line {}: {error}", index + 1))?;
        let RolloutLine::EventMsg { payload } = event else {
            continue;
        };
        match payload {
            RolloutEvent::TaskStarted { turn_id } => {
                current_turn = Some(turn_id);
                limits = CodexLimits::default();
            }
            RolloutEvent::TokenCount {
                rate_limits: Some(read),
            } => {
                limits.rate_limits = Some(read);
            }
            RolloutEvent::TaskComplete { turn_id, error } if current_turn.as_ref() == Some(&turn_id) => {
                limits.codex_error_info = error.and_then(|error| error.codex_error_info);
            }
            _ => {}
        }
    }
    let temp = path.with_extension("tmp");
    let bytes = serde_json::to_vec(&limits).map_err(|error| format!("encoding Codex plan limits: {error}"))?;
    fs::write(&temp, bytes).map_err(|error| format!("writing {}: {error}", temp.display()))?;
    fs::rename(&temp, path).map_err(|error| format!("saving {}: {error}", path.display()))
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Tokens {
    pub input: u64,
    pub output: u64,
    pub cache_read: u64,
    pub cache_write: u64,
}

impl Tokens {
    fn plus(self, other: Self) -> Self {
        Self {
            input: self.input + other.input,
            output: self.output + other.output,
            cache_read: self.cache_read + other.cache_read,
            cache_write: self.cache_write + other.cache_write,
        }
    }

    fn covers(self, other: Self) -> bool {
        self.input >= other.input
            && self.output >= other.output
            && self.cache_read >= other.cache_read
            && self.cache_write >= other.cache_write
    }

    #[must_use]
    pub fn since(self, previous: Self) -> Self {
        if !self.covers(previous) {
            return self;
        }
        Self {
            input: self.input - previous.input,
            output: self.output - previous.output,
            cache_read: self.cache_read - previous.cache_read,
            cache_write: self.cache_write - previous.cache_write,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Cost {
    Reported { usd: f64 },
    NotReported,
}

impl Cost {
    fn plus(self, other: Self) -> Self {
        match (self, other) {
            (Self::Reported { usd: one }, Self::Reported { usd: two }) => Self::Reported { usd: one + two },
            _ => Self::NotReported,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Usage {
    pub tokens: Tokens,
    pub cost: Cost,
}

impl Usage {
    fn plus(self, other: Self) -> Self {
        Self {
            tokens: self.tokens.plus(other.tokens),
            cost: self.cost.plus(other.cost),
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ClaudeModelUsage {
    input_tokens: u64,
    output_tokens: u64,
    cache_read_input_tokens: u64,
    cache_creation_input_tokens: u64,
    #[serde(rename = "costUSD")]
    cost_usd: Option<f64>,
}

#[derive(Deserialize)]
struct ClaudeResult {
    model_usage_since_last_result: HashMap<String, ClaudeModelUsage>,
}

#[derive(Deserialize)]
struct PiCost {
    total: f64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PiUsage {
    input: u64,
    output: u64,
    cache_read: u64,
    cache_write: u64,
    cost: PiCost,
}

#[derive(Deserialize)]
struct PiMessage {
    role: String,
    usage: PiUsage,
}

#[derive(Deserialize)]
struct PiMessageEnd {
    message: PiMessage,
}

#[derive(Deserialize)]
struct OpenCodeCache {
    read: u64,
    write: u64,
}

#[derive(Deserialize)]
struct OpenCodeTokens {
    input: u64,
    output: u64,
    reasoning: u64,
    cache: OpenCodeCache,
}

#[derive(Deserialize)]
struct OpenCodePart {
    cost: f64,
    tokens: OpenCodeTokens,
}

#[derive(Deserialize)]
struct OpenCodeStepFinish {
    part: OpenCodePart,
}

#[derive(Deserialize)]
struct CodexUsage {
    #[serde(rename = "input_tokens")]
    input: u64,
    #[serde(rename = "cached_input_tokens")]
    cached_input: u64,
    #[serde(rename = "output_tokens")]
    output: u64,
}

#[derive(Deserialize)]
struct CodexTurnCompleted {
    usage: CodexUsage,
}

#[derive(Deserialize)]
struct VibeTokens {
    #[serde(rename = "input_tokens")]
    input: u64,
    #[serde(rename = "output_tokens")]
    output: u64,
    #[serde(rename = "cached_input_tokens")]
    cached_input: u64,
}

#[derive(Deserialize)]
struct VibeExport {
    usage: VibeTokens,
}

#[derive(Deserialize)]
struct GeminiStats {
    input: u64,
    output_tokens: u64,
    cached: u64,
}

#[derive(Deserialize)]
struct GeminiResult {
    stats: GeminiStats,
}

fn claude(value: Value) -> Option<Usage> {
    let result: ClaudeResult = serde_json::from_value(value).ok()?;
    let models: Vec<ClaudeModelUsage> = result.model_usage_since_last_result.into_values().collect();
    if models.is_empty() {
        return None;
    }
    let cost = models
        .iter()
        .try_fold(0.0, |total, model| Some(total + model.cost_usd?));
    Some(Usage {
        tokens: models.iter().fold(Tokens::default(), |total, model| {
            total.plus(Tokens {
                input: model.input_tokens,
                output: model.output_tokens,
                cache_read: model.cache_read_input_tokens,
                cache_write: model.cache_creation_input_tokens,
            })
        }),
        cost: cost.map_or(Cost::NotReported, |usd| Cost::Reported { usd }),
    })
}

fn pi(value: Value) -> Option<Usage> {
    let end: PiMessageEnd = serde_json::from_value(value).ok()?;
    if end.message.role != "assistant" {
        return None;
    }
    let usage = end.message.usage;
    Some(Usage {
        tokens: Tokens {
            input: usage.input,
            output: usage.output,
            cache_read: usage.cache_read,
            cache_write: usage.cache_write,
        },
        cost: Cost::Reported { usd: usage.cost.total },
    })
}

fn open_code(value: Value) -> Option<Usage> {
    let step: OpenCodeStepFinish = serde_json::from_value(value).ok()?;
    let tokens = step.part.tokens;
    Some(Usage {
        tokens: Tokens {
            input: tokens.input,
            output: tokens.output + tokens.reasoning,
            cache_read: tokens.cache.read,
            cache_write: tokens.cache.write,
        },
        cost: Cost::Reported { usd: step.part.cost },
    })
}

fn codex(value: Value) -> Option<Usage> {
    let usage = serde_json::from_value::<CodexTurnCompleted>(value).ok()?.usage;
    Some(Usage {
        tokens: Tokens {
            input: usage.input.saturating_sub(usage.cached_input),
            output: usage.output,
            cache_read: usage.cached_input,
            cache_write: 0,
        },
        cost: Cost::NotReported,
    })
}

fn gemini(value: Value) -> Option<Usage> {
    let stats = serde_json::from_value::<GeminiResult>(value).ok()?.stats;
    Some(Usage {
        tokens: Tokens {
            input: stats.input,
            output: stats.output_tokens,
            cache_read: stats.cached,
            cache_write: 0,
        },
        cost: Cost::NotReported,
    })
}

fn antigravity(value: &Value) -> Option<Usage> {
    let usage = value.pointer("/result/usage")?;
    let cache_read = usage.get("cache_read_tokens")?.as_u64()?;
    Some(Usage {
        tokens: Tokens {
            input: usage.get("input_tokens")?.as_u64()?.saturating_sub(cache_read),
            output: usage.get("output_tokens")?.as_u64()?,
            cache_read,
            cache_write: 0,
        },
        cost: Cost::NotReported,
    })
}

pub struct Spend {
    protocol: GuestHarnessProtocol,
    usage: Option<Usage>,
    quota: BTreeMap<QuotaWindow, QuotaReading>,
    pub plan_limit_resets_at: Option<DateTime<Utc>>,
    warning: Option<String>,
}

impl Spend {
    #[must_use]
    pub fn new(protocol: &GuestHarnessProtocol) -> Self {
        Self {
            protocol: protocol.clone(),
            usage: None,
            quota: BTreeMap::new(),
            plan_limit_resets_at: None,
            warning: None,
        }
    }

    pub fn read(&mut self, line: &str) {
        let Ok(value) = serde_json::from_str::<Value>(line) else {
            return;
        };
        let discriminator = if self.protocol == GuestHarnessProtocol::AntigravityStreamJson {
            "event"
        } else {
            "type"
        };
        let Some(kind) = value.get(discriminator).and_then(Value::as_str) else {
            return;
        };
        let claude_info = match (&self.protocol, kind) {
            (GuestHarnessProtocol::ClaudeStreamJson, "rate_limit_event") => Some((&value["rate_limit_info"], false)),
            (GuestHarnessProtocol::ClaudeStreamJson, "assistant")
                if value.get("api_error").and_then(Value::as_str) == Some("usage_limit_reached") =>
            {
                value
                    .pointer("/api_error_params/rate_limit_info")
                    .map(|info| (info, true))
            }
            _ => None,
        };
        if let Some((info, refused)) = claude_info {
            match claude_quota(info, refused, &mut self.warning, &mut self.plan_limit_resets_at) {
                Ok(readings) => self.quota.extend(readings),
                Err(warning) => {
                    self.warning.get_or_insert(warning);
                }
            }
            return;
        }
        let usage = match (&self.protocol, kind) {
            (GuestHarnessProtocol::ClaudeStreamJson, "result") => claude(value),
            (GuestHarnessProtocol::PiRpc, "message_end") => pi(value),
            (GuestHarnessProtocol::PromptOnStdin, "step_finish") => open_code(value),
            (GuestHarnessProtocol::CodexExecJson, "turn.completed") => codex(value),
            (GuestHarnessProtocol::GeminiStreamJson, "result") => gemini(value),
            (GuestHarnessProtocol::AntigravityStreamJson, "result") => antigravity(&value),
            _ => None,
        };
        let Some(read) = usage else {
            return;
        };
        self.usage = Some(match self.usage {
            Some(usage) if self.protocol != GuestHarnessProtocol::CodexExecJson => usage.plus(read),
            _ => read,
        });
    }

    #[must_use]
    pub fn usage(&self) -> Option<Usage> {
        self.usage
    }

    pub fn read_vibe_export(&mut self, path: &Path) -> Result<(), String> {
        let bytes = match fs::read(path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == ErrorKind::NotFound => {
                self.warning
                    .get_or_insert_with(|| "Vibe did not report token usage at turn end".to_owned());
                return Ok(());
            }
            Err(error) => return Err(format!("reading {}: {error}", path.display())),
        };
        let usage = serde_json::from_slice::<VibeExport>(&bytes)
            .map_err(|error| format!("decoding Vibe export {}: {error}", path.display()))?
            .usage;
        self.usage = Some(Usage {
            tokens: Tokens {
                input: usage.input.saturating_sub(usage.cached_input),
                output: usage.output,
                cache_read: usage.cached_input,
                cache_write: 0,
            },
            cost: Cost::NotReported,
        });
        Ok(())
    }

    pub fn read_codex_limits(&mut self, path: &Path) {
        let (limits, plan_limit) =
            match fs::read(path).and_then(|bytes| serde_json::from_slice::<CodexLimits>(&bytes).map_err(Into::into)) {
                Ok(CodexLimits {
                    rate_limits: Some(limits),
                    codex_error_info,
                }) => (
                    limits,
                    codex_error_info.as_ref().and_then(Value::as_str) == Some("usage_limit_exceeded"),
                ),
                Ok(_) => return,
                Err(error) => {
                    let warning = if error.kind() == ErrorKind::NotFound {
                        "Codex did not report plan windows at session end"
                    } else {
                        "Could not read the Codex plan windows reported at session end"
                    };
                    self.warning.get_or_insert_with(|| warning.to_owned());
                    return;
                }
            };
        for window in [limits.primary, limits.secondary].into_iter().flatten() {
            let resets_at = window
                .resets_at
                .and_then(|seconds| DateTime::from_timestamp(seconds, 0));
            if plan_limit && window.used_percent >= 100.0 {
                self.plan_limit_resets_at = self.plan_limit_resets_at.max(resets_at);
            }
            let key = match window.window_minutes {
                Some(300) => QuotaWindow::FiveHour,
                Some(10_080) => QuotaWindow::SevenDay,
                _ => {
                    self.warning
                        .get_or_insert_with(|| "Codex reported an unknown plan window".to_owned());
                    continue;
                }
            };
            let Some(resets_at) = resets_at else {
                self.warning
                    .get_or_insert_with(|| "Codex reported a plan window without a valid reset time".to_owned());
                continue;
            };
            self.quota.insert(
                key,
                QuotaReading {
                    percent: window.used_percent,
                    resets_at,
                },
            );
        }
    }

    pub fn quota_metrics(&self) -> Result<Vec<GuestMetric>, String> {
        let quota = if self.protocol == GuestHarnessProtocol::CodexExecJson {
            CODEX_QUOTA
        } else {
            CLAUDE_QUOTA
        };
        self.quota
            .iter()
            .map(|(window, reading)| {
                metric(
                    quota,
                    reading.percent,
                    &[
                        ("window", window.to_string()),
                        ("resetsAt", reading.resets_at.to_rfc3339()),
                    ],
                )
            })
            .collect()
    }

    pub fn warning(&self) -> Option<&str> {
        self.warning.as_deref()
    }
}

fn metric(
    (name, unit, description): (&str, &str, &str),
    value: f64,
    dimensions: &[(&str, String)],
) -> Result<GuestMetric, String> {
    Ok(GuestMetric {
        description: description
            .try_into()
            .map_err(|error| format!("{name} description: {error}"))?,
        dimensions: dimensions
            .iter()
            .map(|(key, value)| {
                value
                    .clone()
                    .try_into()
                    .map(|value| ((*key).to_string(), value))
                    .map_err(|error| format!("{name} dimension {key}: {error}"))
            })
            .collect::<Result<_, String>>()?,
        kind: MetricKind::Turn,
        metric: name.try_into().map_err(|error| format!("{name}: {error}"))?,
        unit: unit.try_into().map_err(|error| format!("{name} unit: {error}"))?,
        value,
    })
}

#[allow(clippy::cast_precision_loss)]
pub fn metrics(usage: Usage, priced: bool) -> Result<Vec<GuestMetric>, String> {
    let Usage { tokens, cost } = usage;
    let mut metrics = [
        (TokenKind::Input, tokens.input),
        (TokenKind::Output, tokens.output),
        (TokenKind::CacheRead, tokens.cache_read),
        (TokenKind::CacheWrite, tokens.cache_write),
    ]
    .into_iter()
    .map(|(kind, count)| metric(TOKENS, count as f64, &[("tokenKind", kind.to_string())]))
    .collect::<Result<Vec<_>, _>>()?;
    if let (Cost::Reported { usd }, true) = (cost, priced) {
        metrics.push(metric(COST, (usd * 1_000_000.0).round(), &[])?);
    }
    Ok(metrics)
}

#[cfg(test)]
mod tests;
