use std::collections::HashMap;
use std::future::Future;
use std::path::Path;
use std::time::{Duration, Instant};

use futures_util::stream::FuturesUnordered;
use futures_util::{FutureExt, StreamExt};
use reqwest::header::CONTENT_TYPE;
use reqwest::StatusCode;
use serde::de::DeserializeOwned;
use serde_json::Value;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::handshake::client::Request;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::Message;
use tumpel_channel::{Event, Messages, HEARTBEAT_DEADLINE};
use tumpel_protocol::types::{
    ChannelControlEnvelope, ChannelControlMessage, ChannelHostOrder, ChannelHostStanding, ChannelMessageStored,
    ChannelMessageStoredType, ChannelMessageStoredWithReply, ChannelOrder, HostReportedHealth, Problem,
    SupervisorConfig, SupervisorFailure,
};

use super::{
    accepted, box_command, carry_out, dial, drain, dropped, fail, frame_dropped, held, send, socket_url, store_frame,
    store_lost, BoxCommand, Channel, Ended, Failure, Outbox, Updates, Usage, TICK,
};
use crate::lifecycle::Outgoing;
use crate::line;
use crate::store::jitter;

const SIGNED_AT: &str = "tumpel-signed-at";
const SIGNATURE: &str = "tumpel-signature";

enum Refused {
    NoRoute(String),
    Revoked(String),
    BadSignature(String),
    Invalid(String),
    Failed(String),
}

fn refused(what: &str, status: StatusCode, body: &[u8]) -> Refused {
    if status == StatusCode::NOT_FOUND {
        return Refused::NoRoute(format!("{what} answered {status}"));
    }
    let Ok(problem) = serde_json::from_slice::<Problem>(body) else {
        return Refused::Failed(format!("{what} answered {status}"));
    };
    let reason = format!("{what} answered {status}: {}. {}", *problem.detail, *problem.fix);
    match (status, problem.code.to_string().as_str()) {
        (StatusCode::FORBIDDEN, "HostRevoked") => Refused::Revoked(reason),
        (StatusCode::UNAUTHORIZED, "BadSignature") => Refused::BadSignature(reason),
        (StatusCode::UNPROCESSABLE_ENTITY, _) => Refused::Invalid(reason),
        _ => Refused::Failed(reason),
    }
}

fn ended(refused: Refused, progressed: bool) -> Result<Ended, Failure> {
    match refused {
        Refused::Revoked(reason) => Ok(Ended::Revoked(reason)),
        Refused::BadSignature(reason) => Err(fail(SupervisorFailure::ProtocolError, reason)),
        Refused::NoRoute(reason) | Refused::Invalid(reason) | Refused::Failed(reason) => {
            Ok(dropped(progressed, reason))
        }
    }
}

fn decoded<T: DeserializeOwned>(body: &[u8]) -> Result<T, Refused> {
    serde_json::from_slice(body)
        .map_err(|error| Refused::Failed(format!("the control plane's answer does not fit the contract: {error}")))
}

fn reply(body: &[u8]) -> Result<Option<ChannelControlMessage>, Refused> {
    let stored: ChannelMessageStored = decoded(body)?;
    if stored.type_ == ChannelMessageStoredType::MessageStored {
        return Ok(None);
    }
    decoded::<ChannelMessageStoredWithReply>(body).map(|stored| Some(stored.reply))
}

fn box_order(order: &ChannelHostOrder) -> Option<ChannelControlMessage> {
    Some(match order.clone() {
        ChannelHostOrder::SnapshotRequest(order) => order.into(),
        ChannelHostOrder::BoxTeardown(order) => order.into(),
        ChannelHostOrder::BoxDiscard(order) => order.into(),
        ChannelHostOrder::BoxSuspend(order) => order.into(),
        ChannelHostOrder::SnapshotNotStored(order) => order.into(),
        ChannelHostOrder::ClaudeSetupBoxOffer(order) => order.into(),
        ChannelHostOrder::ClaudeSetupBoxCode(order) => order.into(),
        ChannelHostOrder::ClaudeSetupBoxDiscard(order) => order.into(),
        _ => return None,
    })
}

type Order = (&'static str, String);

fn order_id(message: &ChannelControlMessage) -> Option<Order> {
    Some(match message {
        ChannelControlMessage::SnapshotRequest(order) => ("SnapshotRequest", order.snapshot_id.to_string()),
        ChannelControlMessage::BoxTeardown(order) => ("BoxTeardown", order.box_id.to_string()),
        ChannelControlMessage::BoxDiscard(order) => ("BoxDiscard", order.box_id.to_string()),
        ChannelControlMessage::BoxSuspend(order) => ("BoxSuspend", order.box_id.to_string()),
        ChannelControlMessage::ClaudeSetupBoxOffer(order) => ("ClaudeSetupBoxOffer", order.claude_setup_id.to_string()),
        ChannelControlMessage::ClaudeSetupBoxCode(order) => ("ClaudeSetupBoxCode", order.claude_setup_id.to_string()),
        _ => return None,
    })
}

fn answers(message: &Value) -> Option<&str> {
    let about = match message["type"].as_str()? {
        "SnapshotDone" | "SnapshotFailed" => "snapshotId",
        "BoxGone" | "BoxSuspended" | "BoxTeardownFailed" => "boxId",
        "ClaudeSetupBoxUrl" | "ClaudeSetupBoxFailed" => "claudeSetupId",
        _ => return None,
    };
    message[about].as_str()
}

#[derive(Default)]
struct Carrying(HashMap<Order, Option<Instant>>);

impl Carrying {
    fn busy(&self, channel: &Channel, message: &ChannelControlMessage, since: Instant) -> bool {
        let Some(order) = order_id(message) else {
            return false;
        };
        match self.0.get(&order) {
            Some(stored) => stored.is_none_or(|at| at > since),
            None => {
                order.0 != "SnapshotRequest"
                    && channel
                        .waiting()
                        .any(|waiting| answers(waiting) == Some(order.1.as_str()))
            }
        }
    }

    fn answer_stored(&mut self, message: &Value) {
        let Some(about) = answers(message) else {
            return;
        };
        for ((_, id), stored) in &mut self.0 {
            if id == about {
                *stored = Some(Instant::now());
            }
        }
    }
}

fn to_boxes(commands: &UnboundedSender<BoxCommand>, command: BoxCommand) -> Result<(), Failure> {
    commands.send(command).map_err(|_| {
        fail(
            SupervisorFailure::ProtocolError,
            "the box task stopped; restart the supervisor",
        )
    })
}

fn report(
    channel: &mut Channel,
    usage: &Usage,
    from_box: &mut UnboundedReceiver<Outgoing>,
    outbox: &mut Outbox,
    commands: &UnboundedSender<BoxCommand>,
) -> Result<String, Failure> {
    let unfit = |error: String| fail(SupervisorFailure::ProtocolError, error);
    let sent_at = chrono::Utc::now().fixed_offset();
    let (held, health) = held(channel, usage, HostReportedHealth::Healthy);
    drain(channel, from_box, outbox, commands)?;
    let report = channel
        .report(
            sent_at,
            usage.box_capacity,
            usage.sample()?,
            held,
            health,
            usage.telemetry.heartbeat_batch(),
        )
        .map_err(|error| unfit(error.to_string()))?;
    serde_json::to_string(&report).map_err(|error| unfit(format!("encoding a HostReport: {error}")))
}

pub(super) struct Requests {
    client: reqwest::Client,
    endpoint: String,
    path: String,
    orders_url: String,
    carrying: Carrying,
}

impl Requests {
    pub(super) fn new(config: &SupervisorConfig) -> Result<Self, Failure> {
        let client = reqwest::Client::builder()
            .retry(reqwest::retry::never())
            .timeout(HEARTBEAT_DEADLINE)
            .build()
            .map_err(|error| {
                fail(
                    SupervisorFailure::NotEnrolled,
                    format!("building the HTTP client for the control plane: {error}"),
                )
            })?;
        Ok(Self {
            client,
            endpoint: config.endpoint.to_string(),
            path: format!("/v1/hosts/{}", *config.host_id),
            orders_url: socket_url(&config.endpoint, &config.host_id, "orders")?,
            carrying: Carrying::default(),
        })
    }

    fn post(
        &self,
        channel: &Channel,
        what: &str,
        body: String,
    ) -> impl Future<Output = Result<Vec<u8>, Refused>> + 'static {
        let path = format!("{}/{what}", self.path);
        let signed = channel.sign("POST", &path, body.as_bytes());
        let request = self
            .client
            .post(format!("{}{path}", self.endpoint))
            .header(CONTENT_TYPE, "application/json")
            .header(SIGNED_AT, signed.signed_at)
            .header(SIGNATURE, signed.signature)
            .body(body);
        async move {
            let failed = |error: reqwest::Error| {
                Refused::Failed(format!("POST {path} failed: {:#}", anyhow::Error::from(error)))
            };
            let response = request.send().await.map_err(failed)?;
            let status = response.status();
            let body = response.bytes().await.map_err(failed)?;
            if status.is_success() {
                return Ok(body.to_vec());
            }
            Err(refused(&format!("POST {path}"), status, &body))
        }
    }

    fn orders_request(&self, channel: &Channel) -> Result<Request, String> {
        let unfit = |error: String| format!("the request for {}: {error}", self.orders_url);
        let signed = channel.sign("GET", &format!("{}/orders", self.path), b"");
        let mut request = self
            .orders_url
            .as_str()
            .into_client_request()
            .map_err(|error| unfit(error.to_string()))?;
        for (name, value) in [(SIGNED_AT, signed.signed_at), (SIGNATURE, signed.signature)] {
            let value = HeaderValue::from_str(&value).map_err(|error| unfit(error.to_string()))?;
            request.headers_mut().insert(name, value);
        }
        Ok(request)
    }

    fn carry(
        &mut self,
        channel: &mut Channel,
        commands: &UnboundedSender<BoxCommand>,
        message: ChannelControlMessage,
    ) -> Result<(), Failure> {
        if let Some(order) = order_id(&message) {
            self.carrying.0.insert(order, None);
        }
        let Some(message) = tumpel_channel::known(message) else {
            return Ok(());
        };
        let command = box_command(message, channel).map_err(|error| fail(SupervisorFailure::ProtocolError, error))?;
        command.map_or(Ok(()), |command| to_boxes(commands, command))
    }

    fn stand(
        &mut self,
        channel: &mut Channel,
        commands: &UnboundedSender<BoxCommand>,
        standing: ChannelHostStanding,
        reported: Instant,
    ) -> Result<(), Failure> {
        to_boxes(
            commands,
            BoxCommand::Oversubscribed(standing.memory_oversubscription_percent),
        )?;
        for order in standing.open_orders {
            match box_order(&order) {
                Some(message) if self.carrying.busy(channel, &message, reported) => {}
                Some(message) => self.carry(channel, commands, message)?,
                None => tumpel_channel::update_required(),
            }
        }
        self.carrying
            .0
            .retain(|_, stored| stored.is_none_or(|at| at > reported));
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn order(
        &mut self,
        channel: &mut Channel,
        order: ChannelOrder,
        usage: &Usage,
        from_box: &mut UnboundedReceiver<Outgoing>,
        outbox: &mut Outbox,
        commands: &UnboundedSender<BoxCommand>,
        updates: &Updates,
    ) -> Result<(), Failure> {
        if matches!(order.order, ChannelHostOrder::ReleasePublished(_)) {
            updates.announced();
        }
        let message = box_order(&order.order);
        carry_out(channel, order, usage, from_box, outbox, commands)?;
        match message {
            Some(message) if !self.carrying.busy(channel, &message, Instant::now()) => {
                self.carry(channel, commands, message)
            }
            _ => Ok(()),
        }
    }

    fn answered(
        &mut self,
        channel: &mut Channel,
        commands: &UnboundedSender<BoxCommand>,
        number: i64,
        answer: Result<Vec<u8>, Refused>,
    ) -> Result<Option<Ended>, Failure> {
        match answer.and_then(|body| reply(&body)) {
            Ok(reply) => {
                let message = channel.stored(number).map_err(|error| store_lost(&error))?;
                self.carrying.answer_stored(&message);
                accepted(channel, commands)?;
                if let Some(reply) = reply {
                    self.carry(channel, commands, reply)?;
                }
                Ok(None)
            }
            Err(Refused::Invalid(reason)) => {
                let (message, event) = channel
                    .message_refused(number, reason)
                    .map_err(|error| store_lost(&error))?;
                self.carrying.answer_stored(&message);
                if let Event::FrameRefused { reason, key, .. } = event {
                    frame_dropped(commands, reason, key)?;
                }
                accepted(channel, commands)?;
                Ok(None)
            }
            Err(Refused::Failed(reason) | Refused::NoRoute(reason)) => Ok(channel
                .try_failed(number, Instant::now(), jitter())
                .then(|| dropped(true, format!("a message was not stored after its last try: {reason}")))),
            Err(refused) => ended(refused, true).map(Some),
        }
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    pub(super) async fn session(
        &mut self,
        channel: &mut Channel,
        heartbeat: Duration,
        usage: &Usage,
        commands: &UnboundedSender<BoxCommand>,
        from_box: &mut UnboundedReceiver<Outgoing>,
        updates: &Updates,
        dir: &Path,
    ) -> Result<Option<Ended>, Failure> {
        let mut outbox = Outbox::default();
        let mut reported = Instant::now();
        let first = report(channel, usage, from_box, &mut outbox, commands)?;
        let first = self.post(channel, "heartbeat", first).await;
        let mut standing: ChannelHostStanding = match first.and_then(|body| decoded(&body)) {
            Ok(standing) => standing,
            Err(Refused::NoRoute(_)) => {
                channel.send_frames().map_err(|error| store_lost(&error))?;
                return Ok(None);
            }
            Err(refused) => return ended(refused, false).map(Some),
        };
        if !channel.signed() {
            Messages::load(&dir.join(line::FILE))
                .and_then(|messages| channel.sign_requests(messages))
                .map_err(|error| store_lost(&error))?;
        }
        let request = self
            .orders_request(channel)
            .map_err(|error| fail(SupervisorFailure::ProtocolError, error))?;
        let stream = match dial(request).await {
            Ok(stream) => stream,
            Err(reason) => return Ok(Some(dropped(false, reason))),
        };
        let mut unanswered = usage.unanswered.clone();
        unanswered.mark_unchanged();
        let (mut sink, mut source) = stream.split();
        eprintln!("connected to {}", self.orders_url);
        let mut heard = Instant::now();
        let mut progressed = false;
        channel.start_again();
        let holds = std::mem::take(&mut standing.holds);
        to_boxes(commands, BoxCommand::Welcomed(channel.version(), Some(holds)))?;
        updates.welcomed();
        let mut release = standing.release_version.clone();
        self.stand(channel, commands, standing, reported)?;
        let mut reports = FuturesUnordered::new();
        let mut sending = FuturesUnordered::new();
        let mut tick = tokio::time::interval(TICK);
        loop {
            for (number, body) in channel.due(Instant::now()) {
                sending.push(self.post(channel, "messages", body).map(move |answer| (number, answer)));
            }
            let ended = tokio::select! {
                message = source.next() => match message {
                    None => Some(dropped(progressed, "the connection for orders ended")),
                    Some(Err(error)) => Some(dropped(progressed, error.to_string())),
                    Some(Ok(Message::Close(frame))) => {
                        let reason = frame.map_or_else(String::new, |frame| format!(": {frame}"));
                        Some(dropped(progressed, format!("the control plane closed the connection for orders{reason}")))
                    }
                    Some(Ok(message)) => {
                        heard = Instant::now();
                        match message {
                            Message::Text(text) => match serde_json::from_str(text.as_str()) {
                                Ok(ChannelControlEnvelope::Order(order)) => {
                                    self.order(channel, order, usage, from_box, &mut outbox, commands, updates)?;
                                    None
                                }
                                Ok(_) => {
                                    tumpel_channel::update_required();
                                    None
                                }
                                Err(error) => Some(dropped(progressed, format!("an order matches no channel envelope: {error}"))),
                            },
                            _ => None,
                        }
                    }
                },
                Some(outgoing) = from_box.recv() => {
                    store_frame(channel, outgoing, &mut outbox, commands)?;
                    None
                }
                Some((number, answer)) = sending.next() => {
                    progressed |= answer.is_ok();
                    self.answered(channel, commands, number, answer)?
                }
                Some((made, answer)) = reports.next() => {
                    let answer: Result<Vec<u8>, Refused> = answer;
                    match answer.and_then(|body| decoded::<ChannelHostStanding>(&body)) {
                        Ok(standing) => {
                            progressed = true;
                            if standing.release_version != release {
                                release = standing.release_version.clone();
                                updates.announced();
                            }
                            self.stand(channel, commands, standing, made)?;
                            None
                        }
                        Err(refused) => Some(ended(refused, progressed)?),
                    }
                }
                Ok(()) = unanswered.changed() => Some(dropped(progressed, unanswered.borrow().clone())),
                _ = tick.tick() => {
                    if heard.elapsed() >= HEARTBEAT_DEADLINE {
                        Some(dropped(progressed, format!("the connection for orders was silent for {} seconds", HEARTBEAT_DEADLINE.as_secs())))
                    } else if reported.elapsed() >= heartbeat && reports.is_empty() {
                        reported = Instant::now();
                        let made = reported;
                        let body = report(channel, usage, from_box, &mut outbox, commands)?;
                        reports.push(self.post(channel, "heartbeat", body).map(move |answer| (made, answer)));
                        send(&mut sink, Message::Ping(Vec::new().into())).await.err().map(|reason| dropped(progressed, reason))
                    } else {
                        None
                    }
                }
            };
            if ended.is_some() {
                return Ok(ended);
            }
            for text in outbox.0.drain(..) {
                if let Err(reason) = send(&mut sink, Message::Text(text.into())).await {
                    return Ok(Some(dropped(progressed, reason)));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
