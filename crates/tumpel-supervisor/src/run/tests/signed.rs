use super::scenarios::offer;
use super::*;
use crate::lifecycle::tests::{host_on_socket, Boot, Harness};
use ring::signature::{KeyPair, UnparsedPublicKey, ED25519};
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tumpel_protocol::types::GuestHarnessProtocol;

type Socket = WebSocketStream<TcpStream>;

struct Asked {
    what: String,
    body: Value,
    reply: oneshot::Sender<(u16, Value)>,
}

impl Asked {
    fn answer(self, status: u16, body: Value) {
        self.reply.send((status, body)).expect("the host waits for the answer");
    }

    fn stored(self) {
        self.answer(200, json!({ "type": "MessageStored" }));
    }

    fn stored_with(self, reply: &Value) {
        self.answer(200, json!({ "type": "MessageStoredWithReply", "reply": reply }));
    }
}

struct ControlPlane {
    asked: UnboundedReceiver<Asked>,
    sockets: UnboundedReceiver<Socket>,
    open_orders: Vec<Value>,
    reports: Vec<Value>,
}

async fn receive(mut stream: TcpStream, key: Vec<u8>, asked: UnboundedSender<Asked>, sockets: UnboundedSender<Socket>) {
    loop {
        let mut seen = vec![0; 8192];
        let head = loop {
            let Ok(read @ 1..) = stream.peek(&mut seen).await else {
                return;
            };
            let text = String::from_utf8_lossy(&seen[..read]).into_owned();
            if let Some((head, _)) = text.split_once("\r\n\r\n") {
                break format!("{head}\r\n\r\n");
            }
        };
        let mut words = head.split_whitespace();
        let (method, path) = (words.next().expect("a method"), words.next().expect("a path"));
        let header = |name: &str| {
            head.lines()
                .filter_map(|line| line.split_once(": "))
                .find(|(key, _)| key.eq_ignore_ascii_case(name))
                .map(|(_, value)| value.to_string())
        };
        let verify = |body: &[u8]| {
            let signed_at = header("tumpel-signed-at").expect("the time of the signature");
            let signature = STANDARD
                .decode(header("tumpel-signature").expect("a signature"))
                .expect("base64");
            UnparsedPublicKey::new(&ED25519, &key)
                .verify(
                    &tumpel_channel::request_bytes(method, path, &signed_at, body),
                    &signature,
                )
                .expect("the host signed this request");
        };
        if method == "GET" {
            if path.ends_with("/orders") {
                verify(b"");
            }
            let socket = tokio_tungstenite::accept_async(stream).await.expect("a websocket");
            let _ = sockets.send(socket);
            return;
        }
        let length: usize = header("content-length").expect("a length").parse().expect("a number");
        let mut request = vec![0; head.len() + length];
        stream.read_exact(&mut request).await.expect("the request");
        let body = &request[head.len()..];
        verify(body);
        let (reply, answer) = oneshot::channel();
        let question = Asked {
            what: path.rsplit('/').next().expect("an operation").to_string(),
            body: serde_json::from_slice(body).expect("a JSON body"),
            reply,
        };
        if asked.send(question).is_err() {
            return;
        }
        let Ok((status, answer)) = answer.await else {
            return;
        };
        let answer = answer.to_string();
        let head = format!("HTTP/1.1 {status} X\r\ncontent-length: {}\r\n\r\n", answer.len());
        if stream.write_all(format!("{head}{answer}").as_bytes()).await.is_err() {
            return;
        }
    }
}

impl ControlPlane {
    async fn start(host: &mut Wired) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("a listener");
        host.config.endpoint = format!("http://{}", listener.local_addr().expect("an address"))
            .try_into()
            .expect("an endpoint");
        let pkcs8 = Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new()).expect("a host key");
        let key = Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).expect("the host key parses");
        let public_key = key.public_key().as_ref().to_vec();
        host.channel = HostChannel::new(
            tumpel_channel::empty_state(),
            ChannelFile(host.dir.join(CHANNEL_FILE)),
            HostKey(key),
            host.config.host_id.clone(),
            "0.1.0".to_string(),
        );
        let _ = std::fs::remove_file(host.dir.join(line::FILE));
        let (to_asked, asked) = unbounded_channel();
        let (to_sockets, sockets) = unbounded_channel();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(receive(
                    stream,
                    public_key.clone(),
                    to_asked.clone(),
                    to_sockets.clone(),
                ));
            }
        });
        Self {
            asked,
            sockets,
            open_orders: Vec::new(),
            reports: Vec::new(),
        }
    }

    async fn asked(&mut self) -> Asked {
        self.asked.recv().await.expect("the host keeps asking")
    }

    fn stand(&mut self, report: Asked) {
        assert_eq!(report.what, "heartbeat", "{}", report.body);
        self.reports.push(report.body.clone());
        let standing = json!({
            "holds": [], "openOrders": self.open_orders,
            "memoryOversubscriptionPercent": 0, "releaseVersion": "v0.1.0"
        });
        report.answer(200, standing);
    }

    async fn connect(&mut self) -> Socket {
        let report = self.asked().await;
        self.stand(report);
        self.sockets.recv().await.expect("the connection for orders")
    }

    async fn message(&mut self) -> Asked {
        loop {
            let asked = self.asked().await;
            if asked.what == "messages" {
                return asked;
            }
            self.stand(asked);
        }
    }

    async fn until(&mut self, kind: &str) -> (Vec<String>, Asked) {
        let mut before = Vec::new();
        loop {
            let asked = self.message().await;
            let read = asked.body["type"].as_str().expect("a typed message").to_string();
            if read == kind {
                return (before, asked);
            }
            before.push(read);
            asked.stored();
        }
    }
}

async fn serving(host: &mut Wired, lifecycle: &mut crate::lifecycle::tests::Host) -> Result<Stopped, Failure> {
    let (commands, from_run) = unbounded_channel();
    tokio::spawn(boxes(
        host.dir.clone(),
        lifecycle.answers.clone(),
        lifecycle.cancels.clone(),
        from_run,
        lifecycle.commands.clone(),
    ));
    let url = socket_url(&host.config.endpoint, &host.config.host_id, "channel")?;
    let mut requests = Requests::new(&host.config)?;
    serve(
        &mut host.channel,
        &url,
        Duration::from_secs(1),
        &host.usage,
        &commands,
        &mut lifecycle.received,
        &host.config,
        &host.dir,
        &host.updates,
        Some(&mut requests),
    )
    .await
}

async fn order(socket: &mut Socket, order: &Value) -> Value {
    let order = json!({ "type": "Order", "orderId": "order-1", "order": order });
    socket.send(Message::text(order.to_string())).await.expect("an order");
    loop {
        let answer = socket
            .next()
            .await
            .expect("the host stays connected")
            .expect("an answer");
        if let Message::Text(text) = answer {
            return serde_json::from_str(text.as_str()).expect("a JSON answer");
        }
    }
}

#[tokio::test]
async fn a_turn_its_snapshot_and_its_teardown_run_once_over_signed_requests() {
    let mut lifecycle = host_on_socket("run-signed-turn", 1, Harness::Echo, Boot::Works);
    let mut host = host("signed-turn");
    host.usage.orders = lifecycle.orders.clone();
    host.usage.turns = lifecycle.turns.clone();
    host.usage.sessions = lifecycle.sessions.clone();
    let image = lifecycle.cached_image(&GuestHarnessProtocol::ShellLines).download;
    let go = json!({
        "type": "TurnGo", "joinedTurnIds": ["turn-1"],
        "offer": offer(&image, "turn-1", "session-1", "one", &json!([]))
    });
    let snapshot = lifecycle.snapshot_request(1, "session-1", 60);
    let teardown = json!({ "type": "BoxTeardown", "sessionId": "session-1", "boxId": "box-session-1" });
    let mut control_plane = ControlPlane::start(&mut host).await;

    let scenario = async {
        let mut socket = control_plane.connect().await;
        let taken = order(&mut socket, &crate::line::tests::start("turn-1", "session-1", "one")).await;
        assert_eq!(taken["type"], "OrderTaken");

        let ready = control_plane.message().await;
        let asked = ready.body.clone();
        assert_eq!(asked["type"], "TurnReady");
        ready.answer(500, json!({}));
        let again = control_plane.message().await;
        assert_eq!(again.body, asked);
        let held = control_plane.asked().await;
        assert_eq!(held.body["heldTurnIds"], json!(["turn-1"]));
        control_plane.stand(held);
        again.stored_with(&go);

        let (before, complete) = control_plane.until("TurnComplete").await;
        assert!(before.contains(&"TurnLines".to_string()), "{before:?}");
        control_plane.open_orders = vec![snapshot.clone()];
        complete.stored_with(&snapshot);

        let (before, done) = control_plane.until("SnapshotDone").await;
        assert!(before.is_empty(), "{before:?}");
        let report = control_plane.asked().await;
        control_plane.stand(report);
        control_plane.open_orders = vec![teardown.clone()];
        done.stored();

        let (before, gone) = control_plane.until("BoxGone").await;
        assert!(before.is_empty(), "{before:?}");
        control_plane.open_orders.clear();
        gone.stored();
        let last = control_plane.reports.len();
        while control_plane.reports.len() < last + 2 {
            let report = control_plane.asked().await;
            control_plane.stand(report);
        }
    };
    tokio::select! {
        _ = serving(&mut host, &mut lifecycle) => panic!("serving ended before the scenario"),
        ran = tokio::time::timeout(Duration::from_secs(30), scenario) => ran.expect("the scenario ends"),
    }

    assert_eq!(host.channel.waiting().count(), 0);
    let samples = |report: usize| control_plane.reports[report]["telemetry"]["samples"].clone();
    assert_eq!(samples(0), json!([]));
    assert_ne!(samples(1), json!([]));
    let log = lifecycle.log();
    assert_eq!(log.iter().filter(|line| line.starts_with("boot")).count(), 1, "{log:?}");
}

#[tokio::test]
async fn an_address_without_signed_requests_gets_the_waiting_messages_as_frames() {
    let mut lifecycle = host_on_socket("run-signed-back", 1, Harness::Echo, Boot::Works);
    let mut host = host("signed-back");
    let mut control_plane = ControlPlane::start(&mut host).await;
    let gone = json!({ "type": "BoxGone", "sessionId": "session-1", "boxId": "box-1" });
    let messages = Messages::load(&host.dir.join(line::FILE)).expect("an empty database");
    host.channel.sign_requests(messages).expect("the signed way");
    let message = serde_json::from_value(gone.clone()).expect("a host message");
    host.channel
        .send(message, &mut Outbox::default())
        .expect("a message that waits");

    let scenario = async {
        let probe = control_plane.asked().await;
        assert_eq!(probe.body["telemetry"]["samples"], json!([]));
        probe.answer(404, json!({}));
        let mut socket = control_plane.sockets.recv().await.expect("the channel of today");
        let challenge = json!({ "type": "Challenge", "nonce": "n".repeat(43) });
        socket
            .send(Message::text(challenge.to_string()))
            .await
            .expect("a challenge");
        let hello = socket.next().await.expect("a Hello").expect("a Hello");
        let hello: Value = serde_json::from_str(hello.to_text().expect("text")).expect("JSON");
        assert_eq!(hello["protocolVersion"], 64);
        let welcome = json!({ "type": "Welcome", "hostId": "host-1", "protocolVersion": 64 });
        socket
            .send(Message::text(welcome.to_string()))
            .await
            .expect("a welcome");
        loop {
            let frame = socket.next().await.expect("a frame").expect("a frame");
            let frame: Value = serde_json::from_str(frame.to_text().expect("text")).expect("JSON");
            if frame["type"] == "Frame" {
                return frame["message"].clone();
            }
        }
    };
    let framed = tokio::select! {
        _ = serving(&mut host, &mut lifecycle) => panic!("serving ended before the frame"),
        framed = tokio::time::timeout(Duration::from_secs(30), scenario) => framed.expect("the scenario ends"),
    };

    assert_eq!(framed, gone);
}

#[tokio::test]
async fn a_host_keeps_trying_and_looks_for_a_release_until_a_refusal_names_it_revoked() {
    let mut lifecycle = host_on_socket("run-signed-revoked", 1, Harness::Echo, Boot::Works);
    let mut host = host("signed-revoked");
    let lookups = serve_the_running_release(&host.release_lookup).expect("a release lookup");
    let key = host.dir.join(KEY_FILE);
    std::fs::write(&key, "a key").expect("the key file");
    let mut control_plane = ControlPlane::start(&mut host).await;

    let scenario = async {
        control_plane.asked().await.answer(
            401,
            json!({ "code": "BadSignature", "title": "Bad signature", "detail": "The signature does not fit", "fix": "Update the supervisor" }),
        );
        control_plane.asked().await.answer(403, json!({}));
        let again = control_plane.asked().await;
        assert!(key.exists());
        assert!(lookups.load(std::sync::atomic::Ordering::SeqCst) > 0);
        again.answer(
            403,
            json!({ "code": "HostRevoked", "title": "Host revoked", "detail": "This host was revoked", "fix": "Enrol it again" }),
        );
    };
    let (stopped, ()) = tokio::time::timeout(Duration::from_secs(30), async {
        tokio::join!(serving(&mut host, &mut lifecycle), scenario)
    })
    .await
    .expect("the scenario ends");

    assert!(matches!(stopped, Ok(Stopped::Revoked)));
    assert!(!key.exists());
}
