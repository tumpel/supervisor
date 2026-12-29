use super::*;
use crate::lifecycle::tests::{host_on_socket, host_without_kvm};
use futures_util::StreamExt;
use ring::signature::{KeyPair, UnparsedPublicKey, ED25519};
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tracing_subscriber::layer::SubscriberExt;
use tumpel_protocol::types::{ChannelGuestImageDownload, GuestHarnessProtocol};

type Socket = WebSocketStream<TcpStream>;

fn offer(image: &ChannelGuestImageDownload, turn_id: &str, session_id: &str, prompt: &str) -> serde_json::Value {
    let expires_at = (chrono::Utc::now() + chrono::Duration::minutes(5)).to_rfc3339();
    json!({
        "type": "TurnOffer", "turnId": turn_id, "sessionId": session_id, "boxId": format!("box-{session_id}"),
        "harness": "ClaudeCode", "harnessVersion": "1", "model": "test-model", "prompt": prompt,
        "repository": "https://github.com/acme/app.git",
        "credential": {
            "credentialHandoverId": "handover-1", "secretSetId": "set-1",
            "expiresAt": expires_at, "variables": [], "connectors": []
        },
        "image": image,
        "gitAuthorName": "Tumpel Agent", "gitAuthorEmail": "agent@tumpel.invalid",
        "boxRetention": "Auto", "lastLineSeq": 0, "turnSeconds": 3600, "idleSeconds": 300,
        "snapshots": [], "prebuildLayers": [], "personaFiles": [], "tools": [],
        "personaId": "persona-1", "personaName": "Builder"
    })
}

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
        let public_key = host.pair().public_key().as_ref().to_vec();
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

    async fn two_reports(&mut self) {
        let last = self.reports.len();
        while self.reports.len() < last + 2 {
            let report = self.asked().await;
            self.stand(report);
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
    let commands = routed(lifecycle);
    host.usage.orders = lifecycle.orders.clone();
    host.usage.turns = lifecycle.turns.clone();
    host.usage.sessions = lifecycle.sessions.clone();
    serve(
        &mut host.channel,
        Duration::from_secs(1),
        &host.usage,
        &commands,
        &mut lifecycle.received,
        &host.config,
        &host.dir,
        &host.updates,
    )
    .await
}

async fn ran(
    host: &mut Wired,
    lifecycle: &mut crate::lifecycle::tests::Host,
    scenario: impl std::future::Future<Output = ()>,
) {
    tokio::select! {
        _ = serving(host, lifecycle) => panic!("serving ended before the scenario"),
        ran = tokio::time::timeout(Duration::from_secs(30), scenario) => ran.expect("the scenario ends"),
    }
}

fn go(image: &ChannelGuestImageDownload, turn_id: &str, session_id: &str, prompt: &str) -> Value {
    json!({ "type": "TurnGo", "joinedTurnIds": [turn_id], "offer": offer(image, turn_id, session_id, prompt) })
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
    let image = lifecycle.cached_image(&GuestHarnessProtocol::ShellLines).download;
    let go = go(&image, "turn-1", "session-1", "one");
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
        control_plane.two_reports().await;
    };
    ran(&mut host, &mut lifecycle, scenario).await;

    assert_eq!(host.waiting(), Vec::<&str>::new());
    let samples = |report: usize| control_plane.reports[report]["telemetry"]["samples"].clone();
    assert_eq!(samples(0), json!([]));
    assert_ne!(samples(1), json!([]));
    let log = lifecycle.log();
    assert_eq!(log.iter().filter(|line| line.starts_with("boot")).count(), 1, "{log:?}");
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "the test writes every file of the previous release and reads each one back"
)]
async fn a_host_with_the_files_of_the_previous_release_serves_and_leaves_them_readable_for_it() {
    let mut old = host_on_socket("run-present-files", 1, Harness::Echo, Boot::Works);
    old.turn("turn-1", "session-1", "one", Vec::new());
    old.settle_until("complete 1").await;
    let handover = old.ask_handover().await.expect("the boxes are handed over");
    let mut host = host("present-files");
    host.dir = old
        .overlay("session-1")
        .ancestors()
        .nth(3)
        .expect("the state directory")
        .to_path_buf();
    host.layout = Layout::new(
        host.dir.join("tumpel-supervisor"),
        host.dir.clone(),
        host.dir.join("unit"),
    );

    let write = |file: &str, content: &Value| {
        std::fs::write(host.dir.join(file), content.to_string()).expect("a file of the previous release");
    };
    write(
        CONFIG_FILE,
        &json!({ "endpoint": "https://supervisors.example.test", "hostId": "host-1", "tenantId": "tenant-1" }),
    );
    let public_key = STANDARD.encode(host.pair().public_key().as_ref());
    write(
        KEY_FILE,
        &json!({ "publicKey": public_key, "privateKey": STANDARD.encode(&host.key) }),
    );
    write(
        RUNTIME_FILE,
        &json!({
            "firecrackerPath": "/home/tumpel/.local/bin/firecracker", "imageCacheDir": "/home/tumpel/.cache/tumpel/images",
            "dataDir": "/home/tumpel/.local/share/tumpel-supervisor", "boxCapacity": 7, "vcpuCount": 2,
            "memoryMib": 4096, "overlayMib": 32768, "layerCacheMib": 8192,
            "budgets": { "bootSeconds": 30, "firstLineSeconds": 120, "snapshotSeconds": 60 },
            "heartbeatIntervalSeconds": 10, "updateGraceSeconds": 600, "telemetryIntervalSeconds": 30
        }),
    );
    let gone = |session_id: &str| json!({ "type": "BoxGone", "sessionId": session_id, "boxId": "box-1" });
    write(
        CHANNEL_FILE,
        &json!({ "received": 41, "sent": 7, "unacked": [{ "type": "Frame", "seq": 7, "ack": 41, "message": gone("session-8") }] }),
    );
    let mut handed = serde_json::to_value(&handover).expect("a JSON handover");
    handed["boxes"][0]["boxRetention"] = json!("Auto");
    handed["boxes"][0]["idleMilliseconds"] = json!(300_000);
    handed["boxes"][0]["maxIdleSeconds"] = json!(1200);
    write("handover.json", &handed);
    let line = host.dir.join(line::FILE);
    std::fs::remove_file(&line).expect("the line of this version goes");
    let database = rusqlite::Connection::open(&line).expect("the line of the previous release");
    database
        .execute_batch(
            "CREATE TABLE line (number INTEGER PRIMARY KEY, turn_id TEXT NOT NULL, turn_start TEXT NOT NULL) STRICT;
             CREATE TABLE messages (number INTEGER PRIMARY KEY, session TEXT NOT NULL, message TEXT NOT NULL) STRICT",
        )
        .expect("the tables of the previous release");
    let start = crate::line::tests::start("turn-2", "session-1", "two").to_string();
    database
        .execute("INSERT INTO line (turn_id, turn_start) VALUES ('turn-2', ?1)", [start])
        .expect("a waiting turn");
    database
        .execute(
            "INSERT INTO messages (number, session, message) VALUES (3, 'session-9', ?1)",
            [gone("session-9").to_string()],
        )
        .expect("a waiting message");

    let Ok((config, pair, state)) = load(&host.dir) else {
        panic!("the enrolment of the previous release loads");
    };
    let runtime = load_runtime(&host.dir).expect("the settings of the previous release load");
    assert_eq!(runtime.box_capacity.get(), 7);
    let handover = read_handover(&host.layout, &unbounded_channel().0, true).expect("the handed boxes are read");
    let mut new = old.successor(&handover);
    new.log();
    host.config = config;
    host.channel = open_channel(state, pair, &host.dir, Vec::new()).expect("the messages are read");
    assert_eq!(host.waiting(), ["BoxGone", "BoxGone"]);

    let image = new.cached_image(&GuestHarnessProtocol::ShellLines).download;
    let mut control_plane = ControlPlane::start(&mut host).await;
    let scenario = async {
        let _socket = control_plane.connect().await;
        assert_eq!(control_plane.reports[0]["heldSessionIds"], json!(["session-1"]));
        let (mut sent, ready) = control_plane.until("TurnReady").await;
        assert_eq!(ready.body["waiting"], json!([{ "turnId": "turn-2", "prompt": "two" }]));
        ready.stored_with(&go(&image, "turn-2", "session-1", "two"));
        let (before, complete) = control_plane.until("TurnComplete").await;
        complete.stored();
        control_plane.two_reports().await;
        sent.extend(before);
        assert_eq!(sent.iter().filter(|kind| *kind == "BoxGone").count(), 2, "{sent:?}");
    };
    ran(&mut host, &mut new, scenario).await;

    let log = new.log();
    assert!(!log.iter().any(|line| line.starts_with("boot")), "{log:?}");
    let read = |file: &str| -> Value {
        let text = std::fs::read_to_string(host.dir.join(file)).expect("a file for the previous release");
        serde_json::from_str(&text).expect("JSON")
    };
    assert_eq!(read(CHANNEL_FILE), json!({ "received": 41, "sent": 7, "unacked": [] }));
    let record = &read("boxes.json")["boxes"][0];
    assert_eq!(record["boxRetention"], "Auto");
    assert_eq!(record["idleMilliseconds"], 0);
    let rows: i64 = database
        .query_row(
            "SELECT (SELECT count(*) FROM line) + (SELECT count(*) FROM messages)",
            (),
            |row| row.get(0),
        )
        .expect("the previous release reads both tables");
    assert_eq!(rows, 0);
}

#[tokio::test]
async fn a_snapshot_done_that_waits_across_a_crash_is_stored_after_it_and_leaves_the_box_clean() {
    let mut old = host_on_socket("run-done-waiting", 1, Harness::Echo, Boot::Works);
    let mut host = host("done-waiting");
    let snapshot = old.snapshot_request(1, "session-1", 60);
    let teardown = json!({ "type": "BoxTeardown", "sessionId": "session-1", "boxId": "box-session-1" });
    old.turn("turn-1", "session-1", "one", Vec::new());
    let mut control_plane = ControlPlane::start(&mut host).await;
    let scenario = async {
        let _socket = control_plane.connect().await;
        let (_, complete) = control_plane.until("TurnComplete").await;
        control_plane.open_orders = vec![snapshot.clone()];
        complete.stored_with(&snapshot);
        control_plane.until("SnapshotDone").await;
    };
    ran(&mut host, &mut old, scenario).await;

    old.runner.abort();
    let mut standing = old.standing();
    old.keep_guest(&mut standing.boxes[0], 40);
    let mut new = old.crashed(standing, true);
    host.restart();
    let mut control_plane = ControlPlane::start(&mut host).await;
    control_plane.open_orders = vec![snapshot];
    let scenario = async {
        let _socket = control_plane.connect().await;
        let (before, done) = control_plane.until("SnapshotDone").await;
        assert!(before.is_empty(), "{before:?}");
        let report = control_plane.asked().await;
        control_plane.stand(report);
        control_plane.open_orders = vec![teardown];
        done.stored();
        let (before, gone) = control_plane.until("BoxGone").await;
        assert!(before.is_empty(), "{before:?}");
        gone.stored();
    };
    ran(&mut host, &mut new, scenario).await;

    let log = new.log();
    assert!(!log.iter().any(|line| line.starts_with("capture")), "{log:?}");
}

#[tokio::test]
async fn a_stopped_waiting_turn_has_its_end_on_disk_before_its_order_is_answered() {
    let mut lifecycle = host_on_socket("run-line-stop", 1, Harness::Echo, Boot::Works);
    let mut host = host("line-stop");
    let database = host.dir.join(line::FILE);
    let line = lifecycle.orders.line.clone();
    let mut control_plane = ControlPlane::start(&mut host).await;
    let scenario = async {
        let mut socket = control_plane.connect().await;
        order(&mut socket, &crate::line::tests::start("turn-1", "session-1", "one")).await;
        let ready = control_plane.message().await;
        assert_eq!(ready.body["type"], "TurnReady");

        let taken = order(&mut socket, &json!({ "type": "TurnStop", "turnIds": ["turn-1"] })).await;

        assert_eq!(taken["type"], "OrderTaken");
        assert!(line.is_empty());
        let stored: i64 = rusqlite::Connection::open(&database)
            .and_then(|store| {
                store.query_row(
                    "SELECT count(*) FROM messages WHERE message LIKE '%\"Cancelled\"%'",
                    (),
                    |row| row.get(0),
                )
            })
            .expect("the messages are read");
        assert_eq!(stored, 1);
    };
    ran(&mut host, &mut lifecycle, scenario).await;
}

#[tokio::test]
async fn a_report_carries_a_refused_kvm_and_the_guest_protocol_of_each_box() {
    let mut lifecycle = host_without_kvm("run-without-kvm");
    let mut host = host("without-kvm");
    host.usage.kvm_refused = lifecycle.kvm_refused.clone();
    let guest = |session: &str, protocol: u32| BoxGuest {
        session_id: session.try_into().expect("a session id"),
        box_id: format!("box-{session}").as_str().try_into().expect("a box id"),
        protocol: NonZeroU32::new(protocol).expect("a protocol"),
    };
    host.usage.guests = watch::channel(vec![guest("session-1", 19), guest("session-2", 20)]).1;
    let mut control_plane = ControlPlane::start(&mut host).await;
    let scenario = async {
        let _socket = control_plane.connect().await;
        control_plane.two_reports().await;
    };
    ran(&mut host, &mut lifecycle, scenario).await;

    let report = &control_plane.reports[1];
    assert_eq!(report["health"], "Deteriorated");
    assert_eq!(report["healthDetail"], "cannot open /dev/kvm");
    let samples = report["telemetry"]["samples"].as_array().expect("samples");
    for (session, protocol) in [("session-1", 19.0), ("session-2", 20.0)] {
        let point = samples
            .iter()
            .find(|point| point["metric"] == "box.guest.protocol" && point["dimensions"]["sessionId"] == session)
            .expect("the protocol of the guest");
        assert_eq!(point["value"], protocol);
    }
}

#[tokio::test]
async fn a_settling_handover_keeps_answering_and_reporting_until_the_boxes_are_handed_over() {
    let mut host = host("live-settle");
    let mut control_plane = ControlPlane::start(&mut host).await;
    let (commands, mut boxes) = unbounded_channel();
    let (out, mut from_box) = unbounded_channel();
    let (connected, connection) = oneshot::channel();
    let (reported, report) = oneshot::channel();
    let chunks = json!({ "type": "RestoreChunks", "turnId": "turn-1", "part": 1, "chunks": [] });
    let downloads = json!({
        "type": "RestoreDownloads", "turnId": "turn-1", "part": 1,
        "downloadExpiresAt": "2026-12-04T12:00:00Z", "packs": []
    });
    let control_plane = async {
        let socket = control_plane.connect().await;
        connected.send(()).expect("the settle waits for the connection");
        control_plane.message().await.stored_with(&downloads);
        control_plane.two_reports().await;
        reported.send(()).expect("the boxes wait for the reports");
        socket
    };
    let box_runner = async {
        let reply = loop {
            if let BoxCommand::HandOver(reply) = boxes.recv().await.expect("a handover") {
                break reply;
            }
        };
        let chunks: ChannelHostMessage = serde_json::from_value(chunks).expect("a RestoreChunks");
        assert!(out.send(Outgoing::from(chunks)).is_ok());
        let turn_id = loop {
            if let BoxCommand::Answer(Answer::Downloads(answer)) = boxes.recv().await.expect("an answer") {
                break answer.turn_id;
            }
        };
        report.await.expect("reports go out during the settle");
        reply.send(()).expect("the settle waits for the handover");
        turn_id
    };
    let mut serving = Box::pin(
        serve(
            &mut host.channel,
            Duration::from_secs(1),
            &host.usage,
            &commands,
            &mut from_box,
            &host.config,
            &host.dir,
            &host.updates,
        )
        .fuse(),
    );
    let settle = async {
        tokio::select! {
            _ = &mut serving => panic!("serving ended before the settle"),
            ready = connection => ready.expect("the host connects"),
        }
        hand_over(&commands, &host.updates, serving.as_mut(), Ok(Stopped::Updated)).await
    };
    let ((settled, ready), answered, _socket) = tokio::time::timeout(Duration::from_secs(30), async {
        tokio::join!(settle, box_runner, control_plane)
    })
    .await
    .expect("the settle ends");

    assert!(matches!(settled, Ok(Stopped::Updated)));
    assert!(ready);
    assert_eq!(answered.as_str(), "turn-1");
}

struct UpdateLines(Arc<std::sync::atomic::AtomicUsize>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for UpdateLines {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        if event.metadata().target() == "tumpel::compatibility" {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }
}

#[tokio::test]
async fn unfamiliar_orders_and_replies_are_logged_and_the_next_known_turn_runs() {
    let lines = Arc::default();
    let _guard = tracing::subscriber::set_default(tracing_subscriber::registry().with(UpdateLines(Arc::clone(&lines))));
    let mut lifecycle = host_on_socket("run-unfamiliar", 2, Harness::Echo, Boot::Works);
    let mut host = host("unfamiliar");
    let image = lifecycle.cached_image(&GuestHarnessProtocol::ShellLines).download;
    let mut setup = setup_offer("setup-1");
    setup["harness"] = json!("Tomorrow");
    let mut unfamiliar = go(&image, "turn-1", "session-1", "one");
    unfamiliar["offer"]["harness"] = json!("Tomorrow");
    let mut known = go(&image, "turn-2", "session-2", "two");
    known["offer"]["tomorrow"] = json!({ "field": 1 });
    let mut control_plane = ControlPlane::start(&mut host).await;
    control_plane.open_orders = vec![json!({ "type": "Tomorrow", "field": 1 }), setup];
    let scenario = async {
        let mut socket = control_plane.connect().await;
        control_plane.open_orders.clear();
        let tomorrow = json!({ "type": "Order", "orderId": "order-0", "order": { "type": "Tomorrow" } });
        socket
            .send(Message::text(tomorrow.to_string()))
            .await
            .expect("an unfamiliar order");
        order(&mut socket, &crate::line::tests::start("turn-1", "session-1", "one")).await;
        let (_, ready) = control_plane.until("TurnReady").await;
        ready.stored_with(&unfamiliar);
        order(&mut socket, &crate::line::tests::start("turn-2", "session-2", "two")).await;
        let (before, ready) = control_plane.until("TurnReady").await;
        assert!(before.is_empty(), "{before:?}");
        assert_eq!(ready.body["sessionId"], "session-2");
        ready.stored_with(&known);
        let (_, complete) = control_plane.until("TurnComplete").await;
        assert_eq!(complete.body["turnId"], "turn-2");
    };
    ran(&mut host, &mut lifecycle, scenario).await;

    assert_eq!(lines.load(std::sync::atomic::Ordering::SeqCst), 4);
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
