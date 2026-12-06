use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::Instant;

pub const BUCKET: &str = "https://store.example";

pub enum Fault {
    Pass,
    Status(u16),
    StatusThenStall(u16),
    Stall,
    Trickle(Duration),
}

#[derive(Debug, Clone)]
pub struct Seen {
    pub at: Instant,
    pub target: String,
    pub checksum: Option<String>,
}

#[derive(Clone)]
pub struct ObjectServer {
    pub base: String,
    objects: Arc<Mutex<HashMap<String, Vec<u8>>>>,
    faults: Arc<Mutex<VecDeque<Fault>>>,
    seen: Arc<Mutex<Vec<Seen>>>,
}

impl ObjectServer {
    pub async fn start(objects: Arc<Mutex<HashMap<String, Vec<u8>>>>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("a loopback port");
        let server = Self {
            base: format!("http://{}", listener.local_addr().expect("an address")),
            objects,
            faults: Arc::default(),
            seen: Arc::default(),
        };
        let serving = server.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(serving.clone().answer(stream));
            }
        });
        server
    }

    pub fn fail(&self, faults: impl IntoIterator<Item = Fault>) {
        self.faults.lock().expect("faults").extend(faults);
    }

    pub fn seen(&self) -> Vec<Seen> {
        self.seen.lock().expect("seen").clone()
    }

    async fn answer(self, mut stream: TcpStream) {
        let mut buffer = Vec::new();
        let head_end = loop {
            if let Some(at) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
                break at + 4;
            }
            let mut chunk = [0; 4096];
            let read = stream.read(&mut chunk).await.expect("a request");
            assert!(read > 0, "the connection closed mid-request");
            buffer.extend_from_slice(&chunk[..read]);
        };
        let head = String::from_utf8(buffer[..head_end].to_vec()).expect("an ASCII head");
        let mut lines = head.split("\r\n");
        let mut request_line = lines.next().expect("a request line").split(' ');
        let method = request_line.next().expect("a method").to_string();
        let target = request_line.next().expect("a target").to_string();
        let headers: HashMap<String, String> = lines
            .filter_map(|line| line.split_once(": "))
            .map(|(name, value)| (name.to_ascii_lowercase(), value.to_string()))
            .collect();
        let length: usize = headers
            .get("content-length")
            .map_or(0, |value| value.parse().expect("a length"));
        let mut body = buffer[head_end..].to_vec();
        while body.len() < length {
            let mut chunk = [0; 4096];
            let read = stream.read(&mut chunk).await.expect("a body");
            if read == 0 {
                return;
            }
            body.extend_from_slice(&chunk[..read]);
        }
        self.seen.lock().expect("seen").push(Seen {
            at: Instant::now(),
            target: target.clone(),
            checksum: headers.get("x-amz-checksum-sha256").cloned(),
        });
        let path = target.split('?').next().expect("a path");
        let fault = (path.starts_with("/packs/") || method == "PUT")
            .then(|| self.faults.lock().expect("faults").pop_front())
            .flatten();
        let (status, reply) = match &fault {
            Some(Fault::Stall) => {
                std::future::pending::<()>().await;
                return;
            }
            Some(Fault::Status(status)) => (*status, Vec::new()),
            Some(Fault::StatusThenStall(status)) => {
                let head = format!("HTTP/1.1 {status} X\r\ncontent-length: 100\r\nconnection: close\r\n\r\n");
                stream.write_all(head.as_bytes()).await.expect("a response head");
                std::future::pending::<()>().await;
                return;
            }
            Some(Fault::Pass | Fault::Trickle(_)) | None => self.object(&method, path, &headers, body),
        };
        let head = format!(
            "HTTP/1.1 {status} X\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
            reply.len()
        );
        stream.write_all(head.as_bytes()).await.expect("a response head");
        let Some(Fault::Trickle(every)) = fault else {
            stream.write_all(&reply).await.expect("a response body");
            return;
        };
        for byte in reply {
            tokio::time::sleep(every).await;
            stream.write_all(&[byte]).await.expect("a response byte");
        }
    }

    fn object(&self, method: &str, path: &str, headers: &HashMap<String, String>, body: Vec<u8>) -> (u16, Vec<u8>) {
        let key = format!("{BUCKET}{path}");
        let mut objects = self.objects.lock().expect("objects");
        if method == "PUT" {
            let digest = STANDARD.encode(ring::digest::digest(&ring::digest::SHA256, &body));
            if headers.get("x-amz-checksum-sha256").is_some_and(|sent| *sent != digest) {
                return (400, b"BadDigest".to_vec());
            }
            objects.insert(key, body);
            return (200, Vec::new());
        }
        let Some(object) = objects.get(&key) else {
            return (404, Vec::new());
        };
        let Some(range) = headers.get("range").and_then(|range| range.strip_prefix("bytes=")) else {
            return (200, object.clone());
        };
        let (first, last) = range.split_once('-').expect("a byte range");
        let range = first.parse::<usize>().expect("a first byte")..=last.parse::<usize>().expect("a last byte");
        object.get(range).map_or((416, Vec::new()), |part| (206, part.to_vec()))
    }
}

pub fn backed_off(times: &[Instant]) -> bool {
    let waits_ms = [
        (125, 250),
        (250, 500),
        (500, 1000),
        (1000, 2000),
        (2000, 4000),
        (4000, 8000),
        (4000, 8000),
        (4000, 8000),
        (4000, 8000),
    ];
    times.windows(2).zip(waits_ms).all(|(pair, (least, most))| {
        (Duration::from_millis(least)..=Duration::from_millis(most)).contains(&(pair[1] - pair[0]))
    })
}
