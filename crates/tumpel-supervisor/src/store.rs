use std::fmt;
use std::future::Future;
use std::hash::{BuildHasher, RandomState};
use std::path::Path;
use std::time::Duration;

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, CONTENT_LENGTH, RANGE};
use reqwest::StatusCode;
use tokio::io::AsyncWriteExt;
use tokio::time::{timeout_at, Instant};

pub enum TransferError {
    Transient(String),
    Expired(String),
    Refused(String),
    Unreadable(String),
}

impl fmt::Display for TransferError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Transient(detail) | Self::Expired(detail) | Self::Refused(detail) | Self::Unreadable(detail) => {
                out.write_str(detail)
            }
        }
    }
}

impl From<TransferError> for String {
    fn from(error: TransferError) -> Self {
        error.to_string()
    }
}

pub struct GaveUp {
    pub error: TransferError,
    pub attempts: u32,
}

impl fmt::Display for GaveUp {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str(&counted(&self.error, self.attempts))
    }
}

pub fn counted(detail: impl fmt::Display, attempts: u32) -> String {
    match attempts {
        1 => format!("{detail} (1 attempt)"),
        attempts => format!("{detail} ({attempts} attempts)"),
    }
}

pub type Unrenewable = std::future::Ready<Result<String, GaveUp>>;

pub const TRANSFER_ATTEMPTS: u32 = 10;
const FIRST_WAIT: Duration = Duration::from_millis(250);
const LAST_WAIT: Duration = Duration::from_secs(8);

pub async fn transfer<E, F, R>(
    deadline: Instant,
    mut url: String,
    send: impl Fn(String) -> F,
    mut renewal: Option<R>,
) -> Result<u32, E>
where
    E: From<GaveUp>,
    F: Future<Output = Result<(), TransferError>>,
    R: Future<Output = Result<String, E>>,
{
    let mut attempt = 1;
    loop {
        let started = Instant::now();
        let bound = started + deadline.saturating_duration_since(started) / 2;
        let error = match timeout_at(bound, send(url.clone())).await {
            Ok(Ok(())) => return Ok(attempt),
            Ok(Err(error)) => error,
            Err(_) => TransferError::Transient(format!(
                "{} did not answer within {:?}",
                without_query(&url),
                bound - started
            )),
        };
        let gave_up = GaveUp {
            error,
            attempts: attempt,
        };
        match gave_up.error {
            _ if attempt >= TRANSFER_ATTEMPTS => return Err(gave_up.into()),
            TransferError::Transient(_) => wait(attempt).await,
            TransferError::Expired(_) => match renewal.take() {
                Some(renewed) => url = renewed.await?,
                None => return Err(gave_up.into()),
            },
            TransferError::Refused(_) | TransferError::Unreadable(_) => return Err(gave_up.into()),
        }
        attempt += 1;
    }
}

#[must_use]
fn backoff(attempt: u32, jitter: u16) -> Duration {
    let wait = FIRST_WAIT
        .saturating_mul(1 << attempt.saturating_sub(1).min(16))
        .min(LAST_WAIT);
    let half = wait / 2;
    half + half.mul_f64(f64::from(jitter) / f64::from(u16::MAX))
}

async fn wait(attempt: u32) {
    tokio::time::sleep(backoff(attempt, jitter())).await;
}

#[must_use]
pub fn jitter() -> u16 {
    let [low, high, ..] = RandomState::new().hash_one(()).to_le_bytes();
    u16::from_le_bytes([low, high])
}

pub trait Store: Send + Sync + 'static {
    fn upload(&self, url: &str, file: &Path) -> impl Future<Output = Result<(), TransferError>> + Send;
    fn upload_checked(
        &self,
        url: &str,
        file: &Path,
        sha256: &str,
    ) -> impl Future<Output = Result<(), TransferError>> + Send;
    fn download(&self, url: &str, file: &Path) -> impl Future<Output = Result<(), TransferError>> + Send;
    fn download_range(
        &self,
        url: &str,
        file: &Path,
        first: u64,
        last: u64,
    ) -> impl Future<Output = Result<(), TransferError>> + Send;
}

pub struct HttpStore(reqwest::Client);

impl HttpStore {
    pub fn new() -> Result<Self, String> {
        reqwest::Client::builder()
            .retry(reqwest::retry::never())
            .build()
            .map(Self)
            .map_err(|error| format!("building the snapshot HTTP client: {error}"))
    }

    async fn put(&self, url: &str, file: &Path, headers: HeaderMap) -> Result<(), TransferError> {
        let opened = tokio::fs::File::open(file)
            .await
            .map_err(|error| TransferError::Unreadable(format!("opening {}: {error}", file.display())))?;
        let size = opened
            .metadata()
            .await
            .map_err(|error| TransferError::Unreadable(format!("sizing {}: {error}", file.display())))?
            .len();
        let request = self
            .0
            .put(url)
            .header(CONTENT_LENGTH, size)
            .headers(headers)
            .body(reqwest::Body::from(opened));
        let response = self.execute("PUT", url, request).await?;
        let status = response.status();
        if status.is_success() {
            return Ok(());
        }
        Err(failed(status, format!("PUT {} answered {status}", without_query(url))))
    }

    async fn execute(
        &self,
        method: &str,
        url: &str,
        request: reqwest::RequestBuilder,
    ) -> Result<reqwest::Response, TransferError> {
        let request = request.build().map_err(|error| {
            TransferError::Refused(format!("{method} {}: {}", without_query(url), error.without_url()))
        })?;
        self.0.execute(request).await.map_err(|error| {
            TransferError::Transient(format!("{method} {}: {}", without_query(url), error.without_url()))
        })
    }

    async fn get(
        &self,
        url: &str,
        file: &Path,
        headers: HeaderMap,
        accepts: fn(StatusCode) -> bool,
    ) -> Result<(), TransferError> {
        let mut response = self.execute("GET", url, self.0.get(url).headers(headers)).await?;
        let status = response.status();
        if !accepts(status) {
            return Err(failed(status, format!("GET {} answered {status}", without_query(url))));
        }
        let mut out = tokio::fs::File::create(file)
            .await
            .map_err(|error| TransferError::Refused(format!("creating {}: {error}", file.display())))?;
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|error| TransferError::Transient(format!("GET {}: {}", without_query(url), error.without_url())))?
        {
            out.write_all(&chunk)
                .await
                .map_err(|error| TransferError::Refused(format!("writing {}: {error}", file.display())))?;
        }
        out.flush()
            .await
            .map_err(|error| TransferError::Refused(format!("writing {}: {error}", file.display())))
    }
}

fn failed(status: StatusCode, detail: String) -> TransferError {
    match status {
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => TransferError::Expired(detail),
        StatusCode::REQUEST_TIMEOUT | StatusCode::TOO_MANY_REQUESTS => TransferError::Transient(detail),
        _ if status.is_server_error() => TransferError::Transient(detail),
        _ => TransferError::Refused(detail),
    }
}

fn without_query(url: &str) -> &str {
    url.split('?').next().unwrap_or(url)
}

pub fn checksum(sha256: &str) -> Result<String, String> {
    let bytes = (0..sha256.len())
        .step_by(2)
        .map(|at| {
            sha256
                .get(at..at + 2)
                .and_then(|pair| u8::from_str_radix(pair, 16).ok())
                .ok_or_else(|| format!("{sha256} is no hex SHA-256 digest"))
        })
        .collect::<Result<Vec<u8>, String>>()?;
    if bytes.len() != 32 {
        return Err(format!("{sha256} is no hex SHA-256 digest"));
    }
    Ok(STANDARD.encode(bytes))
}

impl Store for HttpStore {
    async fn upload(&self, url: &str, file: &Path) -> Result<(), TransferError> {
        self.put(url, file, HeaderMap::new()).await
    }

    async fn upload_checked(&self, url: &str, file: &Path, sha256: &str) -> Result<(), TransferError> {
        let value = checksum(sha256)
            .and_then(|value| HeaderValue::from_str(&value).map_err(|error| error.to_string()))
            .map_err(TransferError::Unreadable)?;
        self.put(
            url,
            file,
            HeaderMap::from_iter([(HeaderName::from_static("x-amz-checksum-sha256"), value)]),
        )
        .await
    }

    async fn download(&self, url: &str, file: &Path) -> Result<(), TransferError> {
        self.get(url, file, HeaderMap::new(), |status| status.is_success())
            .await
    }

    async fn download_range(&self, url: &str, file: &Path, first: u64, last: u64) -> Result<(), TransferError> {
        let range = HeaderValue::from_str(&format!("bytes={first}-{last}"))
            .map_err(|error| TransferError::Refused(error.to_string()))?;
        self.get(url, file, HeaderMap::from_iter([(RANGE, range)]), |status| {
            status == StatusCode::PARTIAL_CONTENT
        })
        .await
    }
}

#[cfg(test)]
mod tests;
