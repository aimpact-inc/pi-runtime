//! Prepare replayable provider requests and bound HTTP error diagnostics.
use crate::ai::provider::{ProviderExchange, RateLimitWindow, RateLimits};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub(super) const HTTP_ERROR_BODY_LIMIT: usize = 16 * 1024;
const MAX_PARSED_RETRY_AFTER_SECS: u64 = 86_400 * 365;
const MIN_UNIX_EPOCH_RESET_SECS: u64 = 1_000_000_000;
const MAX_UNIX_EPOCH_RESET_SECS: u64 = 253_402_300_799;

pub(super) struct PreparedJsonRequest {
    client: reqwest::Client,
    request: reqwest::Request,
}

#[derive(Default)]
pub(super) struct PreparedJsonRequestDiagnostics {
    pub(super) json_serialize_ns: u64,
    pub(super) request_build_ns: u64,
}

impl PreparedJsonRequestDiagnostics {
    fn elapsed(started: Instant) -> u64 {
        started.elapsed().as_nanos().min(u64::MAX as u128) as u64
    }
}

impl PreparedJsonRequest {
    pub(super) fn new<T: serde::Serialize + ?Sized>(
        builder: reqwest::RequestBuilder,
        body: &T,
    ) -> Result<Self, reqwest::Error> {
        Self::new_with_diagnostics(builder, body, None)
    }

    pub(super) fn new_with_diagnostics<T: serde::Serialize + ?Sized>(
        builder: reqwest::RequestBuilder,
        body: &T,
        mut diagnostics: Option<&mut PreparedJsonRequestDiagnostics>,
    ) -> Result<Self, reqwest::Error> {
        let builder = if let Some(diagnostics) = diagnostics.as_deref_mut() {
            let started = Instant::now();
            let builder = builder.json(body);
            diagnostics.json_serialize_ns = PreparedJsonRequestDiagnostics::elapsed(started);
            builder
        } else {
            builder.json(body)
        };
        let build_started = diagnostics.as_ref().map(|_| Instant::now());
        let (client, request) = builder.build_split();
        if let (Some(diagnostics), Some(started)) = (diagnostics, build_started) {
            diagnostics.request_build_ns = PreparedJsonRequestDiagnostics::elapsed(started);
        }
        Ok(Self {
            client,
            request: request?,
        })
    }

    pub(super) fn new_body(
        builder: reqwest::RequestBuilder,
        body: Vec<u8>,
        add_json_content_type: bool,
    ) -> Result<Self, reqwest::Error> {
        let builder = if add_json_content_type {
            builder.header(reqwest::header::CONTENT_TYPE, "application/json")
        } else {
            builder
        };
        let (client, request) = builder.body(body).build_split();
        Ok(Self {
            client,
            request: request?,
        })
    }

    pub(super) fn body_len(&self) -> Option<usize> {
        self.request.body()?.as_bytes().map(|body| body.len())
    }

    #[cfg(test)]
    pub(super) async fn send(
        &self,
        idle_timeout: Option<Duration>,
    ) -> Result<reqwest::Response, crate::ai::AiError> {
        self.send_with_exchange(idle_timeout, None).await
    }

    pub(super) async fn send_with_exchange(
        &self,
        idle_timeout: Option<Duration>,
        exchange: Option<&dyn ProviderExchange>,
    ) -> Result<reqwest::Response, crate::ai::AiError> {
        if let Some(exchange) = exchange {
            let Some(body) = self.request.body().and_then(|b| b.as_bytes()) else {
                return Err(crate::ai::AiError::Provider {
                    code: "request_not_replayable".into(),
                    message: "encoded JSON request body is unavailable".into(),
                });
            };
            exchange.before_send(body)?;
        }
        let request = self
            .request
            .try_clone()
            .ok_or_else(|| crate::ai::AiError::Provider {
                code: "request_not_replayable".into(),
                message: "encoded JSON request is not replayable".into(),
            })?;
        let response = self
            .client
            .execute(request)
            .await
            .map_err(transport_error)?;
        if let Some(exchange) = exchange {
            // Replace the snapshot per HTTP response so a retry never retains
            // stale quota or retry-after headers from an earlier attempt.
            let limits = extract_rate_limits(response.headers(), SystemTime::now());
            exchange.observe_rate_limits(limits.as_ref());
        }
        if response.status().is_success() {
            Ok(response)
        } else {
            Err(read_http_error(response, idle_timeout).await)
        }
    }
}

fn first_parsed<T>(
    headers: &reqwest::header::HeaderMap,
    names: &[&str],
    parse: impl Fn(&str) -> Option<T>,
) -> Option<T> {
    names.iter().find_map(|name| {
        headers
            .get(*name)
            .and_then(|value| value.to_str().ok())
            .and_then(&parse)
    })
}

fn parse_u64_strict(raw: &str) -> Option<u64> {
    let s = raw.trim();
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse().ok()
}

fn parse_fixed_digits(s: &str) -> Option<u32> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse().ok()
}

fn parse_duration_seconds(raw: &str) -> Option<f64> {
    let s = raw.trim();
    if s.is_empty() {
        return None;
    }
    if s.bytes().all(|b| b.is_ascii_digit() || b == b'.')
        && s.bytes().filter(|&b| b == b'.').count() <= 1
        && s != "."
    {
        let secs: f64 = s.parse().ok()?;
        return (secs.is_finite() && secs >= 0.0 && secs <= MAX_PARSED_RETRY_AFTER_SECS as f64)
            .then_some(secs);
    }
    let mut rest = s;
    let mut total = 0.0_f64;
    let mut saw_part = false;
    while !rest.is_empty() {
        let num_end = rest
            .find(|c: char| !(c.is_ascii_digit() || c == '.'))
            .unwrap_or(rest.len());
        if num_end == 0 {
            return None;
        }
        let num_str = &rest[..num_end];
        if num_str == "." || num_str.bytes().filter(|&b| b == b'.').count() > 1 {
            return None;
        }
        let value: f64 = num_str.parse().ok()?;
        if !value.is_finite() || value < 0.0 {
            return None;
        }
        rest = &rest[num_end..];
        let (unit_len, secs) = if rest.starts_with("ms") {
            (2, value / 1_000.0)
        } else if rest.starts_with("us") {
            (2, value / 1_000_000.0)
        } else if rest.starts_with("µs") {
            ("µs".len(), value / 1_000_000.0)
        } else if rest.starts_with("ns") {
            (2, value / 1_000_000_000.0)
        } else if rest.starts_with('h') {
            (1, value * 3_600.0)
        } else if rest.starts_with('m') {
            (1, value * 60.0)
        } else if rest.starts_with('s') {
            (1, value)
        } else {
            return None;
        };
        total += secs;
        if !total.is_finite() || total > MAX_PARSED_RETRY_AFTER_SECS as f64 {
            return None;
        }
        rest = &rest[unit_len..];
        saw_part = true;
    }
    saw_part.then_some(total)
}

/// Inverse of `days_from_civil` (Howard Hinnant's civil-from-days formula).
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(m <= 2);
    (year, m as u32, d as u32)
}

fn unix_secs_to_rfc3339(secs: u64) -> Option<String> {
    if !(MIN_UNIX_EPOCH_RESET_SECS..=MAX_UNIX_EPOCH_RESET_SECS).contains(&secs) {
        return None;
    }
    let days = (secs / 86_400) as i64;
    let sod = secs % 86_400;
    let (year, month, day) = civil_from_days(days);
    let hour = sod / 3_600;
    let minute = (sod % 3_600) / 60;
    let second = sod % 60;
    Some(format!(
        "{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z"
    ))
}

/// The instant `delay` from now, in whole seconds.
pub(crate) fn rfc3339_after(delay: Duration) -> Option<String> {
    let at = SystemTime::now().checked_add(delay)?;
    unix_secs_to_rfc3339(at.duration_since(UNIX_EPOCH).ok()?.as_secs())
}

fn parse_rfc3339(raw: &str) -> Option<String> {
    let s = raw.trim();
    if !s.is_ascii() {
        return None;
    }
    let b = s.as_bytes();
    if b.len() < 20
        || b[4] != b'-'
        || b[7] != b'-'
        || !matches!(b[10], b'T' | b't')
        || b[13] != b':'
        || b[16] != b':'
    {
        return None;
    }
    let year = parse_fixed_digits(&s[0..4])? as i64;
    let month = parse_fixed_digits(&s[5..7])?;
    let day = parse_fixed_digits(&s[8..10])?;
    let hour = parse_fixed_digits(&s[11..13])?;
    let minute = parse_fixed_digits(&s[14..16])?;
    let second = parse_fixed_digits(&s[17..19])?;
    if !(1970..=9999).contains(&year)
        || !(1..=12).contains(&month)
        || day == 0
        || day > days_in_month(year, month)
        || hour > 23
        || minute > 59
        || second > 60
    {
        return None;
    }
    let mut tz = &s[19..];
    if let Some(after_dot) = tz.strip_prefix('.') {
        let frac_len = after_dot.bytes().take_while(|c| c.is_ascii_digit()).count();
        if !(1..=9).contains(&frac_len) {
            return None;
        }
        tz = &after_dot[frac_len..];
    }
    let tz_ok = match tz.as_bytes() {
        [b'Z' | b'z'] => true,
        [b'+' | b'-', _, _, b':', _, _] => matches!(
            (parse_fixed_digits(&tz[1..3]), parse_fixed_digits(&tz[4..6])),
            (Some(oh), Some(om)) if oh <= 23 && om <= 59
        ),
        _ => false,
    };
    tz_ok.then(|| s.to_owned())
}

fn parse_reset(raw: &str, allow_unix_epoch: bool) -> Option<(Option<String>, Option<f64>)> {
    if let Some(ts) = parse_rfc3339(raw) {
        return Some((Some(ts), None));
    }
    if allow_unix_epoch {
        if let Some(secs) = parse_u64_strict(raw) {
            if let Some(ts) = unix_secs_to_rfc3339(secs) {
                return Some((Some(ts), None));
            }
        }
    }
    parse_duration_seconds(raw).map(|secs| (None, Some(secs)))
}

fn extract_window(
    headers: &reqwest::header::HeaderMap,
    limit_names: &[&str],
    remaining_names: &[&str],
    reset_names: &[&str],
    allow_unix_epoch: bool,
) -> Option<RateLimitWindow> {
    let limit = first_parsed(headers, limit_names, parse_u64_strict);
    let remaining = first_parsed(headers, remaining_names, parse_u64_strict);
    let (reset_at, reset_after_seconds) = first_parsed(headers, reset_names, |raw| {
        parse_reset(raw, allow_unix_epoch)
    })
    .unwrap_or((None, None));
    let window = RateLimitWindow {
        limit,
        remaining,
        reset_at,
        reset_after_seconds,
    };
    (!window.is_empty()).then_some(window)
}

/// Extract normalized, strictly typed rate-limit metadata from an allowlist of
/// response headers. Arbitrary strings, credentials, and unknown headers never
/// pass this boundary.
pub(super) fn extract_rate_limits(
    headers: &reqwest::header::HeaderMap,
    now: SystemTime,
) -> Option<RateLimits> {
    let limits = RateLimits {
        requests: extract_window(
            headers,
            &[
                "anthropic-ratelimit-requests-limit",
                "x-ratelimit-limit-requests",
            ],
            &[
                "anthropic-ratelimit-requests-remaining",
                "x-ratelimit-remaining-requests",
            ],
            &[
                "anthropic-ratelimit-requests-reset",
                "x-ratelimit-reset-requests",
            ],
            false,
        ),
        tokens: extract_window(
            headers,
            &[
                "anthropic-ratelimit-tokens-limit",
                "x-ratelimit-limit-tokens",
            ],
            &[
                "anthropic-ratelimit-tokens-remaining",
                "x-ratelimit-remaining-tokens",
            ],
            &[
                "anthropic-ratelimit-tokens-reset",
                "x-ratelimit-reset-tokens",
            ],
            false,
        ),
        input_tokens: extract_window(
            headers,
            &[
                "anthropic-ratelimit-input-tokens-limit",
                "x-ratelimit-limit-input-tokens",
            ],
            &[
                "anthropic-ratelimit-input-tokens-remaining",
                "x-ratelimit-remaining-input-tokens",
            ],
            &[
                "anthropic-ratelimit-input-tokens-reset",
                "x-ratelimit-reset-input-tokens",
            ],
            false,
        ),
        output_tokens: extract_window(
            headers,
            &[
                "anthropic-ratelimit-output-tokens-limit",
                "x-ratelimit-limit-output-tokens",
            ],
            &[
                "anthropic-ratelimit-output-tokens-remaining",
                "x-ratelimit-remaining-output-tokens",
            ],
            &[
                "anthropic-ratelimit-output-tokens-reset",
                "x-ratelimit-reset-output-tokens",
            ],
            false,
        ),
        general: extract_window(
            headers,
            &["x-ratelimit-limit"],
            &["x-ratelimit-remaining"],
            &["x-ratelimit-reset"],
            true,
        ),
        retry_after_seconds: parse_retry_after_headers(headers, now).map(|d| d.as_secs_f64()),
    };
    (!limits.is_empty()).then_some(limits)
}

/// Parse `retry-after-ms` (preferred) or `Retry-After` (delta-seconds or
/// RFC 9110 HTTP-date). Malformed headers are ignored so callers fall back to
/// exponential backoff.
fn parse_retry_after_headers(
    headers: &reqwest::header::HeaderMap,
    now: SystemTime,
) -> Option<Duration> {
    if let Some(raw) = headers
        .get("retry-after-ms")
        .and_then(|value| value.to_str().ok())
    {
        if let Some(delay) = parse_non_negative_millis(raw) {
            return Some(delay);
        }
    }
    let raw = headers
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|value| value.to_str().ok())?;
    parse_non_negative_seconds(raw).or_else(|| parse_http_date(raw, now))
}

fn parse_non_negative_millis(raw: &str) -> Option<Duration> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let ms: f64 = trimmed.parse().ok()?;
    if !ms.is_finite() || ms < 0.0 {
        return None;
    }
    let max_ms = (MAX_PARSED_RETRY_AFTER_SECS as f64) * 1000.0;
    if ms >= max_ms {
        return Some(Duration::from_secs(MAX_PARSED_RETRY_AFTER_SECS));
    }
    Some(Duration::from_millis(ms.ceil() as u64))
}

fn parse_non_negative_seconds(raw: &str) -> Option<Duration> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let secs: f64 = trimmed.parse().ok()?;
    if !secs.is_finite() || secs < 0.0 {
        return None;
    }
    if secs >= MAX_PARSED_RETRY_AFTER_SECS as f64 {
        return Some(Duration::from_secs(MAX_PARSED_RETRY_AFTER_SECS));
    }
    Some(Duration::from_millis((secs * 1000.0).ceil() as u64))
}

fn parse_month(name: &str) -> Option<u32> {
    match name {
        "Jan" => Some(1),
        "Feb" => Some(2),
        "Mar" => Some(3),
        "Apr" => Some(4),
        "May" => Some(5),
        "Jun" => Some(6),
        "Jul" => Some(7),
        "Aug" => Some(8),
        "Sep" => Some(9),
        "Oct" => Some(10),
        "Nov" => Some(11),
        "Dec" => Some(12),
        _ => None,
    }
}

fn parse_hms(raw: &str) -> Option<(u64, u64, u64)> {
    let mut parts = raw.split(':');
    let h: u64 = parts.next()?.parse().ok()?;
    let m: u64 = parts.next()?.parse().ok()?;
    let s: u64 = parts.next()?.parse().ok()?;
    if parts.next().is_some() || h > 23 || m > 59 || s > 60 {
        return None;
    }
    Some((h, m, s.min(59)))
}

fn days_in_month(year: i64, month: u32) -> u32 {
    let leap = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if leap {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

/// Days since 1970-01-01 using Howard Hinnant's civil-from-date formula.
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = year - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let m = i64::from(month);
    let d = i64::from(day);
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn parse_http_date(raw: &str, now: SystemTime) -> Option<Duration> {
    let trimmed = raw.trim();
    let (year, month, day, h, m, s) = if let Some((_, rest)) = trimmed.split_once(',') {
        let parts: Vec<&str> = rest.split_ascii_whitespace().collect();
        match parts.as_slice() {
            // IMF-fixdate: "Wed, 21 Oct 2015 07:28:00 GMT"
            [d, mon, y, hms, "GMT"] => {
                let day: u32 = d.parse().ok()?;
                let month = parse_month(mon)?;
                let year: i64 = y.parse().ok()?;
                let (h, m, s) = parse_hms(hms)?;
                (year, month, day, h, m, s)
            }
            // Obsolete RFC 850: "Sunday, 06-Nov-94 08:49:37 GMT"
            [dmy, hms, "GMT"] => {
                let mut segs = dmy.split('-');
                let day: u32 = segs.next()?.parse().ok()?;
                let month = parse_month(segs.next()?)?;
                let yy: i64 = segs.next()?.parse().ok()?;
                if segs.next().is_some() || !(0..=99).contains(&yy) {
                    return None;
                }
                let year = if yy < 70 { 2000 + yy } else { 1900 + yy };
                let (h, m, s) = parse_hms(hms)?;
                (year, month, day, h, m, s)
            }
            _ => return None,
        }
    } else {
        // ANSI C asctime(): "Sun Nov  6 08:49:37 1994"
        let parts: Vec<&str> = trimmed.split_ascii_whitespace().collect();
        let [_wday, mon, d, hms, y] = parts.as_slice() else {
            return None;
        };
        let month = parse_month(mon)?;
        let day: u32 = d.parse().ok()?;
        let (h, m, s) = parse_hms(hms)?;
        let year: i64 = y.parse().ok()?;
        (year, month, day, h, m, s)
    };
    if !(1970..=9999).contains(&year) || day == 0 || day > days_in_month(year, month) {
        return None;
    }
    let days = u64::try_from(days_from_civil(year, month, day)).ok()?;
    let secs = days
        .checked_mul(86_400)?
        .checked_add(h * 3600 + m * 60 + s)?;
    let target = UNIX_EPOCH.checked_add(Duration::from_secs(secs))?;
    Some(target.duration_since(now).unwrap_or(Duration::ZERO))
}

/// Keep the status and any diagnostic text already received even if the
/// response body stalls, exceeds the limit, or ends with a transport error.
async fn read_http_error(
    mut response: reqwest::Response,
    idle_timeout: Option<Duration>,
) -> crate::ai::AiError {
    let status_code = response.status().as_u16();
    let retry_after = parse_retry_after_headers(response.headers(), SystemTime::now());
    let mut body = Vec::new();
    let note = loop {
        let next_chunk = async {
            loop {
                match response.chunk().await {
                    Ok(Some(chunk)) if chunk.is_empty() => continue,
                    result => break result,
                }
            }
        };
        let result = match idle_timeout {
            Some(duration) => match tokio::time::timeout(duration, next_chunk).await {
                Ok(result) => result,
                Err(_) => break Some(format!("HTTP error body idle timeout after {duration:?}")),
            },
            None => next_chunk.await,
        };
        let chunk = match result {
            Ok(Some(chunk)) => chunk,
            Ok(None) => break None,
            Err(error) => {
                let error = error.without_url();
                break Some(format!("error reading HTTP error body: {error}"));
            }
        };
        let remaining = HTTP_ERROR_BODY_LIMIT - body.len();
        if chunk.len() > remaining {
            body.extend_from_slice(&chunk[..remaining]);
            break Some(format!(
                "HTTP error body truncated after {HTTP_ERROR_BODY_LIMIT} bytes"
            ));
        }
        body.extend_from_slice(&chunk);
    };

    let mut message = String::from_utf8(body)
        .unwrap_or_else(|error| String::from_utf8_lossy(error.as_bytes()).into_owned());
    if let Some(note) = note {
        if !message.is_empty() {
            message.push('\n');
        }
        message.push('[');
        message.push_str(&note);
        message.push(']');
    }
    if let Some(retry_after) = retry_after {
        crate::ai::AiError::HttpRetryAfter {
            status: status_code,
            message,
            retry_after,
        }
    } else {
        crate::ai::AiError::Http {
            status: Some(status_code),
            message,
        }
    }
}

fn is_invalid_data_io(io: &std::io::Error) -> bool {
    if io.kind() == std::io::ErrorKind::InvalidData {
        return true;
    }
    io.get_ref()
        .and_then(|inner| inner.downcast_ref::<std::io::Error>())
        .is_some_and(is_invalid_data_io)
}

/// Keep actionable transport diagnostics without copying endpoint credentials,
/// query strings, request headers, or arbitrary source-error text into events.
fn is_tls_or_cert_error(error: &reqwest::Error) -> bool {
    use std::error::Error;
    let mut source = error.source();
    while let Some(cause) = source {
        let text = cause.to_string().to_ascii_lowercase();
        if [
            "certificate",
            "self signed",
            "self-signed",
            "unknown issuer",
            "untrusted",
            "tls",
            "ssl",
            "x509",
            "invalid peer",
            "hostname mismatch",
            "record overflow",
            "bad record",
            "wrong version",
            "protocol version",
            "handshake",
            "received corrupt message",
            "received fatal alert",
            "peer is incompatible",
            "peer misbehaved",
            "excess record size",
            "cannot decrypt peer's message",
            "encrypted client hello",
        ]
        .iter()
        .any(|needle| text.contains(needle))
        {
            return true;
        }
        if error.is_connect()
            && cause
                .downcast_ref::<std::io::Error>()
                .is_some_and(is_invalid_data_io)
        {
            return true;
        }
        source = cause.source();
    }
    false
}

fn transport_error(error: reqwest::Error) -> crate::ai::AiError {
    use std::error::Error;
    use std::fmt::Write;

    let error = error.without_url();
    if is_tls_or_cert_error(&error) {
        return crate::ai::AiError::Provider {
            code: "tls_error".into(),
            message: "TLS certificate or handshake verification failed".into(),
        };
    }
    if error.is_builder() {
        return crate::ai::AiError::Provider {
            code: "invalid_request".into(),
            message: "invalid HTTP request".into(),
        };
    }
    let mut message = format!(
        "http transport error (connect={}, timed_out={}, request={}, body={}): {}",
        error.is_connect(),
        error.is_timeout(),
        error.is_request(),
        error.is_body(),
        error,
    );
    let mut source = error.source();
    // Only typed OS causes are retained. Generic source Display/Debug can
    // contain arbitrary provider/proxy URLs or credentials; do not stringify it.
    while let Some(cause) = source {
        if let Some(io) = cause.downcast_ref::<std::io::Error>() {
            let _ = write!(
                message,
                "; io_kind={:?}, os_error={:?}",
                io.kind(),
                io.raw_os_error()
            );
        }
        source = cause.source();
    }
    if error.is_timeout() {
        return crate::ai::AiError::Timeout {
            message: format!("http error: {message}"),
        };
    }
    crate::ai::AiError::Http {
        status: None,
        message,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

    async fn http_error_fixture(
        status: u16,
        body: Vec<u8>,
        missing_bytes: usize,
        hold_open: bool,
    ) -> (PreparedJsonRequest, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut socket = BufReader::new(socket);
            let mut line = String::new();
            loop {
                assert_ne!(socket.read_line(&mut line).await.unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                line.clear();
            }
            let headers = format!(
                "HTTP/1.1 {status} Fixture Error\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len() + missing_bytes,
            );
            socket.write_all(headers.as_bytes()).await.unwrap();
            socket.write_all(&body).await.unwrap();
            if hold_open {
                std::future::pending::<()>().await;
            }
            socket.shutdown().await.unwrap();
        });
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let request = PreparedJsonRequest::new_body(
            client
                .get(format!("http://{address}/"))
                .timeout(Duration::from_secs(5)),
            Vec::new(),
            false,
        )
        .unwrap();
        (request, server)
    }

    #[tokio::test]
    async fn http_error_body_preserves_complete_text_at_the_limit() {
        let body = "é".repeat(HTTP_ERROR_BODY_LIMIT / 2);
        let (request, server) = http_error_fixture(400, body.as_bytes().to_vec(), 0, false).await;
        let error = request.send(None).await.unwrap_err();
        server.await.unwrap();
        assert!(!error.is_retryable());
        assert_eq!(
            error,
            crate::ai::AiError::Http {
                status: Some(400),
                message: body,
            }
        );
    }

    #[tokio::test]
    async fn http_error_body_preserves_retryable_status_and_bounds_split_utf8() {
        let prefix = "a".repeat(HTTP_ERROR_BODY_LIMIT - 1);
        let body = format!("{prefix}é{}", "omitted".repeat(4096));
        let (request, server) = http_error_fixture(503, body.into_bytes(), 0, false).await;
        let error = request.send(None).await.unwrap_err();
        // The client may stop reading before the server finishes writing.
        server.abort();
        let _ = server.await;
        assert!(error.is_retryable());
        assert_eq!(
            error,
            crate::ai::AiError::Http {
                status: Some(503),
                message: format!(
                    "{prefix}�\n[HTTP error body truncated after {HTTP_ERROR_BODY_LIMIT} bytes]"
                ),
            }
        );
    }

    #[tokio::test]
    async fn http_error_body_idle_timeout_keeps_received_text() {
        let (request, server) = http_error_fixture(400, b"partial".to_vec(), 1, true).await;
        let error = request
            .send(Some(Duration::from_millis(200)))
            .await
            .unwrap_err();
        server.abort();
        let _ = server.await;
        assert_eq!(
            error,
            crate::ai::AiError::Http {
                status: Some(400),
                message: "partial\n[HTTP error body idle timeout after 200ms]".into(),
            }
        );
    }

    #[tokio::test]
    async fn incomplete_http_error_body_keeps_received_text() {
        let (request, server) = http_error_fixture(429, b"partial".to_vec(), 1, false).await;
        let error = request.send(None).await.unwrap_err();
        server.await.unwrap();
        assert!(error.is_retryable());
        let crate::ai::AiError::Http { status, message } = error else {
            panic!("expected HTTP error, got {error}");
        };
        assert_eq!(status, Some(429));
        assert!(
            message.starts_with("partial\n[error reading HTTP error body: "),
            "{message}"
        );
    }

    #[tokio::test]
    async fn connection_failure_keeps_os_cause_but_not_request_url() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        // Windows retries a refused loopback connection for about two seconds.
        let request = PreparedJsonRequest::new(
            client
                .post(format!(
                    "http://user:fixture-sentinel@{address}/private-path?key=fixture-query"
                ))
                .timeout(std::time::Duration::from_secs(30)),
            &(),
        )
        .unwrap();
        let error = request.send(None).await.unwrap_err();
        assert!(error.is_retryable());
        let text = error.to_string();
        assert!(text.contains("connect=true"), "{text}");
        assert!(text.contains("io_kind=ConnectionRefused"), "{text}");
        assert!(text.contains("os_error=Some("), "{text}");
        for sensitive in [
            "fixture-sentinel",
            "fixture-query",
            "private-path",
            &address.to_string(),
        ] {
            assert!(!text.contains(sensitive), "{text}");
        }
    }

    #[tokio::test]
    async fn response_header_timeout_is_classified_without_changing_retryability() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (_socket, _) = listener.accept().await.unwrap();
            std::future::pending::<()>().await;
        });
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let request = PreparedJsonRequest::new(
            client
                .post(format!("http://{address}/"))
                .timeout(std::time::Duration::from_millis(100)),
            &(),
        )
        .unwrap();
        let error = request.send(None).await.unwrap_err();
        server.abort();
        let _ = server.await;
        assert!(error.is_retryable());
        assert!(error.to_string().contains("timed_out=true"), "{error}");
        assert!(!error.to_string().contains(&address.to_string()), "{error}");
    }

    struct Counted<'a>(&'a AtomicUsize);
    impl serde::Serialize for Counted<'_> {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            self.0.fetch_add(1, Ordering::SeqCst);
            serializer.serialize_str(&"history 🐈\n".repeat(4096))
        }
    }

    #[test]
    fn retry_clones_share_encoded_bytes_and_preserve_custom_headers() {
        let calls = AtomicUsize::new(0);
        let client = reqwest::Client::new();
        let prepared = PreparedJsonRequest::new(
            client
                .post("http://127.0.0.1/request")
                .header("Content-Type", "application/x-rpi-json")
                .header("x-test", "kept")
                .timeout(std::time::Duration::from_secs(7)),
            &Counted(&calls),
        )
        .unwrap();
        for _ in 0..8 {
            let request = prepared.request.try_clone().unwrap();
            let bytes = request.body().unwrap().as_bytes().unwrap();
            assert_eq!(
                bytes.as_ptr(),
                prepared
                    .request
                    .body()
                    .unwrap()
                    .as_bytes()
                    .unwrap()
                    .as_ptr()
            );
            assert_eq!(
                serde_json::from_slice::<String>(bytes).unwrap(),
                "history 🐈\n".repeat(4096)
            );
            assert_eq!(request.headers()["content-type"], "application/x-rpi-json");
            assert_eq!(request.headers()["x-test"], "kept");
            assert_eq!(request.timeout(), Some(&std::time::Duration::from_secs(7)));
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn preencoded_body_matches_json_request_headers_and_bytes() {
        let client = reqwest::Client::new();
        let body = r#"{"history":"hello 🐈"}"#.as_bytes().to_vec();
        let encoded = PreparedJsonRequest::new(
            client.post("http://127.0.0.1/request"),
            &serde_json::json!({"history": "hello 🐈"}),
        )
        .unwrap();
        let preencoded = PreparedJsonRequest::new_body(
            client.post("http://127.0.0.1/request"),
            body.clone(),
            true,
        )
        .unwrap();

        let custom = PreparedJsonRequest::new_body(
            client
                .post("http://127.0.0.1/request")
                .header("content-type", "application/x-rpi-json"),
            body.clone(),
            false,
        )
        .unwrap();

        let encoded_request = &encoded.request;
        let preencoded_request = &preencoded.request;
        assert_eq!(
            encoded_request.body().unwrap().as_bytes(),
            preencoded_request.body().unwrap().as_bytes()
        );
        assert_eq!(
            encoded_request.headers().get("content-type"),
            preencoded_request.headers().get("content-type")
        );
        assert_eq!(
            custom.request.headers().get("content-type").unwrap(),
            "application/x-rpi-json"
        );
    }

    #[test]
    fn invalid_url_or_headers_are_rejected_before_sending() {
        let client = reqwest::Client::new();
        assert!(PreparedJsonRequest::new(client.post("not a URL"), &()).is_err());
        assert!(PreparedJsonRequest::new(
            client
                .post("http://127.0.0.1")
                .header("x-test", "invalid\nvalue"),
            &()
        )
        .is_err());
    }

    #[tokio::test]
    async fn tls_handshake_error_maps_to_non_retryable_provider_error() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = [0u8; 2048];
                let _ = sock.read(&mut buf).await;
                let _ = sock.write_all(b"HTTP/1.1 400 Bad Request\r\n\r\n").await;
                let _ = sock.flush().await;
                while matches!(sock.read(&mut buf).await, Ok(n) if n > 0) {}
            }
        });
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let prepared = PreparedJsonRequest::new_body(
            client
                .post(format!("https://{addr}/v1/chat/completions"))
                .timeout(Duration::from_secs(5)),
            Vec::new(),
            false,
        )
        .unwrap();
        let err = prepared.send(None).await.unwrap_err();
        server.await.unwrap();
        assert!(!err.is_retryable(), "{err:?}");
        assert!(
            matches!(err, crate::ai::AiError::Provider { ref code, .. } if code == "tls_error"),
            "expected tls_error, got {err:?}"
        );
    }

    #[test]
    fn retry_after_headers_parse_ms_seconds_http_date_and_precedence() {
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert("retry-after-ms", "250".parse().unwrap());
        headers.insert(reqwest::header::RETRY_AFTER, "5".parse().unwrap());
        let now = UNIX_EPOCH + Duration::from_secs(1_445_412_470); // 10s before RFC 9110 example
        assert_eq!(
            parse_retry_after_headers(&headers, now),
            Some(Duration::from_millis(250))
        );

        headers.clear();
        headers.insert(reqwest::header::RETRY_AFTER, "1.5".parse().unwrap());
        assert_eq!(
            parse_retry_after_headers(&headers, now),
            Some(Duration::from_millis(1500))
        );

        headers.clear();
        headers.insert(
            reqwest::header::RETRY_AFTER,
            "Wed, 21 Oct 2015 07:28:00 GMT".parse().unwrap(),
        );
        assert_eq!(
            parse_retry_after_headers(&headers, now),
            Some(Duration::from_secs(10))
        );
        // Past date saturates to zero.
        let past = UNIX_EPOCH + Duration::from_secs(1_445_412_500);
        assert_eq!(
            parse_retry_after_headers(&headers, past),
            Some(Duration::ZERO)
        );

        headers.clear();
        headers.insert("retry-after-ms", "-5".parse().unwrap());
        headers.insert(reqwest::header::RETRY_AFTER, "not-a-date".parse().unwrap());
        assert_eq!(parse_retry_after_headers(&headers, now), None);
    }

    #[tokio::test]
    async fn http_error_preserves_retry_after_ms_and_json_body() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let body = r#"{"error":{"code":"rate_limit_exceeded"}}"#;
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut socket = BufReader::new(socket);
            let mut line = String::new();
            loop {
                assert_ne!(socket.read_line(&mut line).await.unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                line.clear();
            }
            let reply = format!(
                "HTTP/1.1 429 Too Many Requests\r\nRetry-After-Ms: 325\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len(),
            );
            socket.write_all(reply.as_bytes()).await.unwrap();
            socket.shutdown().await.unwrap();
        });
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let request = PreparedJsonRequest::new_body(
            client
                .get(format!("http://{address}/"))
                .timeout(Duration::from_secs(5)),
            Vec::new(),
            false,
        )
        .unwrap();
        let err = request.send(None).await.unwrap_err();
        server.await.unwrap();
        assert!(err.is_retryable());
        assert_eq!(err.retry_after(), Some(Duration::from_millis(325)));
        assert_eq!(
            err,
            crate::ai::AiError::HttpRetryAfter {
                status: 429,
                message: body.into(),
                retry_after: Duration::from_millis(325),
            }
        );
    }

    #[test]
    fn extract_rate_limits_normalizes_allowlisted_headers_and_rejects_secrets() {
        let now = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let empty = reqwest::header::HeaderMap::new();
        assert_eq!(extract_rate_limits(&empty, now), None);

        let mut headers = reqwest::header::HeaderMap::new();
        // OpenAI-style durations, generic epoch reset, and zero values.
        headers.insert("x-ratelimit-limit-requests", "100".parse().unwrap());
        headers.insert("x-ratelimit-remaining-requests", "0".parse().unwrap());
        headers.insert("x-ratelimit-reset-requests", "1m30s".parse().unwrap());
        headers.insert("x-ratelimit-limit-tokens", "50000".parse().unwrap());
        headers.insert("x-ratelimit-remaining-tokens", "49500".parse().unwrap());
        headers.insert("x-ratelimit-reset-tokens", "120ms".parse().unwrap());
        headers.insert("x-ratelimit-limit", "10".parse().unwrap());
        headers.insert("x-ratelimit-remaining", "9".parse().unwrap());
        headers.insert("x-ratelimit-reset", "1700000000".parse().unwrap());
        headers.insert("retry-after", "0".parse().unwrap());
        // Decoy secrets and malformed values must never cross the boundary.
        headers.insert("set-cookie", "sid=secret".parse().unwrap());
        headers.insert("authorization", "Bearer sk-secret".parse().unwrap());
        headers.insert("x-ratelimit-token", "sk-secret".parse().unwrap());
        headers.insert(
            "x-ratelimit-limit-input-tokens",
            "Bearer sk-secret".parse().unwrap(),
        );
        headers.insert(
            "x-ratelimit-reset-input-tokens",
            "1s trailing".parse().unwrap(),
        );
        headers.insert(
            "anthropic-ratelimit-output-tokens-reset",
            "2026-02-30T10:00:00Z".parse().unwrap(),
        );
        // Non-ASCII bytes at timestamp delimiters must be rejected without panicking.
        headers.insert(
            "anthropic-ratelimit-requests-reset",
            reqwest::header::HeaderValue::from_bytes(b"2026\xc3\xa9-01-01T00:00:00Z").unwrap(),
        );

        let limits = extract_rate_limits(&headers, now).unwrap();
        assert_eq!(
            limits,
            RateLimits {
                requests: Some(RateLimitWindow {
                    limit: Some(100),
                    remaining: Some(0),
                    reset_at: None,
                    reset_after_seconds: Some(90.0),
                }),
                tokens: Some(RateLimitWindow {
                    limit: Some(50_000),
                    remaining: Some(49_500),
                    reset_at: None,
                    reset_after_seconds: Some(0.12),
                }),
                input_tokens: None,
                output_tokens: None,
                general: Some(RateLimitWindow {
                    limit: Some(10),
                    remaining: Some(9),
                    reset_at: Some("2023-11-14T22:13:20Z".into()),
                    reset_after_seconds: None,
                }),
                retry_after_seconds: Some(0.0),
            }
        );

        // Anthropic RFC 3339 timestamps and millisecond retry-after precedence.
        headers.clear();
        headers.insert("anthropic-ratelimit-requests-limit", "50".parse().unwrap());
        headers.insert(
            "anthropic-ratelimit-requests-remaining",
            "48".parse().unwrap(),
        );
        headers.insert(
            "anthropic-ratelimit-requests-reset",
            "2026-12-25T10:00:00.250Z".parse().unwrap(),
        );
        headers.insert("retry-after", "5".parse().unwrap());
        headers.insert("retry-after-ms", "325".parse().unwrap());
        let anthropic = extract_rate_limits(&headers, now).unwrap();
        assert_eq!(
            anthropic.requests.unwrap(),
            RateLimitWindow {
                limit: Some(50),
                remaining: Some(48),
                reset_at: Some("2026-12-25T10:00:00.250Z".into()),
                reset_after_seconds: None,
            }
        );
        assert_eq!(anthropic.retry_after_seconds, Some(0.325));
        assert_eq!(parse_duration_seconds("1h2m3ms"), Some(3_720.003));
        assert_eq!(parse_duration_seconds("6m0s"), Some(360.0));
        assert_eq!(parse_duration_seconds("999999999999s"), None);
    }

    #[tokio::test]
    async fn send_with_exchange_captures_non_stream_headers_and_clears_stale_snapshots() {
        use std::sync::Mutex;

        struct RecordingExchange(Mutex<Vec<Option<RateLimits>>>);
        impl ProviderExchange for RecordingExchange {
            fn prepare(&self, _body: &mut serde_json::Value) -> Result<(), String> {
                Ok(())
            }
            fn observe_rate_limits(&self, limits: Option<&RateLimits>) {
                self.0.lock().unwrap().push(limits.cloned());
            }
            fn observe(&self, _kind: &str, _frame: &serde_json::Value) {}
            fn failed(&self, _error: &crate::ai::AiError) {}
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for (status, extra, body) in [
                (
                    429,
                    "x-ratelimit-remaining-requests: 0\r\nretry-after-ms: 250\r\n",
                    r#"{"error":{"code":"rate_limit_exceeded"}}"#,
                ),
                (
                    200,
                    "x-ratelimit-limit-requests: 10\r\nx-ratelimit-remaining-requests: 9\r\n",
                    r#"{"ok":true}"#,
                ),
                (200, "", r#"{"ok":true}"#),
            ] {
                let (socket, _) = listener.accept().await.unwrap();
                let mut socket = BufReader::new(socket);
                let mut line = String::new();
                loop {
                    assert_ne!(socket.read_line(&mut line).await.unwrap(), 0);
                    if line == "\r\n" {
                        break;
                    }
                    line.clear();
                }
                let reply = format!(
                    "HTTP/1.1 {status} Test\r\nContent-Type: application/json\r\n{extra}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len(),
                );
                socket.write_all(reply.as_bytes()).await.unwrap();
                socket.shutdown().await.unwrap();
            }
        });

        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let request = PreparedJsonRequest::new_body(
            client
                .get(format!("http://{address}/"))
                .timeout(Duration::from_secs(5)),
            Vec::new(),
            false,
        )
        .unwrap();
        let exchange = RecordingExchange(Mutex::new(Vec::new()));
        assert!(request
            .send_with_exchange(None, Some(&exchange))
            .await
            .is_err());
        let ok1 = request
            .send_with_exchange(None, Some(&exchange))
            .await
            .unwrap();
        assert_eq!(ok1.text().await.unwrap(), r#"{"ok":true}"#);
        let ok2 = request
            .send_with_exchange(None, Some(&exchange))
            .await
            .unwrap();
        assert_eq!(ok2.text().await.unwrap(), r#"{"ok":true}"#);
        server.await.unwrap();

        let observed = exchange.0.lock().unwrap();
        assert_eq!(observed.len(), 3);
        assert_eq!(
            observed[0].as_ref().unwrap().retry_after_seconds,
            Some(0.25)
        );
        assert_eq!(
            observed[0]
                .as_ref()
                .unwrap()
                .requests
                .as_ref()
                .unwrap()
                .remaining,
            Some(0)
        );
        assert_eq!(
            observed[1]
                .as_ref()
                .unwrap()
                .requests
                .as_ref()
                .unwrap()
                .remaining,
            Some(9)
        );
        assert_eq!(observed[1].as_ref().unwrap().retry_after_seconds, None);
        assert_eq!(observed[2], None);
    }
}
