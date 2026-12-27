/*
 * SPDX-FileCopyrightText: 2020 Stalwart Labs LLC <hello@stalw.art>
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

//! Reading a source through a relay instead of directly.
//!
//! A relay holds the source credential and decides, request by request, what this process may
//! read. The archive keeps recording the real source address, so an import can move between
//! direct and relayed runs without re-downloading anything. Only the transport changes:
//!
//! * HTTP sources: every request goes to the one relay URL, with the address it is meant for in
//!   `X-Relay-Url` and the relay's own credential as the bearer. The source credential is not
//!   needed here at all.
//! * IMAP and ManageSieve: the same URL is upgraded (HTTP/1.1 `Upgrade`) to a byte stream that
//!   the relay has already signed in at the source.
//!
//! A relayed answer must say that it came from the source (`X-Relay-Upstream-Status`). Anything
//! else, such as an error page of a proxy in between, is the relay path failing. That difference
//! matters: a 404 from the source means the item is gone, while a 404 from a broken path would
//! make an import skip live items without a word.
//!
//! A relayed body ends with the mark the answer announced (`X-Relay-End`). The relay streams, so
//! it can lose the source halfway through an item, and an HTTP server in between may still close
//! such an answer cleanly. Without the mark the body is short and reading it fails, so half a
//! message is retried instead of stored.

use std::io::{self, Read};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use rustls::crypto::{CryptoProvider, aws_lc_rs};
use ureq::http::{HeaderName, HeaderValue, Request, Response, StatusCode, Uri};
use ureq::middleware::{Middleware, MiddlewareNext};
use ureq::{Body, SendBody};
use url::Url;

use crate::error::Error;

pub const TARGET_HEADER: &str = "x-relay-url";
pub const STAMP_HEADER: &str = "x-relay-upstream-status";
pub const END_HEADER: &str = "x-relay-end";
pub const TUNNEL_PROTOCOL: &str = "relay-tunnel";

const MIN_END_MARK: usize = 16;
const READ_CHUNK: usize = 16 * 1024;

/// The cryptography of an HTTPS client. A relay is one's own server, not a stranger's, so the
/// connection to it can insist on the strongest terms: ML-KEM-1024, alone or with P-384, and
/// AES-256-GCM. Its certificate is always verified, whatever was allowed for the source.
pub(crate) fn crypto_provider(relayed: bool) -> CryptoProvider {
    let provider = aws_lc_rs::default_provider();
    if !relayed {
        return provider;
    }
    CryptoProvider {
        cipher_suites: vec![aws_lc_rs::cipher_suite::TLS13_AES_256_GCM_SHA384],
        kx_groups: vec![
            aws_lc_rs::kx_group::SECP384R1MLKEM1024,
            aws_lc_rs::kx_group::MLKEM1024,
        ],
        ..provider
    }
}

#[derive(Clone)]
pub struct Relay {
    url: Url,
    uri: Uri,
    authorization: HeaderValue,
    failed: Arc<AtomicBool>,
}

impl std::fmt::Debug for Relay {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Relay")
            .field("url", &self.url.as_str())
            .finish_non_exhaustive()
    }
}

impl Relay {
    pub fn new(url: &str, credential: &str) -> Result<Relay, Error> {
        let parsed =
            Url::parse(url).map_err(|e| Error::Usage(format!("invalid --relay {url:?}: {e}")))?;
        let host = parsed.host_str().unwrap_or_default();
        let loopback = matches!(host, "127.0.0.1" | "[::1]" | "localhost");
        if host.is_empty() || !(parsed.scheme() == "https" || parsed.scheme() == "http" && loopback)
        {
            return Err(Error::Usage(format!(
                "--relay must be an https URL (http only on the loopback address), got {url:?}"
            )));
        }
        let uri = parsed
            .as_str()
            .parse::<Uri>()
            .map_err(|e| Error::Usage(format!("invalid --relay {url:?}: {e}")))?;
        let mut authorization = HeaderValue::from_str(&format!("Bearer {credential}"))
            .map_err(|_| Error::Usage("the relay credential is not a valid header".to_owned()))?;
        authorization.set_sensitive(true);
        Ok(Relay {
            url: parsed,
            uri,
            authorization,
            failed: Arc::default(),
        })
    }

    /// Whether the last request got no answer of the source. Code that tries one address after
    /// another must not take that for "nothing there".
    pub fn failed(&self) -> bool {
        self.failed.load(Ordering::Relaxed)
    }

    pub fn url(&self) -> &Url {
        &self.url
    }

    /// The request that turns a connection to the relay into the source's byte stream.
    pub fn upgrade_request(&self, target: &str) -> Vec<u8> {
        let host = &self.url[url::Position::BeforeHost..url::Position::AfterPort];
        let path = &self.url[url::Position::BeforePath..url::Position::AfterQuery];
        let mut out = format!(
            "GET {path} HTTP/1.1\r\nHost: {host}\r\nConnection: Upgrade\r\n\
             Upgrade: {TUNNEL_PROTOCOL}\r\nX-Relay-Url: {target}\r\nAuthorization: "
        )
        .into_bytes();
        out.extend_from_slice(self.authorization.as_bytes());
        out.extend_from_slice(b"\r\n\r\n");
        out
    }
}

impl Middleware for Relay {
    fn handle(
        &self,
        mut request: Request<SendBody>,
        next: MiddlewareNext,
    ) -> Result<Response<Body>, ureq::Error> {
        let target = HeaderValue::from_str(&request.uri().to_string())
            .map_err(|e| ureq::Error::Other(Box::new(e)))?;
        *request.uri_mut() = self.uri.clone();
        let headers = request.headers_mut();
        headers.insert(HeaderName::from_static(TARGET_HEADER), target);
        headers.insert("authorization", self.authorization.clone());
        self.failed.store(true, Ordering::Relaxed);
        let mut response = next.handle(request)?;
        let stamped = response
            .headers()
            .get(STAMP_HEADER)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v == response.status().as_str());
        let mark = response
            .headers()
            .get(END_HEADER)
            .map(|v| v.as_bytes().to_vec())
            .filter(|mark| stamped && mark.len() >= MIN_END_MARK);
        let Some(mark) = mark else {
            *response.status_mut() = unstamped_status(response.status());
            return Ok(response);
        };
        self.failed.store(false, Ordering::Relaxed);
        let (parts, body) = response.into_parts();
        let body = Body::builder().reader(MarkedReader::new(body.into_reader(), mark));
        Ok(Response::from_parts(parts, body))
    }
}

/// Passes a body on up to its closing mark, and fails when the body ends without it.
struct MarkedReader<R> {
    inner: R,
    mark: Vec<u8>,
    held: Vec<u8>,
    ended: bool,
}

impl<R: Read> MarkedReader<R> {
    fn new(inner: R, mark: Vec<u8>) -> Self {
        MarkedReader {
            inner,
            mark,
            held: Vec::new(),
            ended: false,
        }
    }
}

impl<R: Read> Read for MarkedReader<R> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        while !self.ended && self.held.len() <= self.mark.len() {
            let start = self.held.len();
            self.held.resize(start + READ_CHUNK, 0);
            let read = self.inner.read(&mut self.held[start..]);
            self.held.truncate(start + *read.as_ref().unwrap_or(&0));
            if read? == 0 {
                if !self.held.ends_with(&self.mark) {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "the relayed answer was cut short",
                    ));
                }
                self.held.truncate(self.held.len() - self.mark.len());
                self.ended = true;
            }
        }
        let keep = if self.ended { 0 } else { self.mark.len() };
        let n = out.len().min(self.held.len() - keep);
        out[..n].copy_from_slice(&self.held[..n]);
        self.held.drain(..n);
        Ok(n)
    }
}

/// What an answer that did not come from the source counts as: the relay's refusal, a wait, or a
/// broken path worth retrying. Never success, and never "the item is gone".
fn unstamped_status(status: StatusCode) -> StatusCode {
    match status.as_u16() {
        401 | 403 => StatusCode::UNAUTHORIZED,
        429 | 503 => status,
        _ => StatusCode::BAD_GATEWAY,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_https_or_loopback() {
        assert!(Relay::new("https://relay.example.com/source", "c").is_ok());
        assert!(Relay::new("http://127.0.0.1:8080/source", "c").is_ok());
        for bad in [
            "http://relay.example.com/source",
            "http://127.0.0.1.example.com/",
            "imaps://relay.example.com/",
            "relay.example.com",
        ] {
            assert!(Relay::new(bad, "c").is_err(), "{bad} was accepted");
        }
    }

    #[test]
    fn a_relay_is_reached_with_ml_kem_1024_and_aes_256_only() {
        let provider = crypto_provider(true);
        let groups: Vec<_> = provider.kx_groups.iter().map(|g| g.name()).collect();
        assert_eq!(
            groups,
            [
                rustls::NamedGroup::secp384r1MLKEM1024,
                rustls::NamedGroup::MLKEM1024
            ]
        );
        let suites: Vec<_> = provider.cipher_suites.iter().map(|s| s.suite()).collect();
        assert_eq!(suites, [rustls::CipherSuite::TLS13_AES_256_GCM_SHA384]);
    }

    #[test]
    fn credential_stays_out_of_debug_output() {
        let relay = Relay::new("https://relay.example.com/source", "hunter2").unwrap();
        assert!(!format!("{relay:?}").contains("hunter2"));
    }

    #[test]
    fn credential_cannot_add_a_header() {
        assert!(Relay::new("https://relay.example.com/", "c\r\nX-Other: 1").is_err());
    }

    #[test]
    fn upgrade_request_names_the_source_and_carries_the_credential() {
        let relay = Relay::new("https://relay.example.com:8443/a/b", "cred").unwrap();
        let text =
            String::from_utf8(relay.upgrade_request("imaps://mail.example.com:993")).unwrap();
        assert!(text.starts_with("GET /a/b HTTP/1.1\r\nHost: relay.example.com:8443\r\n"));
        assert!(text.contains("\r\nX-Relay-Url: imaps://mail.example.com:993\r\n"));
        assert!(text.ends_with("\r\nAuthorization: Bearer cred\r\n\r\n"));
    }

    struct Drip<'a>(&'a [u8], usize);

    impl Read for Drip<'_> {
        fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
            let n = self.1.min(out.len()).min(self.0.len());
            out[..n].copy_from_slice(&self.0[..n]);
            self.0 = &self.0[n..];
            Ok(n)
        }
    }

    #[test]
    fn a_marked_body_is_passed_on_without_its_mark() {
        let mark = b"0123456789abcdef";
        for body in [Vec::new(), b"x".to_vec(), vec![b'a'; 40_000]] {
            let wire = [body.as_slice(), mark].concat();
            for step in [1, 7, 16, 65_536] {
                let mut got = Vec::new();
                MarkedReader::new(Drip(&wire, step), mark.to_vec())
                    .read_to_end(&mut got)
                    .unwrap();
                assert_eq!(got, body, "step {step}");
            }
        }
    }

    #[test]
    fn a_body_without_its_mark_is_an_error() {
        let mark = b"0123456789abcdef";
        for wire in [&b""[..], b"half a message", b"message0123456789abcde"] {
            let mut got = Vec::new();
            let err = MarkedReader::new(Drip(wire, 5), mark.to_vec())
                .read_to_end(&mut got)
                .unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
        }
    }

    #[test]
    fn a_missing_stamp_is_never_success_or_vanished() {
        for status in [200, 301, 404, 410, 500, 504] {
            let mapped = unstamped_status(StatusCode::from_u16(status).unwrap());
            assert_eq!(mapped.as_u16(), 502, "{status}");
        }
        assert_eq!(unstamped_status(StatusCode::FORBIDDEN).as_u16(), 401);
        assert_eq!(
            unstamped_status(StatusCode::TOO_MANY_REQUESTS).as_u16(),
            429
        );
    }
}
