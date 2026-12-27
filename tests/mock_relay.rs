/*
 * SPDX-FileCopyrightText: 2020 Stalwart Labs LLC <hello@stalw.art>
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use rusqlite::Connection;
use vandelay::dav::client::DavClient;
use vandelay::dav::discover::{DavKind, DiscoveryError, discover};
use vandelay::error::Error;
use vandelay::exchange_ews::client::EwsClient;
use vandelay::exchange_graph::client::{Accept, GraphClient};
use vandelay::exchange_graph::error::GraphError;
use vandelay::jmap::http::{Auth, RetryPolicy};
use vandelay::logging::Logger;
use vandelay::relay::Relay;
use vandelay::sync::import_imap::{self, ImapAuth, ImapImportConfig};
use vandelay::sync::import_managesieve::{self, ManageSieveAuth, ManageSieveImportConfig};
use vandelay::sync::{CommonConfig, Summary};

/// A relay on the loopback address. Answers each connection from the script, in order, and keeps
/// the request heads it was sent.
struct FakeRelay {
    url: String,
    seen: Arc<Mutex<Vec<String>>>,
}

type Answer = Box<dyn FnOnce(&mut BufReader<TcpStream>) + Send>;

impl FakeRelay {
    fn start(answers: Vec<Answer>) -> FakeRelay {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let url = format!("http://{}/source", listener.local_addr().expect("addr"));
        let seen = Arc::new(Mutex::new(Vec::new()));
        let log = seen.clone();
        thread::spawn(move || {
            for answer in answers {
                let Ok((stream, _)) = listener.accept() else {
                    return;
                };
                let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                let mut reader = BufReader::new(stream);
                log.lock().unwrap().push(read_head(&mut reader));
                answer(&mut reader);
            }
        });
        FakeRelay { url, seen }
    }

    fn relay(&self) -> Option<Relay> {
        Some(Relay::new(&self.url, "lease-credential").expect("relay"))
    }

    fn seen(&self) -> Vec<String> {
        self.seen.lock().unwrap().clone()
    }
}

fn read_head(reader: &mut BufReader<TcpStream>) -> String {
    let mut head = String::new();
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
            break;
        }
        head.push_str(&line);
    }
    let length = head
        .lines()
        .find_map(|l| {
            l.to_ascii_lowercase()
                .strip_prefix("content-length: ")?
                .parse()
                .ok()
        })
        .unwrap_or(0);
    let mut body = vec![0u8; length];
    let _ = reader.read_exact(&mut body);
    head
}

fn write(reader: &mut BufReader<TcpStream>, text: &str) {
    let _ = reader.get_mut().write_all(text.as_bytes());
    let _ = reader.get_mut().flush();
}

const MARK: &str = "0123456789abcdef0123456789abcdef";

fn http(status: u16, stamped: bool, extra: &'static str, body: &'static str) -> Answer {
    Box::new(move |reader| {
        let (stamp, mark) = if stamped {
            (
                format!("X-Relay-Upstream-Status: {status}\r\nX-Relay-End: {MARK}\r\n"),
                MARK,
            )
        } else {
            (String::new(), "")
        };
        write(
            reader,
            &format!(
                "HTTP/1.1 {status} X\r\nContent-Length: {}\r\nConnection: close\r\n{stamp}{extra}\r\n{body}{mark}",
                body.len() + mark.len()
            ),
        );
    })
}

fn has_header(head: &str, name: &str, value: &str) -> bool {
    head.lines().any(|l| {
        l.split_once(": ")
            .is_some_and(|(n, v)| n.eq_ignore_ascii_case(name) && v == value)
    })
}

fn assert_relayed(head: &str, method: &str, target: &str) {
    assert!(
        head.starts_with(&format!("{method} /source HTTP/1.1")),
        "{head}"
    );
    assert!(has_header(head, "x-relay-url", target), "{head}");
    assert!(
        has_header(head, "authorization", "Bearer lease-credential"),
        "{head}"
    );
    assert_eq!(
        head.to_ascii_lowercase().matches("authorization:").count(),
        1,
        "{head}"
    );
}

fn graph(relay: &FakeRelay, retries: u32) -> GraphClient {
    GraphClient::with_relay("t".into(), RetryPolicy::new(retries), false, relay.relay())
}

fn basic() -> Auth {
    Auth::Basic {
        user: "alice*master".into(),
        password: "source-secret".into(),
    }
}

const GRAPH_URL: &str = "https://graph.example.com/v1.0/users/a/messages?$top=5&$select=id";

#[test]
fn graph_requests_go_to_the_relay_and_name_the_real_address() {
    let relay = FakeRelay::start(vec![http(200, true, "", "{}")]);
    graph(&relay, 0)
        .get_json(GRAPH_URL)
        .expect("relayed answer");
    let seen = relay.seen();
    assert_relayed(&seen[0], "GET", GRAPH_URL);
    assert!(has_header(&seen[0], "prefer", "IdType=\"ImmutableId\""));
}

#[test]
fn only_the_source_can_say_an_item_is_gone() {
    let relay = FakeRelay::start(vec![
        http(404, true, "", "gone"),
        http(404, false, "", "no such page"),
    ]);
    let client = graph(&relay, 0);
    assert!(matches!(
        client.get(GRAPH_URL, Accept::Json),
        Err(GraphError::Vanished)
    ));
    assert!(matches!(
        client.get(GRAPH_URL, Accept::Json),
        Err(GraphError::RetriesExhausted(_))
    ));
}

#[test]
fn an_unstamped_page_is_not_taken_for_source_data() {
    let relay = FakeRelay::start(vec![http(200, false, "", "{\"value\":[]}")]);
    assert!(matches!(
        graph(&relay, 0).get(GRAPH_URL, Accept::Json),
        Err(GraphError::RetriesExhausted(_))
    ));
}

#[test]
fn half_a_message_is_never_taken_for_the_whole() {
    let cut: Answer = Box::new(|reader| {
        write(
            reader,
            &format!(
                "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\
                 X-Relay-Upstream-Status: 200\r\nX-Relay-End: {MARK}\r\n\r\n\
                 4\r\nhalf\r\n0\r\n\r\n"
            ),
        );
    });
    let relay = FakeRelay::start(vec![cut, http(200, true, "", "whole")]);
    let answer = graph(&relay, 1)
        .get(GRAPH_URL, Accept::Json)
        .expect("retry");
    assert_eq!(answer.body, b"whole");
}

#[test]
fn the_relays_refusal_ends_the_import() {
    let relay = FakeRelay::start(vec![http(403, false, "", "lease ended")]);
    assert!(matches!(
        graph(&relay, 5).get(GRAPH_URL, Accept::Json),
        Err(GraphError::Auth(_))
    ));
}

#[test]
fn a_redirect_is_not_followed_past_the_relay() {
    let elsewhere = FakeRelay::start(vec![http(200, true, "", "{}")]);
    let location: &'static str = format!("Location: {}\r\n", elsewhere.url).leak();
    let relay = FakeRelay::start(vec![
        http(302, true, location, ""),
        http(302, true, location, ""),
    ]);
    assert!(graph(&relay, 0).get(GRAPH_URL, Accept::Json).is_err());
    let ews = EwsClient::with_relay(basic(), RetryPolicy::new(0), false, relay.relay());
    assert!(
        ews.call(
            "https://mail.example.com/EWS/Exchange.asmx",
            "GetFolder",
            "<x/>"
        )
        .is_err()
    );
    assert_eq!(relay.seen().len(), 2);
    assert!(elsewhere.seen().is_empty());
}

#[test]
fn a_dav_redirect_is_resolved_against_the_source_and_asked_of_the_relay() {
    let relay = FakeRelay::start(vec![
        http(301, true, "Location: /dav/alice/\r\n", ""),
        http(200, true, "", "ok"),
    ]);
    let client = DavClient::with_relay(basic(), RetryPolicy::new(0), false, relay.relay());
    client
        .get("https://dav.example.com/.well-known/caldav")
        .expect("relayed answer");
    let seen = relay.seen();
    assert_relayed(
        &seen[0],
        "GET",
        "https://dav.example.com/.well-known/caldav",
    );
    assert_relayed(&seen[1], "GET", "https://dav.example.com/dav/alice/");
}

/// "No collections" is final: whoever drives the import gives the account up for it.
#[test]
fn dav_discovery_does_not_take_a_failing_relay_for_an_empty_account() {
    let find = |answers: Vec<Answer>| {
        let relay = FakeRelay::start(answers);
        let client = DavClient::with_relay(basic(), RetryPolicy::new(0), false, relay.relay());
        let Err(err) = discover(&client, DavKind::Caldav, "https://dav.example.com/") else {
            panic!("nothing to discover");
        };
        (err, relay.seen().len())
    };
    let gone = |n: usize| (0..n).map(|_| http(404, true, "", "")).collect::<Vec<_>>();

    let (err, asked) = find(gone(12));
    assert!(matches!(err, DiscoveryError::NotFound { .. }), "{err}");
    assert!((2..12).contains(&asked), "{asked} addresses tried");
    for status in [401, 502, 503] {
        for before in 0..asked {
            let mut answers = gone(before);
            answers.push(http(status, false, "", ""));
            answers.extend(gone(12));
            assert!(
                matches!(find(answers).0, DiscoveryError::Transport(_)),
                "http {status} after {before} answers"
            );
        }
    }
}

#[test]
fn ews_requests_go_to_the_relay() {
    let relay = FakeRelay::start(vec![http(401, true, "", "")]);
    let client = EwsClient::with_relay(basic(), RetryPolicy::new(0), false, relay.relay());
    let url = "https://mail.example.com/EWS/Exchange.asmx";
    assert!(client.call(url, "GetFolder", "<x/>").is_err());
    assert_relayed(&relay.seen()[0], "POST", url);
}

static COUNTER: AtomicU32 = AtomicU32::new(0);

fn archive(label: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let path = std::env::temp_dir().join(format!("vandelay_mock_relay_{label}_{n}.sqlite"));
    let _ = std::fs::remove_file(&path);
    path
}

fn common(archive: &std::path::Path, relay: &FakeRelay) -> CommonConfig {
    CommonConfig {
        archive: archive.to_owned(),
        threads: 1,
        dry_run: false,
        max_retries: 0,
        allow_invalid_certs: false,
        logger: Logger::from_flags(true, 0),
        relay: Some(relay.url.clone()),
    }
}

fn import_imap(archive: &std::path::Path, relay: &FakeRelay) -> Result<Summary, Error> {
    import_imap::run(
        common(archive, relay),
        ImapImportConfig {
            url: "imap://mail.example.com".into(),
            auth: ImapAuth::Basic {
                user: "alice*master".into(),
                password: "lease-credential".into(),
            },
            allow_cleartext: false,
            compress: false,
            include: Vec::new(),
            exclude: Vec::new(),
            exclude_special: Vec::new(),
            folder: Vec::new(),
            subscribed_only: false,
            automap: true,
            include_deleted: false,
            fetch_batch: 256,
            imap_connections: 1,
            allow_source_change: false,
        },
    )
}

/// Upgrade, greet, then answer every command; a sign-in attempt is a failure of the test.
fn imap_tunnel(greeting: &'static str) -> Answer {
    Box::new(move |reader| {
        write(
            reader,
            &format!(
                "HTTP/1.1 101 Switching Protocols\r\nUpgrade: relay-tunnel\r\n\
                 Connection: Upgrade\r\n\r\n{greeting}\r\n"
            ),
        );
        loop {
            let mut line = String::new();
            if reader.read_line(&mut line).unwrap_or(0) == 0 {
                return;
            }
            let (tag, command) = line.trim_end().split_once(' ').unwrap_or_default();
            let reply = match command.split(' ').next().unwrap_or_default() {
                "CAPABILITY" => {
                    format!("* CAPABILITY IMAP4rev1 STARTTLS AUTH=PLAIN\r\n{tag} OK done\r\n")
                }
                "LIST" | "LSUB" => format!("{tag} OK done\r\n"),
                other => format!("{tag} BAD unexpected {other}\r\n"),
            };
            write(reader, &reply);
            assert!(!line.contains("lease-credential"), "{line}");
        }
    })
}

fn source_row(path: &std::path::Path) -> (String, String) {
    Connection::open(path)
        .unwrap()
        .query_row("SELECT session_url, account_id FROM sources", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .unwrap()
}

#[test]
fn imap_runs_over_the_tunnel_and_the_archive_keeps_the_real_source() {
    let path = archive("imap");
    let relay = FakeRelay::start(vec![imap_tunnel("* PREAUTH ready")]);
    import_imap(&path, &relay).expect("import over the tunnel");
    let seen = relay.seen();
    assert_relayed(&seen[0], "GET", "imap://mail.example.com:143");
    assert!(has_header(&seen[0], "upgrade", "relay-tunnel"));
    assert_eq!(
        source_row(&path),
        (
            "imap://mail.example.com:143".to_owned(),
            "alice*master".to_owned()
        )
    );
    let _ = std::fs::remove_file(&path);
}

#[test]
fn an_unsigned_in_imap_stream_is_refused() {
    let path = archive("imap_ok");
    let relay = FakeRelay::start(vec![imap_tunnel("* OK ready")]);
    let err = import_imap(&path, &relay).unwrap_err().to_string();
    assert!(err.contains("did not sign in"), "{err}");
    let _ = std::fs::remove_file(&path);
}

#[test]
fn a_refused_tunnel_fails_the_import() {
    let path = archive("imap_refused");
    let relay = FakeRelay::start(vec![http(403, false, "", "")]);
    let err = import_imap(&path, &relay).unwrap_err().to_string();
    assert!(err.contains("relay refused"), "{err}");
    let _ = std::fs::remove_file(&path);
}

#[test]
fn managesieve_runs_over_the_tunnel() {
    let path = archive("sieve");
    let relay = FakeRelay::start(vec![Box::new(|reader| {
        write(
            reader,
            "HTTP/1.1 101 Switching Protocols\r\n\r\n\
             \"IMPLEMENTATION\" \"Mock\"\r\n\"SIEVE\" \"fileinto\"\r\n\"STARTTLS\"\r\nOK\r\n",
        );
        let mut line = String::new();
        let _ = reader.read_line(&mut line);
        assert!(line.starts_with("LISTSCRIPTS"), "{line}");
        write(reader, "OK\r\n");
        let _ = reader.read_line(&mut line);
    })]);
    import_managesieve::run(
        common(&path, &relay),
        ManageSieveImportConfig {
            url: "sieve://mail.example.com".into(),
            auth: ManageSieveAuth::Basic {
                user: "alice*master".into(),
                password: "lease-credential".into(),
            },
            allow_cleartext: false,
            allow_source_change: false,
        },
    )
    .expect("import over the tunnel");
    assert_relayed(&relay.seen()[0], "GET", "sieve://mail.example.com:4190");
    assert_eq!(source_row(&path).0, "sieve://mail.example.com:4190");
    let _ = std::fs::remove_file(&path);
}
