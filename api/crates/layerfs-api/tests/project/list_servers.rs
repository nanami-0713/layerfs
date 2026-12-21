//! `project.list` probes Stores grouped by server, concurrently across servers,
//! short-circuiting unanswered servers while still probing sibling Stores on
//! Store-level refusals, and preserves exact pagination with hidden projects.
use layerfs_api::home::{paths, write_entity, write_record};
use layerfs_history::LayerStackId;
use layerfs_protocol::sdk::{hex, unhex, SdkValue};
use layerfs_store::admin::open::args::OpenArgs;
use layerfs_store::admin::open::service::with_service;
use layerfs_store::admin::record::store::StoreRecord;
use layerfs_store::data::project::record::project::ProjectRecord;
use layerfs_store_service::history::project_delete::delete_stack;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Instant;

fn t(s: &str) -> SdkValue {
    SdkValue::text(s)
}

fn call(home: &Path, method: &str, fields: &[(&str, SdkValue)]) -> SdkValue {
    let args = SdkValue::Map(
        fields
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect(),
    );
    layerfs_api::call(Some(crate::root::root_of(home)), method, args, &mut |_| {})
        .unwrap_or_else(|r| panic!("{method}: {r:?}"))
}

/// A server that accepts every socket and never answers, as a host that
/// dropped off the network behind a live port does: its port.
fn silent_server() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        let mut held = Vec::new();
        for stream in listener.incoming() {
            held.push(stream);
        }
    });
    port
}

/// A mock PostgreSQL server that counts accepted connections, reads the
/// StartupMessage, and answers with a Store-level authentication refusal
/// (SQLSTATE `28P01`).
fn refusing_postgres_server() -> (u16, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let dials = Arc::new(AtomicUsize::new(0));
    let seen = dials.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else {
                return;
            };
            seen.fetch_add(1, Ordering::SeqCst);
            let mut len_buf = [0u8; 4];
            if stream.read_exact(&mut len_buf).is_err() {
                continue;
            }
            let len = u32::from_be_bytes(len_buf) as usize;
            if len > 4 && len <= 16_384 {
                let mut rest = vec![0u8; len - 4];
                if stream.read_exact(&mut rest).is_err() {
                    continue;
                }
            }
            // PostgreSQL ErrorResponse: 'E', i32 length (includes self), fields, 0 terminator.
            let mut payload = Vec::new();
            payload.push(b'S');
            payload.extend_from_slice(b"FATAL\0");
            payload.push(b'C');
            payload.extend_from_slice(b"28P01\0");
            payload.push(b'M');
            payload.extend_from_slice(b"password authentication failed for user \"owner\"\0");
            payload.push(0);
            let msg_len = (payload.len() + 4) as u32;
            let mut frame = Vec::with_capacity(1 + 4 + payload.len());
            frame.push(b'E');
            frame.extend_from_slice(&msg_len.to_be_bytes());
            frame.extend_from_slice(&payload);
            let _ = stream.write_all(&frame);
            let _ = stream.flush();
        }
    });
    (port, dials)
}

/// A PostgreSQL Store record `name` at `port` on this computer, its password
/// saved (`store connect` refuses a server that does not answer).
fn postgresql_store(home: &Path, name: &str, port: u16) {
    let url = format!("postgresql://127.0.0.1:{port}/{name}?sslmode=disable");
    layerfs_store::backend::postgresql::login::save(home, name, "pw").unwrap();
    write_entity(
        &paths::store_record(home, name),
        &SdkValue::map([
            ("name", t(name)),
            ("kind", t("postgresql")),
            ("url", t(&url)),
            ("user", t("owner")),
            ("schema", t("layerfs")),
            ("synchronous_commit", t("local")),
            ("binding", SdkValue::Bytes(vec![1; 16])),
            ("cursor", SdkValue::Bytes(vec![7; 32])),
        ]),
    )
    .unwrap();
}

/// Writes a home project record under `store/name`.
fn project_record(home: &Path, store: &str, name: &str, tag: u8) {
    let stack = LayerStackId::from_authority([tag; 16]).to_bytes();
    write_record(
        &paths::project_record(home, store, name),
        &SdkValue::map([
            ("name", t(name)),
            ("stack", t(&hex(&stack))),
            ("created", SdkValue::Int(1)),
        ]),
    )
    .unwrap();
}

fn home(tag: &str) -> PathBuf {
    let home = std::env::temp_dir().join(format!(
        "layerfs-project-list-{tag}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&home);
    crate::root::made(&home);
    call(&home, "home.init", &[]);
    home
}

fn retire(home: &Path, store: &str, name: &str) {
    let record = StoreRecord::read(home, store).unwrap().unwrap();
    let project = ProjectRecord::read(home, store, name).unwrap().unwrap();
    let stack = hex(&project.stack().unwrap());
    let open = OpenArgs {
        home: Some(home.to_path_buf()),
        store: Some(store.to_owned()),
        project: Some(name.to_owned()),
        store_path: Some(paths::store_file(home, store).display().to_string()),
        store_record: Some(record.to_record().clone()),
        postgresql: None,
    };
    let stack = LayerStackId::from_slice(&unhex(&stack).unwrap()).unwrap();
    with_service(&open, |service| {
        delete_stack(&service.store, stack, 1234).unwrap();
        Ok(SdkValue::Null)
    })
    .unwrap();
}

#[test]
fn projects_on_silent_servers_cost_one_dial_limit_per_server() {
    let handshake = layerfs_store::backend::sqlite::diagnostic::POSTGRESQL_HANDSHAKE;
    let home = home("silent");
    let (first, second) = (silent_server(), silent_server());
    for (idx, name) in ["a1", "a2", "a3"].into_iter().enumerate() {
        postgresql_store(&home, name, first);
        if name == "a1" {
            project_record(&home, name, "alpha", 10);
            project_record(&home, name, "beta", 11);
        } else {
            project_record(&home, name, "p", (idx + 20) as u8);
        }
    }
    for (idx, name) in ["b1", "b2"].into_iter().enumerate() {
        postgresql_store(&home, name, second);
        project_record(&home, name, "p", (idx + 30) as u8);
    }
    call(&home, "store.create", &[("name", t("m"))]);
    let source = home.join("source");
    std::fs::create_dir_all(&source).unwrap();
    std::fs::write(source.join("hello.txt"), "hello").unwrap();
    call(
        &home,
        "project.init",
        &[
            ("project", t("m/live")),
            ("folder", t(source.to_str().unwrap())),
        ],
    );

    let started = Instant::now();
    let listed = call(&home, "project.list", &[("detail", SdkValue::Bool(true))]);
    let took = started.elapsed();

    assert!(took >= handshake, "no server was waited on: {took:?}");
    assert!(took < handshake * 3 / 2, "{took:?}");

    let Some(SdkValue::List(items)) = listed.get("items") else {
        panic!("{listed:?}")
    };
    let names: Vec<_> = items.iter().map(|item| item.get_text("project")).collect();
    let want = [
        "a1/alpha", "a1/beta", "a2/p", "a3/p", "b1/p", "b2/p", "m/live",
    ]
    .map(Some);
    assert_eq!(names, want, "{listed:?}");

    for item in items {
        let project = item.get_text("project").unwrap();
        if project == "m/live" {
            assert_eq!(item.get_text("state"), Some("ready"), "{item:?}");
        } else {
            let store = project.split('/').next().unwrap();
            assert_eq!(item.get_text("state"), Some("blocked"), "{item:?}");
            assert_eq!(
                item.get("blocked_by"),
                Some(&SdkValue::map([
                    ("store", t(store)),
                    ("reason", t("unreachable")),
                ])),
                "{item:?}"
            );
        }
    }

    layerfs_api::close_idle(std::time::Duration::ZERO);
    let _ = std::fs::remove_dir_all(home);
}

#[test]
fn store_level_postgresql_refusal_does_not_short_circuit_siblings() {
    let home = home("pg-refusal");
    let (port, dials) = refusing_postgres_server();
    postgresql_store(&home, "s1", port);
    postgresql_store(&home, "s2", port);
    project_record(&home, "s1", "p1", 1);
    project_record(&home, "s2", "p2", 2);

    let listed = call(&home, "project.list", &[("detail", SdkValue::Bool(true))]);
    let Some(SdkValue::List(items)) = listed.get("items") else {
        panic!("{listed:?}")
    };
    let names: Vec<_> = items.iter().map(|item| item.get_text("project")).collect();
    assert_eq!(names, vec![Some("s1/p1"), Some("s2/p2")], "{listed:?}");
    for item in items {
        assert_eq!(item.get_text("state"), Some("blocked"), "{item:?}");
    }
    assert_eq!(
        dials.load(Ordering::SeqCst),
        2,
        "Store-level PostgreSQL refusal must not short-circuit sibling Stores on the same host"
    );

    layerfs_api::close_idle(std::time::Duration::ZERO);
    let _ = std::fs::remove_dir_all(home);
}

#[test]
fn pagination_with_hidden_projects_matches_full_listing() {
    let home = home("paginate-hidden");
    let source = home.join("source");
    std::fs::create_dir_all(&source).unwrap();
    std::fs::write(source.join("data.txt"), "1234567890").unwrap();

    for store in ["s1", "s2", "s3"] {
        call(&home, "store.create", &[("name", t(store))]);
    }
    let init = |project: &str| {
        call(
            &home,
            "project.init",
            &[
                ("project", t(project)),
                ("folder", t(source.to_str().unwrap())),
            ],
        );
    };
    init("s1/a");
    init("s1/b");
    init("s1/c");
    init("s2/a");
    init("s2/b");
    init("s3/a");
    init("s3/b");
    init("s3/c");

    // Hide a mix of projects, including all projects in middle Store `s2`.
    retire(&home, "s1", "b");
    retire(&home, "s2", "a");
    retire(&home, "s2", "b");
    retire(&home, "s3", "b");

    let full = call(
        &home,
        "project.list",
        &[
            ("with", SdkValue::List(vec![t("stats")])),
            ("detail", SdkValue::Bool(true)),
        ],
    );
    let Some(SdkValue::List(expected_items)) = full.get("items") else {
        panic!("{full:?}")
    };
    let expected_names: Vec<_> = expected_items
        .iter()
        .map(|i| i.get_text("project"))
        .collect();
    assert_eq!(
        expected_names,
        vec![Some("s1/a"), Some("s1/c"), Some("s3/a"), Some("s3/c")]
    );
    assert!(matches!(
        full.get("next_cursor"),
        None | Some(SdkValue::Null)
    ));
    for item in expected_items {
        assert_eq!(item.get_int("size"), Some(10), "{item:?}");
    }

    for limit in [1i64, 2, 3, 4] {
        let mut collected = Vec::new();
        let mut cursor: Option<String> = None;
        let mut pages = 0usize;
        loop {
            pages += 1;
            let mut fields = vec![
                ("limit", SdkValue::Int(limit)),
                ("with", SdkValue::List(vec![t("stats")])),
                ("detail", SdkValue::Bool(true)),
            ];
            if let Some(c) = &cursor {
                fields.push(("cursor", t(c)));
            }
            let page = call(&home, "project.list", &fields);
            let Some(SdkValue::List(items)) = page.get("items") else {
                panic!("{page:?}")
            };
            assert!(items.len() <= limit as usize, "limit={limit}: {page:?}");
            collected.extend(items.iter().cloned());
            match page.get_text("next_cursor") {
                Some(next) => cursor = Some(next.to_owned()),
                None => break,
            }
            assert!(pages <= 10, "pagination did not terminate for limit={limit}");
        }
        assert_eq!(collected, *expected_items, "limit={limit}");
    }

    layerfs_api::close_idle(std::time::Duration::ZERO);
    let _ = std::fs::remove_dir_all(home);
}
