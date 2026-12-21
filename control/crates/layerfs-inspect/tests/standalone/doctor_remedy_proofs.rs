//! Remedy proofs (layerfs-project#227 §2.4, §8.1, D6): each remedy in
//! `doctor::remedy::PROOFS` is proven here by its named test, which reaches
//! the finding, runs the remedy's steps as an SDK calls them, and sees the
//! node `ok`. A remedy without its proof is never emitted
//! (`Remedy::proven`). Needs a filesystem that carries a sqlite Store (the
//! privileged Linux container's ext4 `/tmp`) and an isolated PostgreSQL
//! database for the shared Store proof. Missing prerequisites fail the proof.
#![cfg(any(target_os = "linux", target_os = "macos"))]
#[cfg(target_os = "linux")]
#[path = "../support/postgres_url.rs"]
mod postgres_url;
#[path = "../support/store_holders.rs"]
mod store_holders;
use layerfs_inspect::doctor::probe::store::mount_holders::REMEDY;
use layerfs_inspect::doctor::verdict::{Status, Verdict};
use layerfs_inspect::node::kind::Kind;
use store_holders::{
    hold, machine, native_store, probe, remove_sandbox, run_step, sandbox, try_step, Home,
};

/// `store.mount_holders.settle_release` (Ephemeral-AI-Lab/layerfs#748): a
/// Sandbox a `machine stop` closed by its records left its mount admission;
/// `store repair-mount-holders <store>/<project> <branch> settle --op <op>`
/// then `release` end it, and the Store's holders are `ok`.
#[test]
fn store_mount_holders_settle_release() {
    let home = Home::new("proof-748");
    assert!(native_store(&home.root, "s"), "the remedy proof requires a supported SQLite Store filesystem; run it in the privileged lane");
    let generation = home.generation(300);
    machine(&home.root, "dev", "stopped");
    sandbox(&home.root, "sb", "dev", &generation, true);
    hold(&home.root, "s", 0x77, ("sb", "dev"), &generation);
    remove_sandbox(&home.root, "sb");

    let found = probe(&home.root, Kind::Store, "s");
    assert_eq!(found.status, Status::Error, "{found:?}");
    assert_eq!(found.check, Some("store.mount_holders"));
    let remedy = found.remedy.expect("the remedy");
    assert_eq!(remedy.id, REMEDY);
    let [settle, release] = remedy.steps.as_slice() else {
        panic!("expected settle and release: {remedy:?}");
    };
    let tombstone = layerfs_home::disk::paths::sandbox_tombstone(&home.root, "dev", "sb");
    let evidence = std::fs::read(&tombstone).unwrap();
    std::fs::remove_file(&tombstone).unwrap();
    let denied = try_step(&home.root, settle).unwrap_err();
    assert_eq!(denied.code, "Conflict", "{denied:?}");

    std::fs::write(&tombstone, &evidence).unwrap();
    assert_eq!(
        run_step(&home.root, settle).get_text("status"),
        Some("uncertain")
    );
    std::fs::remove_file(&tombstone).unwrap();
    let denied = try_step(&home.root, release).unwrap_err();
    assert_eq!(denied.code, "Conflict", "{denied:?}");

    std::fs::write(&tombstone, &evidence).unwrap();
    assert_eq!(
        run_step(&home.root, release).get_text("status"),
        Some("done")
    );

    assert_eq!(probe(&home.root, Kind::Store, "s"), Verdict::ok());
}

/// A shared Store treats retired place evidence as uncertain. The same
/// catalog preview proves a dead owner in this process's kernel and namespace.
#[cfg(target_os = "linux")]
#[test]
fn postgresql_mount_holder_preview_uses_local_owner_evidence() {
    use layerfs_home::names::{ProjectRef, StoreName};
    use layerfs_home::reply::events::Events;
    use layerfs_store::admin::with_users::{repair, RepairRequest};
    use layerfs_store::backend::postgresql::connect::{connect, StoreConnect};
    use layerfs_store::data::project::init::run::{init, ProjectInit};
    use std::os::unix::fs::MetadataExt;
    use store_holders::{hold_owned, holders, op_hex};

    let url = std::env::var("LAYERFS_TEST_POSTGRES_URL")
        .expect("the privileged remedy lane requires an isolated PostgreSQL database");
    // `store connect` takes a URL, its login given apart: libpq keywords
    // are read as the same URL
    let url = postgres_url::as_url(&url);
    let (scheme, rest) = url.split_once("://").expect("a PostgreSQL URL");
    let (login, address) = rest.rsplit_once('@').expect("a PostgreSQL URL with a role");
    let (role, password) = login.split_once(':').unwrap_or((login, "unused"));
    let password =
        std::env::var("LAYERFS_TEST_POSTGRES_PASSWORD").unwrap_or_else(|_| password.to_owned());
    let home = Home::new("proof-pg-748");
    connect(
        &home.root,
        &StoreConnect {
            store: StoreName::parse("s").unwrap(),
            url: format!("{scheme}://{address}"),
            user: Some(role.to_owned()),
            password: Some(password),
            synchronous_commit: None,
            dry_run: false,
        },
    )
    .expect("connect the fixture Store");
    let source = home.root.join("source");
    std::fs::create_dir(&source).unwrap();
    std::fs::write(source.join("file"), b"proof\n").unwrap();
    init(
        &home.root,
        &mut Events::new(&mut |_| {}),
        &ProjectInit {
            project: ProjectRef::parse("s/app").unwrap(),
            folder: source.to_str().unwrap().to_owned(),
            timeout: Some(30_000),
        },
    )
    .expect("initialize the fixture project");

    let generation = home.generation(300);
    machine(&home.root, "dev", "stopped");
    sandbox(&home.root, "sb", "dev", &generation, true);
    hold(&home.root, "s", 0x77, ("sb", "dev"), &generation);
    remove_sandbox(&home.root, "sb");

    let uncertain = probe(&home.root, Kind::Store, "s");
    assert_eq!(
        uncertain.check,
        Some("store.mount_holders"),
        "{uncertain:?}"
    );
    assert_eq!(
        holders(&uncertain)[0].get_text("liveness"),
        Some("uncertain")
    );
    assert!(uncertain.remedy.is_none());

    let mut request = RepairRequest {
        project: "s/app".to_owned(),
        branch: "main".to_owned(),
        action: "settle".to_owned(),
        op: Some(op_hex(0x77)),
        expect_dead: true,
        ..RepairRequest::default()
    };
    let refused = repair(&home.root, &request).unwrap_err();
    assert_eq!(refused.code, "Conflict", "{refused:?}");
    request.expect_dead = false;
    request.force = true;
    repair(&home.root, &request).unwrap();
    request.force = false;
    request.action = "release".to_owned();
    repair(&home.root, &request).unwrap();

    let boot = std::fs::read_to_string("/proc/sys/kernel/random/boot_id").unwrap();
    let boot = format!("boot:{}", boot.trim().replace('-', ""));
    let namespace = std::fs::metadata("/proc/self/ns/pid").unwrap().ino();
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap();
    let fields = stat.rsplit_once(')').unwrap().1;
    let start: u64 = fields.split_whitespace().nth(19).unwrap().parse().unwrap();
    let before = start + 1;
    let runtime = format!("pid:{}@{before}@ns:{namespace}", std::process::id());
    hold_owned(
        &home.root,
        "s",
        0x78,
        ("sb", "dev"),
        &generation,
        Some((&runtime, &boot)),
    );
    let dead = probe(&home.root, Kind::Store, "s");
    assert_eq!(dead.check, Some("store.mount_holders"), "{dead:?}");
    assert_eq!(holders(&dead)[0].get_text("liveness"), Some("dead"));
    let remedy = dead
        .remedy
        .expect("the same remedy after a local owner proof");
    for step in &remedy.steps {
        run_step(&home.root, step);
    }
    assert_eq!(probe(&home.root, Kind::Store, "s"), Verdict::ok());
}

/// `sandbox.remove_dangling`: a Sandbox record naming a missing Store or
/// missing machine fails `home.record` with `sandbox.remove_dangling`;
/// running its `sandbox.remove` step clears the finding and the home is `ok`.
#[test]
fn sandbox_remove_dangling() {
    use layerfs_home::disk::{paths, write_entity};
    use layerfs_home::names::HOST_MACHINE;
    use layerfs_protocol::sdk::SdkValue;
    use store_holders::t;

    // 1. Dangling Store reference (records layout 4)
    let home = Home::new("proof-dangling-store");
    let daemon = SdkValue::map([("store", t("gone")), ("state", t("started"))]);
    let sandbox_rec = SdkValue::map([
        ("layout", SdkValue::Int(4)),
        ("name", t("sx")),
        ("machine", t(HOST_MACHINE)),
        ("id", t("sx")),
        ("daemons", SdkValue::List(vec![daemon])),
    ]);
    write_entity(&paths::sandbox_record(&home.root, "sx"), &sandbox_rec).unwrap();

    let found = probe(&home.root, Kind::Home, "");
    assert_eq!(found.status, Status::Error, "{found:?}");
    assert_eq!(found.check, Some("home.record"), "{found:?}");
    let remedy = found.remedy.expect("sandbox.remove_dangling remedy");
    assert_eq!(remedy.id, "sandbox.remove_dangling");
    assert_eq!(remedy.steps.len(), 1, "{remedy:?}");
    assert_eq!(remedy.steps[0].call, "sandbox.remove");
    run_step(&home.root, &remedy.steps[0]);
    assert_eq!(probe(&home.root, Kind::Home, ""), Verdict::ok());

    // 2. Dangling machine reference
    let home = Home::new("proof-dangling-machine");
    let sandbox_rec = SdkValue::map([
        ("layout", SdkValue::Int(4)),
        ("name", t("sm")),
        ("machine", t("ghost-vm")),
        ("id", t("sm")),
    ]);
    write_entity(&paths::sandbox_record(&home.root, "sm"), &sandbox_rec).unwrap();

    let found = probe(&home.root, Kind::Home, "");
    assert_eq!(found.status, Status::Error, "{found:?}");
    assert_eq!(found.check, Some("home.record"), "{found:?}");
    let remedy = found.remedy.expect("sandbox.remove_dangling remedy");
    assert_eq!(remedy.id, "sandbox.remove_dangling");
    assert_eq!(remedy.steps.len(), 1, "{remedy:?}");
    assert_eq!(remedy.steps[0].call, "sandbox.remove");
    run_step(&home.root, &remedy.steps[0]);
    assert_eq!(probe(&home.root, Kind::Home, ""), Verdict::ok());
}

/// `store.leftovers.compact`: a Store with a dead owner's `op` and leftover
/// staging files warns `store.leftovers`; running its `store.compact` step
/// settles the operation, cleans the leftovers, and the Store is `ok`.
#[test]
fn store_leftovers_compact() {
    use layerfs_home::disk::paths;
    use layerfs_home::record::intent::Op;
    use layerfs_inspect::doctor::probe::store::leftovers::REMEDY as LEFTOVERS_REMEDY;
    use layerfs_protocol::sdk::SdkValue;
    use layerfs_store::admin::record::store::StoreRecord;
    use store_holders::t;

    let home = Home::new("proof-leftovers");
    assert!(
        native_store(&home.root, "s"),
        "the remedy proof requires a supported SQLite Store filesystem; run it in the privileged lane"
    );
    let record = StoreRecord::read(&home.root, "s").unwrap().unwrap();
    let here = record.machine().unwrap();
    let dead = Op::begin("store.upgrade", "convert", SdkValue::Null)
        .unwrap()
        .unowned()
        .as_uncertain();
    let leftover = SdkValue::map([
        ("kind", t("partial")),
        ("on", t(&here)),
        ("by", t("op-dead")),
        ("at", SdkValue::Int(1_700_000_000_000)),
    ]);
    record
        .with("op", dead.to_record().clone())
        .with("leftovers", SdkValue::List(vec![leftover]))
        .write(&home.root)
        .unwrap();
    let incoming = paths::store_file(&home.root, "s").with_file_name("store.sqlite.incoming");
    std::fs::write(&incoming, b"partial").unwrap();

    let found = probe(&home.root, Kind::Store, "s");
    assert_eq!(found.status, Status::Warning, "{found:?}");
    assert_eq!(found.check, Some("store.leftovers"), "{found:?}");
    let remedy = found.remedy.expect("store.leftovers.compact remedy");
    assert_eq!(remedy.id, LEFTOVERS_REMEDY);
    assert_eq!(remedy.steps.len(), 1, "{remedy:?}");
    assert_eq!(remedy.steps[0].call, "store.compact");
    run_step(&home.root, &remedy.steps[0]);
    assert_eq!(probe(&home.root, Kind::Store, "s"), Verdict::ok());
}

/// `store.format.upgrade`: a SQLite Store of an older schema format fails
/// `store.format` (reason `outdated`); running its `store.upgrade` step
/// brings it to the current format and the Store is `ok`.
#[test]
fn store_format_upgrade() {
    use layerfs_home::disk::paths;
    use layerfs_inspect::doctor::probe::store::FORMAT_REMEDY;

    let home = Home::new("proof-format-upgrade");
    assert!(
        native_store(&home.root, "s"),
        "the remedy proof requires a supported SQLite Store filesystem; run it in the privileged lane"
    );
    let path = paths::store_file(&home.root, "s");
    let status = std::process::Command::new("python3")
        .arg("-I")
        .arg("-c")
        .arg("import sqlite3,sys; c=sqlite3.connect(sys.argv[1]); c.execute('PRAGMA user_version=36'); c.commit()")
        .arg(&path)
        .status()
        .expect("python3 with sqlite3 is required for store_format_upgrade proof");
    assert!(status.success(), "setting PRAGMA user_version=36 failed");

    let found = probe(&home.root, Kind::Store, "s");
    assert_eq!(found.status, Status::Error, "{found:?}");
    assert_eq!(found.check, Some("store.format"), "{found:?}");
    assert_eq!(found.evidence.get_text("reason"), Some("outdated"));
    let remedy = found.remedy.expect("store.format.upgrade remedy");
    assert_eq!(remedy.id, FORMAT_REMEDY);
    assert_eq!(remedy.steps.len(), 1, "{remedy:?}");
    assert_eq!(remedy.steps[0].call, "store.upgrade");
    run_step(&home.root, &remedy.steps[0]);
    assert_eq!(probe(&home.root, Kind::Store, "s"), Verdict::ok());
}
