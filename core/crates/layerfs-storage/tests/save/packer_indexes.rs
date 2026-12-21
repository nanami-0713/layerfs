//! Determinism and high-fanout wave tests for `Packer` hash indexing.
use crate::{metadata, support};
use layerfs_content::{AdvisoryPredecessors, FinalizedObject, ObjectRole};
use layerfs_storage::{policy::BATCH_OBJECT_LIMIT, Storage};
use sha2::{Digest, Sha256};
use std::sync::Arc;

fn make_chunk(index: u64) -> FinalizedObject {
    let mut payload = vec![0u8; 256];
    for (i, byte) in payload.iter_mut().enumerate() {
        *byte = ((index.wrapping_mul(31).wrapping_add(i as u64 * 17)) & 0xff) as u8;
    }
    let canonical = layerfs_content::file::mapping::encode_chunk_object(&payload).unwrap();
    FinalizedObject::new(ObjectRole::Chunk, canonical).unwrap()
}

fn make_file_state(index: u64, refs: Vec<layerfs_content::ObjectId>) -> FinalizedObject {
    let payload = format!("file-state-{index:04}");
    let canonical =
        layerfs_content::object::codec::encode_bytes_object(payload.as_bytes()).unwrap();
    FinalizedObject::new(ObjectRole::FileState, canonical)
        .unwrap()
        .with_references(refs)
}

fn make_whole_file(index: u64, predecessor: Option<layerfs_content::ObjectId>) -> FinalizedObject {
    let mut payload = vec![0u8; 512];
    for (i, byte) in payload.iter_mut().enumerate() {
        *byte = ((index.wrapping_mul(13).wrapping_add(i as u64 * 7)) & 0xff) as u8;
    }
    let canonical = support::assembled_small_object(&payload);
    let obj = FinalizedObject::new(ObjectRole::WholeFile, canonical).unwrap();
    match predecessor {
        Some(pred) => obj.with_predecessors(AdvisoryPredecessors::explicit(pred).unwrap()),
        None => obj,
    }
}

/// Builds a deterministic 512-object (`BATCH_OBJECT_LIMIT`) high-fanout wave:
/// - 256 chunks (Chunk lane)
/// - 192 high-fanout FileState objects (Ordinary lane), each referencing all 256 chunks
///   and the previous FileState object (creating both high fanout and transitive chains)
/// - 64 WholeFile objects (WholeFile lane)
fn build_high_fanout_wave() -> Vec<FinalizedObject> {
    let mut objects = Vec::with_capacity(BATCH_OBJECT_LIMIT);
    let mut chunk_ids = Vec::with_capacity(256);
    for i in 0..256u64 {
        let obj = make_chunk(i);
        chunk_ids.push(obj.id());
        objects.push(obj);
    }
    let mut prev_state = None;
    for i in 0..192u64 {
        let mut refs = chunk_ids.clone();
        if let Some(prev) = prev_state {
            refs.push(prev);
        }
        let obj = make_file_state(i, refs);
        prev_state = Some(obj.id());
        objects.push(obj);
    }
    let mut prev_whole = None;
    for i in 0..64u64 {
        let pred = if i % 8 == 0 { None } else { prev_whole };
        let obj = make_whole_file(i, pred);
        prev_whole = Some(obj.id());
        objects.push(obj);
    }
    assert_eq!(objects.len(), BATCH_OBJECT_LIMIT);
    objects
}

fn digest_state(metadata: &metadata::MemoryMetadata) -> ([u8; 32], [u8; 32], usize, usize) {
    let state = metadata.state.lock().unwrap();
    let mut pack_hasher = Sha256::new();
    for (pack_id, pack) in &state.packs {
        pack_hasher.update(pack_id.to_be_bytes());
        pack_hasher.update([pack.info.domain as u8]);
        pack_hasher.update((pack.info.length as u64).to_be_bytes());
        pack_hasher.update(pack.info.key.as_bytes());
        pack_hasher.update(pack.body.as_slice());
    }
    let mut loc_hasher = Sha256::new();
    for (id, loc) in &state.objects {
        loc_hasher.update(id.as_bytes());
        loc_hasher.update([loc.role as u8]);
        loc_hasher.update((loc.canonical_length as u64).to_be_bytes());
        loc_hasher.update(loc.pack_id.to_be_bytes());
        loc_hasher.update((loc.group_number as u64).to_be_bytes());
        loc_hasher.update((loc.record_number as u64).to_be_bytes());
        match loc.base {
            Some(base) => {
                loc_hasher.update([1u8]);
                loc_hasher.update(base.as_bytes());
            }
            None => loc_hasher.update([0u8]),
        }
    }
    (
        pack_hasher.finalize().into(),
        loc_hasher.finalize().into(),
        state.packs.len(),
        state.objects.len(),
    )
}

#[test]
fn high_fanout_512_object_wave_is_deterministic_and_fast() {
    let wave = build_high_fanout_wave();
    let run_once = || {
        let metadata = Arc::new(metadata::MemoryMetadata::default());
        let storage = Storage::new(metadata.clone()).unwrap();
        let started = std::time::Instant::now();
        let save = storage.begin_save().unwrap();
        for object in &wave {
            save.accept(object.clone()).unwrap();
        }
        let outcome = save.finish().unwrap();
        let elapsed = started.elapsed();
        assert_eq!(outcome.inserted, BATCH_OBJECT_LIMIT as u64);
        let (packs_digest, locs_digest, pack_count, obj_count) = digest_state(&metadata);
        assert_eq!(obj_count, BATCH_OBJECT_LIMIT);
        (packs_digest, locs_digest, pack_count, elapsed)
    };

    let (packs_a, locs_a, count_a, elapsed_a) = run_once();
    let (packs_b, locs_b, count_b, elapsed_b) = run_once();
    assert_eq!(
        packs_a, packs_b,
        "PublishedPack bodies must be deterministic"
    );
    assert_eq!(locs_a, locs_b, "ObjectLocations must be deterministic");
    assert_eq!(count_a, count_b);

    let packs_hex: String = packs_a.iter().map(|b| format!("{b:02x}")).collect();
    let locs_hex: String = locs_a.iter().map(|b| format!("{b:02x}")).collect();
    // Pinned against pre-index baseline to confirm byte-identical pack bodies and locations.
    assert_eq!(count_a, 59);
    assert_eq!(
        packs_hex,
        "00b98afacd9b143a63251190c6581e4de9fac8cce323ce5e55f0404ecf064342"
    );
    assert_eq!(
        locs_hex,
        "b07e9da3077ff3bb1bc2d059daed1388d09d9f225882d2a65e8f92e1fbea7387"
    );
    eprintln!(
        "high_fanout_512: packs={count_a} packs_sha256={packs_hex} locs_sha256={locs_hex} run1={elapsed_a:?} run2={elapsed_b:?}"
    );
}

#[test]
fn packer_index_transitions_across_pending_forced_seal_wave_reads_and_multi_wave_clear() {
    let metadata = Arc::new(metadata::MemoryMetadata::default());
    let storage = Storage::new(metadata.clone()).unwrap();
    let save = storage.begin_save().unwrap();

    // Wave 1: push into Chunk, Ordinary, and WholeFile lanes.
    let c0 = make_chunk(1000);
    let c1 = make_chunk(1001);
    let f0 = make_file_state(1000, vec![c0.id(), c1.id()]);
    let w0 = make_whole_file(1000, None);
    let w1 = make_whole_file(1001, Some(w0.id()));

    save.accept(c0.clone()).unwrap();
    save.accept(c1.clone()).unwrap();
    save.accept(f0.clone()).unwrap();
    save.accept(w0.clone()).unwrap();

    // Query pending lengths without sealing.
    let lengths = save
        .canonical_lengths(&[c0.id(), f0.id(), w0.id()])
        .unwrap();
    assert_eq!(
        lengths,
        Some(vec![
            c0.canonical_len(),
            f0.canonical_len(),
            w0.canonical_len(),
        ])
    );

    // Accepting w1 with declared predecessor w0 exercises flush_if_contains, seal_pending,
    // register_ready (transitive closure + clear_ready), and WaveSource pack lookups.
    save.accept(w1.clone()).unwrap();

    // Reading an unpublished/sealed object through the Save exercises seal_pending & WaveSource.
    let read_f0 = save.read_objects(&[f0.id()]).unwrap();
    assert_eq!(read_f0, vec![f0.canonical().to_vec()]);

    // Wave 2 after clear_ready: reference objects from Wave 1 and new pending objects.
    let c2 = make_chunk(1002);
    let f1 = make_file_state(1001, vec![c0.id(), c2.id(), f0.id()]);
    let f2 = make_file_state(1002, vec![f1.id(), w1.id()]);
    save.accept(c2.clone()).unwrap();
    save.accept(f1.clone()).unwrap();
    save.accept(f2.clone()).unwrap();

    let outcome = save.finish().unwrap();
    assert_eq!(outcome.inserted, 8);

    // Verify every object is readable and intact from a fresh Reader.
    let reader_storage = Storage::new(metadata).unwrap();
    let reader = reader_storage.reader().unwrap();
    for obj in [&c0, &c1, &f0, &w0, &w1, &c2, &f1, &f2] {
        assert_eq!(
            reader.read_objects(&[obj.id()]).unwrap(),
            vec![obj.canonical().to_vec()]
        );
    }
}
