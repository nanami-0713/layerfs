//! Existing group/pack grammar with bounded immutable placement.
use crate::{
    encoding::CompressionWorkspace,
    error::{StorageError, StorageResult},
    location::{ObjectLocation, PackDomain},
    pack::{
        assemble_consuming, build_group,
        layout::{self, EncodedGroup, PackLane},
    },
    policy::{BATCH_OBJECT_LIMIT, PACK_LIMIT},
    port::PublishedPack,
};
use layerfs_content::{ObjectId, ObjectRole};
use std::collections::HashMap;

pub(crate) struct Member {
    pub(crate) id: ObjectId,
    pub(crate) role: ObjectRole,
    pub(crate) length: usize,
    pub(crate) references: Vec<ObjectId>,
    /// The record's delta base; `None` for a FULL record.
    pub(crate) base: Option<ObjectId>,
}
#[derive(Default)]
pub(crate) struct Group {
    pub(crate) records: Vec<Vec<u8>>,
    pub(crate) members: Vec<Member>,
    pub(crate) payload: usize,
    pub(crate) canonical: usize,
}
struct Framed {
    group: EncodedGroup,
    members: Vec<Member>,
}
#[derive(Default)]
struct Queue {
    lane: Option<PackLane>,
    groups: Vec<Framed>,
    bytes: usize,
    rows: usize,
}
pub(crate) struct Sealed {
    pub(crate) pack: PublishedPack,
    pub(super) members: Vec<(ObjectLocation, Member)>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PendingStage {
    Unsealed,
    Queued,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct PendingEntry {
    lane: PackLane,
    stage: PendingStage,
    length: usize,
}
pub(crate) struct Packer {
    groups: [Group; 4],
    queued: [Queue; 4],
    ready: Vec<Sealed>,
    pending_index: HashMap<ObjectId, PendingEntry>,
    ready_locations: HashMap<ObjectId, ObjectLocation>,
    ready_packs: HashMap<i64, usize>,
    pub(crate) group_ns: u64,
}
impl Packer {
    pub(crate) fn new() -> Self {
        Self {
            groups: std::array::from_fn(|_| Group::default()),
            queued: std::array::from_fn(|_| Queue::default()),
            ready: Vec::new(),
            pending_index: HashMap::new(),
            ready_locations: HashMap::new(),
            ready_packs: HashMap::new(),
            group_ns: 0,
        }
    }
    pub(crate) fn group(&self, lane: PackLane) -> &Group {
        &self.groups[lane.index()]
    }
    pub(crate) fn ready(&self) -> &[Sealed] {
        &self.ready
    }
    pub(crate) fn ready_pack(&self, pack_id: i64) -> Option<&Sealed> {
        self.ready_packs
            .get(&pack_id)
            .and_then(|&index| self.ready.get(index))
    }
    pub(crate) fn push(&mut self, lane: PackLane, record: Vec<u8>, member: Member) {
        let group = &mut self.groups[lane.index()];
        group.payload += record.len();
        group.canonical += member.length;
        group.records.push(record);
        self.pending_index.insert(
            member.id,
            PendingEntry {
                lane,
                stage: PendingStage::Unsealed,
                length: member.length,
            },
        );
        group.members.push(member);
    }
    pub(crate) fn clear_ready(&mut self) {
        self.ready.clear();
        self.ready_locations.clear();
        self.ready_packs.clear();
    }
    pub(crate) fn unfinished(&self) -> bool {
        self.groups.iter().any(|group| !group.records.is_empty())
            || self.queued.iter().any(|queue| queue.lane.is_some())
    }
    pub(crate) fn pending(&self, id: ObjectId) -> bool {
        self.pending_index.contains_key(&id)
    }
    /// Canonical length of a member not sealed yet, read without sealing.
    pub(crate) fn pending_length(&self, id: ObjectId) -> Option<usize> {
        self.pending_index.get(&id).map(|entry| entry.length)
    }
    pub(crate) fn location(&self, id: ObjectId) -> Option<ObjectLocation> {
        self.ready_locations.get(&id).copied()
    }
    pub(crate) fn seal(
        &mut self,
        lane: PackLane,
        codec: &mut CompressionWorkspace,
        next: &mut i64,
        end: i64,
    ) -> StorageResult<()> {
        if self.groups[lane.index()].records.is_empty() {
            return Ok(());
        }
        let pending = std::mem::take(&mut self.groups[lane.index()]);
        for member in &pending.members {
            self.pending_index.remove(&member.id);
        }
        let started = std::time::Instant::now();
        let group = build_group(lane, &pending.records, Some(codec));
        self.group_ns += started.elapsed().as_nanos() as u64;
        let group = group?;
        let bytes = group.body_size(lane)?;
        let rows = pending.members.len();
        let queueable = matches!(
            lane,
            PackLane::Ordinary | PackLane::Chunk | PackLane::WholeFile
        ) && bytes <= PACK_LIMIT
            && rows <= BATCH_OBJECT_LIMIT;
        // Independent lanes share the original single queue's byte/row budget.
        // Charge each live lane's framing too; a lane switch need not seal the
        // preceding partially filled pack or allocate a larger buffering window.
        let charged: usize = self
            .queued
            .iter()
            .filter_map(|queue| {
                queue
                    .lane
                    .map(|lane| queue.bytes + layout::body_area_offset(lane))
            })
            .sum();
        let framing = if self.queued[lane.index()].lane.is_none() {
            layout::body_area_offset(lane)
        } else {
            0
        };
        let queued_rows: usize = self.queued.iter().map(|queue| queue.rows).sum();
        if !queueable
            || charged.saturating_add(bytes).saturating_add(framing) > PACK_LIMIT
            || queued_rows.saturating_add(rows) > BATCH_OBJECT_LIMIT
        {
            self.flush(next, end)?;
        }
        for member in &pending.members {
            self.pending_index.insert(
                member.id,
                PendingEntry {
                    lane,
                    stage: PendingStage::Queued,
                    length: member.length,
                },
            );
        }
        let queue = &mut self.queued[lane.index()];
        queue.lane = Some(lane);
        queue.bytes += bytes;
        queue.rows += rows;
        queue.groups.push(Framed {
            group,
            members: pending.members,
        });
        if !queueable {
            self.flush(next, end)?;
        }
        Ok(())
    }
    pub(crate) fn seal_pending(
        &mut self,
        ids: &[ObjectId],
        codec: &mut CompressionWorkspace,
        next: &mut i64,
        end: i64,
    ) -> StorageResult<usize> {
        let mut unsealed = [false; 4];
        let mut queued = [false; 4];
        for id in ids {
            if let Some(entry) = self.pending_index.get(id) {
                match entry.stage {
                    PendingStage::Unsealed => unsealed[entry.lane.index()] = true,
                    PendingStage::Queued => queued[entry.lane.index()] = true,
                }
            }
        }
        let mut forced = 0;
        for lane in PackLane::ALL {
            if unsealed[lane.index()] {
                self.seal(lane, codec, next, end)?;
                forced += 1;
            }
        }
        for lane in PackLane::ALL {
            if unsealed[lane.index()] || queued[lane.index()] {
                self.flush_lane(lane, next, end)?;
            }
        }
        Ok(forced)
    }
    pub(crate) fn flush_if_contains(
        &mut self,
        ids: &[ObjectId],
        next: &mut i64,
        end: i64,
    ) -> StorageResult<()> {
        let mut lanes = [false; 4];
        for id in ids {
            if let Some(entry) = self.pending_index.get(id) {
                if entry.stage == PendingStage::Queued {
                    lanes[entry.lane.index()] = true;
                }
            }
        }
        for lane in PackLane::ALL {
            if lanes[lane.index()] {
                self.flush_lane(lane, next, end)?;
            }
        }
        Ok(())
    }
    pub(crate) fn flush(&mut self, next: &mut i64, end: i64) -> StorageResult<()> {
        for lane in PackLane::ALL {
            self.flush_lane(lane, next, end)?;
        }
        Ok(())
    }
    pub(crate) fn finish_pack_bound(&self) -> usize {
        self.groups
            .iter()
            .filter(|group| !group.records.is_empty())
            .count()
            + self
                .queued
                .iter()
                // Live queues share PACK_LIMIT bytes including each lane's
                // directory. Every directory-sized subset therefore fits the
                // byte bound; only the fixed group-count limit splits it.
                // Unsealed groups can still force a flush, so retain one ID
                // per nonempty unsealed group above this queued-pack bound.
                .map(|queue| {
                    queue.lane.map_or(0, |lane| {
                        queue.groups.len().div_ceil(lane.group_count_limit())
                    })
                })
                .sum::<usize>()
    }
    fn flush_lane(&mut self, lane: PackLane, next: &mut i64, end: i64) -> StorageResult<()> {
        let queue = std::mem::take(&mut self.queued[lane.index()]);
        if queue.lane.is_none() {
            return Ok(());
        }
        for framed in &queue.groups {
            for member in &framed.members {
                self.pending_index.remove(&member.id);
            }
        }
        let mut groups = Vec::new();
        let mut members = Vec::new();
        let mut length = layout::body_area_offset(lane);
        for framed in queue.groups {
            if !groups.is_empty()
                && !layout::append_fits(lane, length, groups.len(), &framed.group)?
            {
                self.place(
                    lane,
                    std::mem::take(&mut groups),
                    std::mem::take(&mut members),
                    next,
                    end,
                )?;
                length = layout::body_area_offset(lane);
            }
            length += framed.group.body_size(lane)?;
            groups.push(framed.group);
            members.push(framed.members);
        }
        self.place(lane, groups, members, next, end)
    }
    fn place(
        &mut self,
        lane: PackLane,
        groups: Vec<EncodedGroup>,
        member_groups: Vec<Vec<Member>>,
        next: &mut i64,
        end: i64,
    ) -> StorageResult<()> {
        if *next <= 0 || *next >= end {
            return Err(StorageError::Integrity("pack reservation exhausted"));
        }
        let pack_id = *next;
        *next = next
            .checked_add(1)
            .ok_or(StorageError::Integrity("pack id overflow"))?;
        let body = assemble_consuming(lane, groups)?;
        // The one SHA-256 of these bytes; Persistence trusts it.
        let pack = PublishedPack::seal(
            pack_id,
            PackDomain::for_lane(lane),
            std::sync::Arc::new(body),
        );
        let pack_index = self.ready.len();
        let mut members = Vec::new();
        for (group_number, group) in member_groups.into_iter().enumerate() {
            for (record_number, member) in group.into_iter().enumerate() {
                let location = ObjectLocation {
                    object_id: member.id,
                    role: member.role,
                    canonical_length: member.length,
                    pack_id,
                    group_number,
                    record_number,
                    base: member.base,
                };
                self.ready_locations.insert(location.object_id, location);
                members.push((location, member));
            }
        }
        self.ready_packs.insert(pack_id, pack_index);
        self.ready.push(Sealed { pack, members });
        Ok(())
    }
}
