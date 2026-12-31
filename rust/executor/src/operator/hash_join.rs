// Copyright (c) 2026 OceanBase.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Hybrid hash join of `JoinMethod::HashPairs` and `HashRightSemi`.
//!
//! The build side fills one in-memory table (`ProbeState`) while it
//! retains less than `work_mem × hash_mem_multiplier`; past that every
//! build row moves to one file per hash batch of the join key, and batch
//! 0 returns to memory. The probe side routes each row by the same hash
//! bits: a row of the resident batch probes the resident table at once,
//! any other is written to its batch's probe file. Once the probe input
//! ends, every other batch is replayed as a small in-memory join: its
//! build file is read into a table and its probe file is probed against
//! it through the same state machine, so the unmatched rows of both sides
//! and the semi/anti rules come out unchanged. A batch that still does
//! not fit is split on the next hash bits and its parts replayed in turn;
//! a key whose rows alone exceed the target ends the statement with
//! `out of memory`, as PostgreSQL does when its skew handling fails.
//!
//! `Hybrid` is pulled batch by batch, so the resumable scan of a join
//! over a table (`query::state::HashProbe`) runs the same code as the
//! streaming `execute`.

use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::sync::Arc;

use physical_expr::Error;
use physical_expr::InputSlot;
use physical_plan::JoinOutput;
use sql_types::RowLayout;
use values::ScalarValue;

use super::full_hash::{key, ProbeState};
use super::memory::{MemoryBudget, MemoryLimit};
use super::query::Run;
use super::spill::{PartitionSpec, RowCodec, SpillPartition, SpillQuota, SpillStats, SpillStore, SPILL_BLOCK_SIZE};
use super::{ExecContext, ReadInterruption};

type Row = Vec<ScalarValue>;

/// Rows moved per batch between the inputs, the tables and the files.
const BATCH: usize = 64;


/// The hash join under `EXPLAIN ANALYZE`: the batches the build side was
/// split into and how many of them stayed in memory, the largest table
/// that was resident, and the temporary-file I/O of the batches.
#[derive(Clone, Copy, Debug)]
pub struct HashJoinStats {
    pub batches_resident: u32,
    pub batches_total: u32,
    /// Peak bytes of a resident table, in kilobytes.
    pub peak_kb: usize,
    /// Replay batches that had to be split again, a key's rows being too
    /// many for one batch.
    pub skew_keys: u32,
    pub spill: SpillStats,
}

/// The inputs of the join and how their rows combine; `ProbeState::pull`
/// runs over them for every table, resident or replayed. Owned, so a
/// suspended join keeps it across pulls.
pub(super) struct JoinSpec {
    pub slots: Vec<(InputSlot, InputSlot)>,
    pub widths: (usize, usize),
    pub build_left: bool,
    pub output: JoinOutput,
    pub preserve_right: bool,
    pub emit_build_once: bool,
}

impl JoinSpec {
    fn pull<E>(
        &self, state: &mut ProbeState, probe_next: impl FnMut() -> Result<Option<Row>, E>,
        control: ExecContext<'_>, limit: NonZeroUsize,
        accept: &mut dyn FnMut(&[ScalarValue]) -> Result<bool, E>,
    ) -> Result<Option<Vec<Row>>, E>
    where
        E: From<Error> + From<MemoryLimit> + From<ReadInterruption>,
    {
        state.pull(
            probe_next, &self.slots, self.widths, self.build_left, self.output, self.preserve_right,
            self.emit_build_once, control, limit, accept,
        )
    }
}

/// The batch a row belongs to: the low bits of its key fingerprint. A
/// NULL key belongs to batch 0 with every other NULL, and never matches.
fn batch_of(spec: PartitionSpec, fingerprint: Option<i32>) -> usize {
    spec.partition_of(fingerprint.map_or(0, |fingerprint| fingerprint as u32))
}

/// The files of one level of batches: the build side's and the probe
/// side's, by batch index, with the rows written to each.
struct Level {
    spec: PartitionSpec,
    build: Vec<SpillPartition>,
    probe: Vec<SpillPartition>,
    rows: Vec<(u64, u64)>,
}

impl Level {
    fn open(store: &SpillStore, quota: &SpillQuota, spec: PartitionSpec) -> Result<Self, Error> {
        // A smaller write buffer per file keeps the level's buffered bytes
        // near one block, whatever the batch count.
        let buffer = (SPILL_BLOCK_SIZE / spec.count()).clamp(8 * 1024, SPILL_BLOCK_SIZE);
        let partition = || store.create_partition_buffered(quota, buffer);
        Ok(Self {
            spec,
            build: (0..spec.count()).map(|_| partition()).collect::<Result<_, _>>()?,
            probe: (0..spec.count()).map(|_| partition()).collect::<Result<_, _>>()?,
            rows: vec![(0, 0); spec.count()],
        })
    }

    fn write_build(&mut self, codec: &RowCodec, row: &Row, fingerprint: Option<i32>) -> Result<(), Error> {
        let batch = batch_of(self.spec, fingerprint);
        self.build[batch].append_row(codec, row)?;
        self.rows[batch].0 += 1;
        Ok(())
    }

    fn write_probe(&mut self, codec: &RowCodec, row: &Row, fingerprint: Option<i32>) -> Result<(), Error> {
        let batch = batch_of(self.spec, fingerprint);
        self.probe[batch].append_row(codec, row)?;
        self.rows[batch].1 += 1;
        Ok(())
    }

    /// The first batch with a build or a probe row.
    fn first_pending(&self) -> Option<usize> {
        (0..self.spec.count()).find(|&batch| self.rows[batch] != (0, 0))
    }

    /// Every file's I/O, for the node's statistics.
    fn account(&self, stats: &mut SpillStats) {
        for file in self.build.iter().chain(&self.probe) {
            let summary = file.summary();
            stats.add(&summary);
            stats.spilled |= summary.spilled;
        }
    }
}

/// A build file read into a table, or the rows read so far once the
/// table outgrows the target, with the position the file was read to.
enum Loaded {
    Fits(Box<ProbeState>),
    Overflows { rows: Vec<(Option<i32>, Row, bool)>, position: u64 },
}

fn load_build(
    file: &mut SpillPartition, codec: &RowCodec, spec: &JoinSpec, target: usize, budget: &MemoryBudget,
) -> Result<Loaded, Error> {
    let mut state = ProbeState::empty(budget);
    let mut reader = file.reader()?;
    while let Some(batch) = reader.next_batch(codec, BATCH, usize::MAX)? {
        for row in batch {
            state.push(row, &spec.slots, spec.build_left)?;
        }
        if state.bytes() > target {
            return Ok(Loaded::Overflows { rows: state.into_rows(), position: reader.position() });
        }
    }
    state.finish(budget)?;
    Ok(Loaded::Fits(Box::new(state)))
}

/// Move the rows of one build batch, `rows` and then the file from
/// `position`, into the batches of `level`.
fn spread_build(
    level: &mut Level, codec: &RowCodec, file: &mut SpillPartition, position: u64,
    rows: Vec<(Option<i32>, Row, bool)>, spec: &JoinSpec,
) -> Result<(), Error> {
    for (fingerprint, row, _) in rows {
        level.write_build(codec, &row, fingerprint)?;
    }
    let mut reader = file.reader_from(position)?;
    while let Some(batch) = reader.next_batch(codec, BATCH, usize::MAX)? {
        for row in batch {
            level.write_build(codec, &row, key(&row, &spec.slots, spec.build_left)?)?;
        }
    }
    Ok(())
}

/// Move the rows of one probe file into the batches of `level`.
fn spread_probe(
    level: &mut Level, codec: &RowCodec, file: &mut SpillPartition, spec: &JoinSpec,
) -> Result<(), Error> {
    let mut reader = file.reader()?;
    while let Some(batch) = reader.next_batch(codec, BATCH, usize::MAX)? {
        for row in batch {
            level.write_probe(codec, &row, key(&row, &spec.slots, !spec.build_left)?)?;
        }
    }
    Ok(())
}

/// The statement's temporary files and the codecs of its two layouts.
struct Files {
    store: Arc<SpillStore>,
    quota: SpillQuota,
    target: usize,
    build_codec: RowCodec,
    probe_codec: RowCodec,
}

/// A batch being replayed: its table, its probe file and where it is read.
struct Replaying {
    state: ProbeState,
    batch: usize,
    position: u64,
    pending: VecDeque<Row>,
}

/// The files a spilled join keeps: the level the probe input is routed
/// into, the finer levels the replay's splits pushed, and the batch being
/// replayed.
struct Batches {
    // Batches the build side was first split into, for the statistics.
    total: u32,
    levels: Vec<Level>,
    // The I/O of the staging file and of the levels already dropped.
    stats: SpillStats,
    // Whether the live levels were counted into `stats` already.
    accounted: bool,
    replaying: Option<Replaying>,
    skew_keys: u32,
}

impl Batches {
    /// Split the staged build side into batches whose first one fits the
    /// target, and hand that one back as the resident table. While the
    /// first batch does not fit, every batch is split again on the next
    /// hash bits, as PostgreSQL doubles its batches.
    fn split(
        files: &Files, estimate: usize, staging: &mut SpillPartition, spec: &JoinSpec,
        budget: &MemoryBudget, peak: &mut usize,
    ) -> Result<(Self, ProbeState), Error> {
        let mut splits = 0u32;
        // The staging file is spent here and dropped by the caller; its
        // I/O is counted now, like every level's.
        let mut stats = SpillStats::default();
        let staged = staging.summary();
        stats.add(&staged);
        stats.spilled |= staged.spilled;
        let mut level = Level::open(
            &files.store, &files.quota,
            PartitionSpec::new(estimate.div_ceil(files.target.max(1))),
        )?;
        spread_build(&mut level, &files.build_codec, staging, 0, Vec::new(), spec)?;
        loop {
            match load_build(&mut level.build[0], &files.build_codec, spec, files.target, budget)? {
                Loaded::Fits(state) => {
                    *peak = (*peak).max(state.bytes());
                    level.rows[0] = (0, 0);
                    return Ok((
                        Self { total: level.spec.count() as u32, levels: vec![level], stats, accounted: false, replaying: None, skew_keys: splits },
                        *state,
                    ));
                }
                Loaded::Overflows { .. } => {}
            }
            let Some(next) = level.spec.split() else { return Err(Error::SpillMemory) };
            splits += 1;
            let mut finer = Level::open(&files.store, &files.quota, next)?;
            for batch in 0..level.spec.count() {
                spread_build(&mut finer, &files.build_codec, &mut level.build[batch], 0, Vec::new(), spec)?;
            }
            // The coarse level is replaced; count its files before they go.
            level.account(&mut stats);
            level = finer;
        }
    }

    /// Route one live probe row: `true` when it belongs to the resident
    /// batch, otherwise it was written to its batch's probe file.
    fn route(&mut self, codec: &RowCodec, row: &Row, fingerprint: Option<i32>) -> Result<bool, Error> {
        let Some(level) = self.levels.first_mut() else { return Err(Error::InvalidProgram) };
        if batch_of(level.spec, fingerprint) == 0 {
            return Ok(true);
        }
        level.write_probe(codec, row, fingerprint)?;
        Ok(false)
    }

    /// Whether any batch still has a row to replay.
    fn pending(&self) -> bool {
        self.levels.iter().any(Level::first_pending_is_some)
    }

    /// Make the next batch to replay current, splitting the ones that do
    /// not fit into a finer level first. False once nothing is left.
    fn advance(&mut self, files: &Files, spec: &JoinSpec, budget: &MemoryBudget, peak: &mut usize) -> Result<bool, Error> {
        loop {
            let Some(level) = self.levels.last_mut() else { return Ok(false) };
            let Some(batch) = level.first_pending() else {
                // Account the files before the level, and they, are dropped.
                if let Some(level) = self.levels.pop() {
                    level.account(&mut self.stats);
                }
                continue;
            };
            let state = match load_build(&mut level.build[batch], &files.build_codec, spec, files.target, budget)? {
                Loaded::Fits(state) => *state,
                Loaded::Overflows { rows, position } => {
                    let Some(next) = level.spec.split() else { return Err(Error::SpillMemory) };
                    self.skew_keys += 1;
                    let mut finer = Level::open(&files.store, &files.quota, next)?;
                    spread_build(&mut finer, &files.build_codec, &mut level.build[batch], position, rows, spec)?;
                    spread_probe(&mut finer, &files.probe_codec, &mut level.probe[batch], spec)?;
                    level.rows[batch] = (0, 0);
                    self.levels.push(finer);
                    continue;
                }
            };
            *peak = (*peak).max(state.bytes());
            self.replaying = Some(Replaying { state, batch, position: 0, pending: VecDeque::new() });
            return Ok(true);
        }
    }

    /// The next probe row of the batch being replayed, from its file.
    fn probe_next(&mut self, codec: &RowCodec, batch: usize, position: &mut u64, pending: &mut VecDeque<Row>) -> Result<Option<Row>, Error> {
        if pending.is_empty() {
            let level = self.levels.last_mut().ok_or(Error::InvalidProgram)?;
            let file = &mut level.probe[batch];
            if *position >= file.length() {
                return Ok(None);
            }
            let mut reader = file.reader_from(*position)?;
            pending.extend(reader.next_batch(codec, BATCH, usize::MAX)?.into_iter().flatten());
            *position = reader.position();
        }
        Ok(pending.pop_front())
    }
}

impl Level {
    fn first_pending_is_some(&self) -> bool {
        self.first_pending().is_some()
    }
}

/// Where the join is between pulls.
enum Phase {
    /// Route the live probe input; the resident table answers at once.
    Probe,
    /// The input ended: the resident table emits its unmatched rows.
    Drain,
    /// Replay the other batches, each as a small in-memory join.
    Replay,
    Done,
}

/// The hybrid hash join of one node, pulled batch by batch after
/// `build` read the build side. Below the target it is the in-memory
/// join; past it the build side spills into batches and the probe side
/// is routed, as the module says.
pub(super) struct Hybrid {
    spec: JoinSpec,
    files: Option<Files>,
    budget: MemoryBudget,
    // The build side: the in-memory table until it outgrows the target,
    // then every row to a staging file that `finish` splits.
    resident: ProbeState,
    staging: Option<SpillPartition>,
    built: bool,
    rows: u64,
    peak: usize,
    switched_at: usize,
    batches: Option<Batches>,
    pending: VecDeque<Row>,
    phase: Phase,
}

impl Hybrid {
    /// A join that spills past the target once both layouts are known;
    /// without them it stays in memory.
    pub(super) fn new(
        spec: JoinSpec, layouts: (Option<&RowLayout>, Option<&RowLayout>), budget: &MemoryBudget,
    ) -> Self {
        let files = match (budget.hash_target(), budget.spill_store.clone(), layouts) {
            (Some(target), Some(store), (Some(build_layout), Some(probe_layout))) => Some(Files {
                store,
                quota: budget.spill.clone().unwrap_or_else(|| SpillQuota::new(u64::MAX)),
                target,
                build_codec: RowCodec::new(build_layout.clone()),
                probe_codec: RowCodec::new(probe_layout.clone()),
            }),
            _ => None,
        };
        Self {
            spec,
            files,
            budget: budget.clone(),
            resident: ProbeState::empty(budget),
            staging: None,
            built: false,
            rows: 0,
            peak: 0,
            switched_at: 0,
            batches: None,
            pending: VecDeque::new(),
            phase: Phase::Probe,
        }
    }

    /// Read the whole build side. The build rows of the resident table
    /// are counted by `built`.
    pub(super) fn build<E>(
        &mut self, mut build: impl FnMut(NonZeroUsize) -> Result<Option<Vec<Row>>, E>,
        control: ExecContext<'_>,
    ) -> Result<usize, E>
    where
        E: From<Error> + From<MemoryLimit> + From<ReadInterruption>,
    {
        debug_assert!(!self.built);
        while let Some(batch) = build(NonZeroUsize::new(BATCH).unwrap())? {
            for row in batch {
                control.check()?;
                self.rows += 1;
                match (&mut self.staging, &self.files) {
                    (Some(file), Some(Files { build_codec, .. })) => file.append_row(build_codec, &row)?,
                    _ => self.resident.push(row, &self.spec.slots, self.spec.build_left)?,
                }
            }
            if self.staging.is_none() && self.files.as_ref().is_some_and(|files| self.resident.bytes() > files.target) {
                let Files { store, quota, build_codec, .. } = self.files.as_ref().ok_or(Error::InvalidProgram)?;
                self.peak = self.resident.bytes();
                self.switched_at = self.resident.len();
                let mut file = store.create_partition(quota)?;
                for (_, row, _) in std::mem::replace(&mut self.resident, ProbeState::empty(&self.budget)).into_rows() {
                    file.append_row(build_codec, &row)?;
                }
                self.staging = Some(file);
            }
        }
        let rows = self.rows;
        match (self.staging.take(), &self.files) {
            (None, _) => self.resident.finish(&self.budget)?,
            (Some(mut staging), Some(files)) => {
                // A row's charge before the switch sizes the batches; batch
                // 0 must fit the target, so the estimate errs small.
                let per_row = (self.peak / self.switched_at.max(1)).max(64);
                let estimate = (rows as usize).saturating_mul(per_row);
                let (batches, state) = Batches::split(files, estimate, &mut staging, &self.spec, &self.budget, &mut self.peak)?;
                self.resident = state;
                self.batches = Some(batches);
            }
            (Some(_), None) => return Err(Error::InvalidProgram.into()),
        }
        if self.staging.is_none() && self.batches.is_none() {
            self.peak = self.resident.bytes();
        }
        self.built = true;
        Ok(rows as usize)
    }

    /// The next output batch, up to `limit` rows, pulling the probe input
    /// in batches; `None` once the join is over.
    pub(super) fn pull<E>(
        &mut self, mut probe: impl FnMut(NonZeroUsize) -> Result<Option<Vec<Row>>, E>,
        control: ExecContext<'_>, limit: NonZeroUsize,
        accept: &mut dyn FnMut(&[ScalarValue]) -> Result<bool, E>,
    ) -> Result<Option<Vec<Row>>, E>
    where
        E: From<Error> + From<MemoryLimit> + From<ReadInterruption>,
    {
        debug_assert!(self.built);
        let mut out = Vec::new();
        while out.len() < limit.get() {
            control.check()?;
            let room = NonZeroUsize::new(limit.get() - out.len()).unwrap_or(NonZeroUsize::MIN);
            let Self { spec, files, budget, resident, batches, pending, phase, peak, .. } = self;
            match phase {
                Phase::Probe => {
                    // The resident rows are probed at once; the others wait
                    // in their batch file. The table sees the input end
                    // only when it really ended.
                    let probed = spec.pull(
                        resident,
                        || {
                            loop {
                                if let Some(row) = pending.pop_front() {
                                    return Ok(Some(row));
                                }
                                let Some(rows) = probe(NonZeroUsize::new(BATCH).unwrap())? else {
                                    return Ok(None);
                                };
                                for row in rows {
                                    let fingerprint = key(&row, &spec.slots, !spec.build_left)?;
                                    let resident_row = match (batches.as_mut(), files.as_ref()) {
                                        (None, _) | (_, None) => true,
                                        (Some(batches), Some(files)) =>
                                            batches.route(&files.probe_codec, &row, fingerprint)?,
                                    };
                                    if resident_row {
                                        pending.push_back(row);
                                    }
                                }
                            }
                        },
                        control, room, accept,
                    )?;
                    match probed {
                        Some(rows) => out.extend(rows),
                        None => *phase = Phase::Drain,
                    }
                }
                Phase::Drain => match spec.pull(resident, || Ok(None), control, room, accept)? {
                    Some(rows) => out.extend(rows),
                    None => {
                        // The resident table is spent; the replay tables are
                        // the only ones in memory from here on.
                        *resident = ProbeState::empty(budget);
                        *phase = if batches.as_ref().is_some_and(Batches::pending) { Phase::Replay } else { Phase::Done };
                    }
                },
                Phase::Replay => {
                    let (files, batches) = match (files.as_ref(), batches.as_mut()) {
                        (Some(files), Some(batches)) => (files, batches),
                        _ => return Err(Error::InvalidProgram.into()),
                    };
                    let current = match batches.replaying.take() {
                        Some(current) => current,
                        None if batches.advance(files, spec, budget, peak)? =>
                            batches.replaying.take().ok_or(Error::InvalidProgram)?,
                        None => {
                            *phase = Phase::Done;
                            continue;
                        }
                    };
                    let Replaying { mut state, batch, mut position, mut pending } = current;
                    let probed = spec.pull(
                        &mut state,
                        || Ok(batches.probe_next(&files.probe_codec, batch, &mut position, &mut pending)?),
                        control, room, accept,
                    )?;
                    match probed {
                        Some(rows) => {
                            out.extend(rows);
                            batches.replaying = Some(Replaying { state, batch, position, pending });
                        }
                        None => {
                            // The batch's probe file is spent and its table drained.
                            let level = batches.levels.last_mut().ok_or(Error::InvalidProgram)?;
                            level.rows[batch] = (0, 0);
                        }
                    }
                }
                Phase::Done => break,
            }
        }
        Ok((!out.is_empty()).then_some(out))
    }

    /// The node's statistics, once every file is accounted.
    pub(super) fn stats(&mut self) -> HashJoinStats {
        let peak_kb = self.peak / 1024;
        match self.batches.as_mut() {
            Some(batches) => {
                if !batches.accounted {
                    for level in &batches.levels {
                        level.account(&mut batches.stats);
                    }
                    batches.accounted = true;
                }
                HashJoinStats {
                    batches_resident: 1,
                    batches_total: batches.total,
                    peak_kb,
                    skew_keys: batches.skew_keys,
                    spill: batches.stats,
                }
            }
            None => HashJoinStats {
                batches_resident: 1, batches_total: 1, peak_kb, skew_keys: 0, spill: SpillStats::default(),
            },
        }
    }
}

/// Run the join over its two inputs through `run`: the streaming entry
/// of a join whose inner side is a plan.
#[allow(clippy::too_many_arguments)]
pub(super) fn execute<E>(
    spec: JoinSpec,
    build: impl FnMut(NonZeroUsize) -> Result<Option<Vec<Row>>, E>,
    mut probe: impl FnMut(NonZeroUsize) -> Result<Option<Vec<Row>>, E>,
    layouts: (Option<&RowLayout>, Option<&RowLayout>),
    built: impl FnOnce(usize),
    hashed: impl FnOnce(HashJoinStats),
    control: ExecContext<'_>,
    budget: &MemoryBudget,
    run: &mut Run<'_, E>,
    mut accept: impl FnMut(&[ScalarValue]) -> Result<bool, E>,
) -> Result<(), E>
where
    E: From<Error> + From<MemoryLimit> + From<ReadInterruption>,
{
    let mut hybrid = Hybrid::new(spec, layouts, budget);
    built(hybrid.build(build, control)?);
    run(&mut |limit| hybrid.pull(&mut probe, control, limit, &mut accept))?;
    hashed(hybrid.stats());
    Ok(())
}
