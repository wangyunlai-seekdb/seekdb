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

//! Breadth-first recursive UNION for a filtered projection of the work
//! table.
//!
//! The frontier (`queue::WorkQueue`) holds the rows waiting to be
//! expanded, in level order; every level is produced by expanding the one
//! before it. A `UNION` checks each produced row against the
//! deduplication set (`SpillKeySet`) before emitting and queueing it.
//! While that set is in memory, rows are emitted as they are produced.
//! Once it spilled, the candidates of a level are first written to their
//! hash partitions (`Stage::Collect`) and then checked and emitted
//! partition by partition (`Stage::Replay`), so every partition of the
//! set is read once per level. An indexed recursion whose index
//! (`lookup::Lookup`) spilled groups the level's work rows by the index
//! partition of their probe key the same way (`Frontier::Probing`).
mod lookup;
mod queue;

use super::*;
use lookup::Lookup;
use physical_expr::PhysicalExpr;
use queue::{WorkQueue, WorkRow};
use std::collections::VecDeque;
use std::sync::Arc;

use crate::operator::spill::{PartitionMeta, PartitionSpec, RowCodec, SpillPartition, SpillStats, SpilledRows};
use crate::operator::spill::SpillKeySet as Dedup;

/// Work rows read back from a probe partition per batch.
const PROBE_ROWS: usize = 64;

/// One spilled partition read in batches from where the last one ended.
struct Partition {
    index: usize,
    file: SpillPartition,
    position: u64,
    opened: bool,
}

impl Partition {
    fn next_batch(&mut self, codec: &RowCodec, max: usize) -> Result<Option<Vec<Vec<ScalarValue>>>, Error> {
        if self.position >= self.file.length() {
            return Ok(None);
        }
        let mut reader = self.file.reader_from(self.position)?;
        let batch = reader.next_batch(codec, max, usize::MAX)?;
        self.position = reader.position();
        Ok(batch)
    }
}

/// The non-empty partitions of a distributed level, in index order.
fn partitions(files: Vec<(SpillPartition, PartitionMeta, PartitionSpec)>) -> VecDeque<Partition> {
    files
        .into_iter()
        .enumerate()
        .filter(|(_, (_, meta, _))| meta.rows != 0)
        .map(|(index, (file, _, _))| Partition { index, file, position: 0, opened: false })
        .collect()
}

/// How the rows of the level in progress reach the deduplication set.
enum Stage {
    /// Below `work_mem` every row is checked and emitted as produced.
    Stream,
    /// The set spilled: the candidates of the level are written to their
    /// hash partitions while the frontier is expanded.
    Collect(SpilledRows),
    /// ...and checked and emitted partition by partition afterwards, at
    /// `level` of the recursion.
    Replay { level: i64, partitions: VecDeque<Partition> },
}

/// Where the next work row of the level comes from.
enum Frontier {
    /// The queue, in arrival order.
    Queue,
    /// The level's rows grouped by the index partition of their probe key,
    /// so each partition of the index is read once per level.
    Probing { partitions: VecDeque<Partition>, pending: VecDeque<WorkRow>, codec: RowCodec },
}

/// The store and quota every temporary file of this node is created from.
fn files(memory: &MemoryBudget) -> Result<(Arc<crate::operator::spill::SpillStore>, crate::operator::spill::SpillQuota), Error> {
    memory.spill_store.clone().zip(memory.spill.clone()).ok_or(Error::InvalidProgram)
}

/// The file form of a work row, as `WorkQueue::encode` writes it.
fn work_row(mut values: Vec<ScalarValue>) -> Result<WorkRow, Error> {
    let probe = values.pop().ok_or(Error::InvalidRow)?.as_i64()?;
    let level = values.pop().ok_or(Error::InvalidRow)?.as_i64()?.ok_or(Error::InvalidRow)?;
    Ok(WorkRow { values, level, probe })
}

/// The next work row of the level in progress. A level boundary orders
/// the level by probe key while the index is in memory, or groups it into
/// probe partitions once the index spilled. `None` once the queue is
/// empty, or at a level boundary whose finished level still has candidates
/// waiting in `stage`'s collect: they are replayed first, so a row is
/// never expanded before every row of its level is known. That matters
/// when the set spilled in the middle of a level: the rows it emitted
/// directly are queued already, the rest are in the collect, and only the
/// replay of that collect sees the whole level.
#[allow(clippy::too_many_arguments)]
fn take_work_row<E>(
    work: &mut WorkQueue,
    frontier: &mut Frontier,
    index: &mut Option<Lookup>,
    expanding: &mut Option<i64>,
    stage: &Stage,
    memory: &MemoryBudget,
    check: &dyn Fn() -> Result<(), E>,
    mut stats: Option<&mut crate::operator::RecursiveStats>,
) -> Result<Option<WorkRow>, E>
where
    E: From<Error> + From<ReadInterruption>,
{
    loop {
        check()?;
        let mut exhausted = false;
        if let Frontier::Probing { partitions, pending, codec } = frontier {
            if let Some(row) = pending.pop_front() {
                if let Some(sample) = &mut stats {
                    sample.work.rows += 1;
                }
                return Ok(Some(row));
            }
            match partitions.front_mut() {
                Some(partition) => {
                    if !partition.opened {
                        partition.opened = true;
                        if let (Some(index), Some(sample)) = (index.as_mut(), stats.as_deref_mut()) {
                            let read = index.resident(partition.index)?;
                            sample.base.loops += 1;
                            sample.base.rows += read;
                        }
                    }
                    match partition.next_batch(codec, PROBE_ROWS)? {
                        Some(batch) => {
                            for row in batch {
                                pending.push_back(work_row(row)?);
                            }
                        }
                        None => {
                            partitions.pop_front();
                        }
                    }
                    continue;
                }
                None => exhausted = true,
            }
        }
        if exhausted {
            *frontier = Frontier::Queue;
        }
        let Some(level) = work.front()?.map(|row| row.level) else {
            return Ok(None);
        };
        if *expanding == Some(level) {
            let row = work.pop_front()?.ok_or(Error::MissingInput)?;
            if let Some(sample) = &mut stats {
                sample.work.rows += 1;
            }
            return Ok(Some(row));
        }
        if collecting(stage) {
            return Ok(None);
        }
        *expanding = Some(level);
        if !index.as_ref().is_some_and(Lookup::spilled) {
            // At a level boundary no successors of this level have been
            // queued yet. Keep equal-key peers stable; a level on disk is
            // ordered as it reads back.
            if index.is_some() {
                work.sort_level(level);
            }
            continue;
        }
        let spec = index.as_ref().map_or_else(|| PartitionSpec::new(0), Lookup::spec);
        let (store, quota) = files(memory)?;
        let mut buckets = SpilledRows::open(&store, &quota, work.file_layout(), spec)?;
        let mut encoded = Vec::new();
        while work.front()?.is_some_and(|row| row.level == level) {
            check()?;
            let row = work.pop_front()?.ok_or(Error::MissingInput)?;
            WorkQueue::encode(&row, &mut encoded);
            buckets.write(&encoded, row.probe.map_or(0, lookup::hash))?;
        }
        let codec = RowCodec::new(work.file_layout().clone());
        *frontier = Frontier::Probing { partitions: partitions(buckets.into_partitions()?), pending: VecDeque::new(), codec };
    }
}

/// The level in progress left candidates in the collect: they are to be
/// replayed before the next level is entered. `take_work_row` stops at a
/// level boundary on this, and the caller replays on it; both must agree.
fn collecting(stage: &Stage) -> bool {
    matches!(stage, Stage::Collect(rows) if !rows.is_empty())
}

/// The level's candidates are complete: check them against the
/// deduplication set partition by partition, then collect the next level's.
fn close_level(stage: &mut Stage, level: i64) -> Result<(), Error> {
    if let Stage::Collect(rows) = std::mem::replace(stage, Stage::Stream) {
        *stage = Stage::Replay { level, partitions: partitions(rows.into_partitions()?) };
    }
    Ok(())
}

pub(super) fn iterate<R: StatementReader>(
    anchor: &mut Pull<'_, R::Error>,
    reader: &R,
    layout: &RowLayout,
    lookup: Option<(usize, usize)>,
    traversal: Option<&physical_expr::traversal::Traversal>,
    joined: Option<&(usize, R::Table)>,
    distinct: bool,
    predicates: &[Arc<PhysicalExpr>],
    expressions: &[Arc<PhysicalExpr>],
    params: &[ScalarValue],
    eval: EvalContext<'_>,
    memory: &MemoryBudget,
    check: &dyn Fn() -> Result<(), R::Error>,
    mut stats: Option<&mut crate::operator::RecursiveStats>,
    run: &mut Run<'_, R::Error>,
) -> Result<(), R::Error> {
    let base = joined.map(|(_, table)| reader.prepare(table)).transpose()?;
    let mut cursor = None;
    let mut index = None;
    let mut matches = None;
    let mut next_match = 0;
    let mut expanding = None;
    let mut current = Vec::new();
    // One invocation per rescan. Queue the anchor before expanding any
    // row, and put each successor behind all remaining rows of its level.
    let mut work = WorkQueue::new(layout, memory);
    let mut depth = 0i64;
    let width = expressions.len();
    if layout.len() != width + traversal.map_or(0, |state| state.width()) {
        return Err(Error::InvalidProgram.into());
    }
    let mut dedup = Dedup::new(memory);
    let codec = RowCodec::new(layout.clone());
    let mut stage = Stage::Stream;
    let mut frontier = Frontier::Queue;
    // Temporary-file I/O of the candidate partitions of the levels that
    // were replayed.
    let mut candidate_io = SpillStats::default();
    let mut key = Vec::new();
    let mut seeding = true;
    let outer = eval.outer.unwrap_or_default();
    let mut inputs = outer.to_vec();
    run(&mut |limit| loop {
        check()?;
        let max = limit.get();
        // The candidates of the expanded level, partition by partition.
        if let Stage::Replay { level, partitions } = &mut stage {
            let mut output = Vec::new();
            let mut done = false;
            while output.len() < max && !done {
                check()?;
                let Some(partition) = partitions.front_mut() else {
                    done = true;
                    break;
                };
                let Some(batch) = partition.next_batch(&codec, max - output.len())? else {
                    let finished = partitions.pop_front().ok_or(Error::MissingInput)?;
                    candidate_io.add(&finished.file.summary());
                    continue;
                };
                for row in batch {
                    key.clear();
                    for field in &row {
                        crate::operator::groups::append_field_key(&mut key, field)?;
                    }
                    if !dedup.insert(&key)? {
                        continue;
                    }
                    if traversal.is_none_or(|t| t.expandable(&row)) {
                        let probe = match lookup {
                            Some((_, slot)) => row.get(slot).ok_or(Error::MissingInput)?.as_i64().map_err(Error::from)?,
                            None => None,
                        };
                        let values = row.clone();
                        work.push_back(WorkRow { values, level: *level, probe })?;
                    }
                    output.push(row);
                }
            }
            if done {
                if dedup.overloaded() {
                    dedup.rebalance()?;
                }
                let (store, quota) = files(memory)?;
                stage = Stage::Collect(SpilledRows::open(&store, &quota, layout, dedup.spec())?);
            }
            if !output.is_empty() {
                return Ok(Some(output));
            }
            if !done {
                continue;
            }
        }
        // Produce the next candidate rows by expanding the frontier.
        let batch = if seeding {
            let Some(rows) = anchor(limit)? else {
                // LIMIT can stop on the anchor without ever entering this scan.
                if let Some(sample) = &mut stats {
                    sample.work.loops += 1;
                }
                seeding = false;
                // Rows of the anchor that the deduplication set collected
                // are level 0 like the ones it emitted. A collect that
                // took nothing (the set spilled on the anchor's last row)
                // has no level to replay.
                if collecting(&stage) {
                    close_level(&mut stage, 0)?;
                }
                continue;
            };
            rows
        } else {
            inputs.truncate(outer.len());
            if let (Some((position, _)), Some(table)) = (joined, &base) {
                // Resume the same scan across pulls: the current work row
                // is paired with every match before the next row is taken.
                if current.is_empty() {
                    // The index is built before the first work row so that
                    // the level's rows are grouped by its partitions.
                    if let Some((key, _)) = lookup {
                        if index.is_none() {
                            let scan = reader.scan(table, ScanBounds::Full)?;
                            index = Some(Lookup::build(scan, R::layout(table), key, check, memory, stats.as_deref_mut().map(|sample| &mut sample.base))?);
                        }
                    }
                    let Some(row) = take_work_row(&mut work, &mut frontier, &mut index, &mut expanding, &stage, memory, &check, stats.as_deref_mut())? else {
                        if collecting(&stage) {
                            close_level(&mut stage, depth)?;
                            continue;
                        }
                        return Ok(None);
                    };
                    matches = row.probe;
                    next_match = 0;
                    depth = row.level.checked_add(1).ok_or(Error::ProgramLimit)?;
                    if lookup.is_none() {
                        cursor = Some(reader.scan(table, ScanBounds::Full)?);
                        if let Some(sample) = &mut stats {
                            sample.base.loops += 1;
                        }
                    }
                    current = row.values;
                }
                let values = if lookup.is_some() {
                    let index = index.as_mut().ok_or(Error::MissingInput)?;
                    let item = match matches {
                        Some(k) => index.get(k)?.get(next_match).cloned(),
                        None => None,
                    };
                    next_match += 1;
                    item
                } else {
                    cursor.as_mut().ok_or(Error::MissingInput)?.advance()?
                        .map(|row| row.into_row_values(R::layout(table))).transpose().map_err(Error::from)?
                };
                let Some(values) = values else {
                    cursor = None;
                    current.clear();
                    continue;
                };
                if lookup.is_none() {
                    if let Some(sample) = &mut stats {
                        sample.base.rows += 1;
                    }
                }
                if *position == 0 {
                    inputs.extend(values);
                    inputs.extend_from_slice(&current[..width]);
                } else {
                    inputs.extend_from_slice(&current[..width]);
                    inputs.extend(values);
                }
            } else {
                let Some(WorkRow { values: row, level, .. }) = take_work_row(&mut work, &mut frontier, &mut index, &mut expanding, &stage, memory, &check, stats.as_deref_mut())? else {
                    if collecting(&stage) {
                        close_level(&mut stage, depth)?;
                        continue;
                    }
                    return Ok(None);
                };
                depth = level.checked_add(1).ok_or(Error::ProgramLimit)?;
                current = row;
                inputs.extend_from_slice(&current[..width]);
            }
            let mut keep = true;
            for test in predicates {
                let value = test.evaluate_with_values(&inputs, params, eval)?;
                if value.truth().map_err(Error::from)? != values::Truth::True {
                    keep = false;
                    break;
                }
            }
            if let Some(sample) = &mut stats {
                if keep { sample.produced += 1; } else { sample.rejected += 1; }
            }
            if !keep {
                continue;
            }
            let next = expressions
                .iter()
                .map(|e| e.evaluate_with_values(&inputs, params, eval))
                .collect::<Result<Vec<_>, _>>()?;
            vec![next]
        };
        let mut output = Vec::with_capacity(batch.len());
        for mut row in batch {
            if row.len() != width { return Err(Error::InvalidRow.into()); }
            if let Some(state) = traversal {
                let parent = if seeding { &[][..] } else { &current[width..] };
                state.extend(&mut row, parent, depth)?;
            }
            if distinct {
                key.clear();
                for field in &row {
                    crate::operator::groups::append_field_key(&mut key, field)?;
                }
                match &mut stage {
                    Stage::Stream => {
                        if !dedup.insert(&key)? {
                            continue;
                        }
                        if dedup.spilled() {
                            // This row was checked against the whole set;
                            // the rest of the level reaches it by partition.
                            let (store, quota) = files(memory)?;
                            stage = Stage::Collect(SpilledRows::open(&store, &quota, layout, dedup.spec())?);
                        }
                    }
                    Stage::Collect(rows) => {
                        rows.write(&row, Dedup::hash(&key))?;
                        continue;
                    }
                    Stage::Replay { .. } => return Err(Error::InvalidProgram.into()),
                }
            }
            if traversal.is_none_or(|t| t.expandable(&row)) {
                // Validate the probe once, before sorting. A conversion
                // failure must never turn into a NULL comparison key.
                let probe = match lookup {
                    Some((_, slot)) => row.get(slot).ok_or(Error::MissingInput)?
                        .as_i64().map_err(Error::from)?,
                    None => None,
                };
                let values = row.clone();
                work.push_back(WorkRow { values, level: depth, probe })?;
            }
            output.push(row);
        }
        if !output.is_empty() {
            return Ok(Some(output));
        }
    })?;
    if let Some(sample) = &mut stats {
        sample.working_table = work.working_table();
        sample.dedup = dedup.stats();
        sample.dedup.spill.add(&candidate_io);
        sample.dedup.spill.spilled |= candidate_io.spilled;
        sample.index = index.as_ref().map(|index| index.stats());
    }
    Ok(())
}
