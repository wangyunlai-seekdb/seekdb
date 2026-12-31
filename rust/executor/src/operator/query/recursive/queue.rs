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

//! The frontier of a recursive union: the rows waiting to be expanded, in
//! breadth-first order.
//!
//! Rows stay in a deque until they would retain more than `work_mem`. From
//! then on every new row goes to one temporary file in queue order, and a
//! pop that finds the deque empty reads a batch back from the file's head.
//! The file keeps the queue's order, so the rows of one level are
//! contiguous in it: a level boundary only ever reads back that level.

use std::collections::VecDeque;
use std::mem::size_of;
use std::sync::Arc;

use physical_expr::Error;
use sql_types::{ColumnDesc, Oid, RowLayout};
use values::ScalarValue;

use crate::operator::memory::{row_bytes, MemoryBudget};
use crate::operator::spill::{RowCodec, SpillPartition, SpillQuota, SpillStore};
use crate::operator::WorkingTable;

pub(super) struct WorkRow {
    pub values: Vec<ScalarValue>,
    pub level: i64,
    pub probe: Option<i64>,
}

/// Rows read back per refill: enough to amortize a block read and a
/// decode, few enough that the resident set stays near the target.
const REFILL_ROWS: usize = 64;

pub(super) struct WorkQueue {
    codec: RowCodec,
    // `usize::MAX` without a `work_mem` target: every row stays resident.
    target: usize,
    spill: Option<(Arc<SpillStore>, SpillQuota)>,
    prefix: VecDeque<WorkRow>,
    bytes: usize,
    peak: usize,
    // Rows queued, resident and in the file.
    rows: u64,
    peak_rows: u64,
    // Created at the switch; every later row is appended to it.
    tail: Option<SpillPartition>,
    // The frame boundary in `tail` where the next refill starts.
    head: u64,
    scratch: Vec<ScalarValue>,
    // The level whose resident rows were ordered by probe key. A batch
    // read back for it is ordered the same way as it arrives.
    sorted_level: Option<i64>,
}

impl WorkQueue {
    /// A queue over rows of `layout` (the node's output, traversal columns
    /// included) that keeps at most `work_mem` of them resident.
    pub(super) fn new(layout: &RowLayout, memory: &MemoryBudget) -> Self {
        // The file row carries the queue's own two columns behind the
        // output: the level and the lookup key.
        let mut columns = layout.columns().to_vec();
        columns.push(ColumnDesc::new(Oid::INT8.sql_type(), true));
        columns.push(ColumnDesc::new(Oid::INT8.sql_type(), true));
        let spill = memory.spill_store.clone().map(|store| {
            let quota = memory.spill.clone().unwrap_or_else(|| SpillQuota::new(u64::MAX));
            (store, quota)
        });
        Self {
            codec: RowCodec::new(RowLayout::new(columns)),
            target: memory.sort_target().unwrap_or(usize::MAX),
            spill,
            prefix: VecDeque::new(),
            bytes: 0,
            peak: 0,
            rows: 0,
            peak_rows: 0,
            tail: None,
            head: 0,
            scratch: Vec::new(),
            sorted_level: None,
        }
    }

    fn row_bytes(row: &WorkRow) -> usize {
        row_bytes(&row.values) + size_of::<WorkRow>()
    }

    /// Append a row behind every queued row.
    pub(super) fn push_back(&mut self, row: WorkRow) -> Result<(), Error> {
        let bytes = Self::row_bytes(&row);
        // Once the file exists every row follows it, whatever the deque
        // holds: a row kept resident would overtake the file's rows.
        let resident = self.tail.is_none()
            && (self.spill.is_none() || self.bytes.saturating_add(bytes) <= self.target);
        if resident {
            self.prefix.push_back(row);
            self.bytes += bytes;
            self.peak = self.peak.max(self.bytes);
        } else {
            let scratch = &mut self.scratch;
            Self::encode(&row, scratch);
            match self.tail.as_mut() {
                Some(tail) => tail.append_row(&self.codec, scratch)?,
                None => {
                    let (store, quota) = self.spill.as_ref().ok_or(Error::InvalidProgram)?;
                    self.tail.insert(store.create_partition(quota)?).append_row(&self.codec, scratch)?
                }
            };
        }
        self.rows += 1;
        self.peak_rows = self.peak_rows.max(self.rows);
        Ok(())
    }

    /// The oldest row without taking it, after a refill if nothing is
    /// resident. `None` once the queue is drained.
    pub(super) fn front(&mut self) -> Result<Option<&WorkRow>, Error> {
        if self.prefix.is_empty() {
            self.refill()?;
        }
        Ok(self.prefix.front())
    }

    /// The layout of the file rows, for a caller that groups rows by the
    /// same encoding (`WorkQueue::encode`).
    pub(super) fn file_layout(&self) -> &RowLayout {
        self.codec.layout()
    }

    /// The file form of `row`: its values, then the level and the probe.
    pub(super) fn encode(row: &WorkRow, out: &mut Vec<ScalarValue>) {
        out.clear();
        out.extend_from_slice(&row.values);
        out.push(ScalarValue::bigint(row.level));
        out.push(row.probe.map_or(ScalarValue::NULL, ScalarValue::bigint));
    }

    pub(super) fn pop_front(&mut self) -> Result<Option<WorkRow>, Error> {
        if self.prefix.is_empty() {
            self.refill()?;
        }
        let Some(row) = self.prefix.pop_front() else {
            return Ok(None);
        };
        self.bytes = self.bytes.saturating_sub(Self::row_bytes(&row));
        self.rows -= 1;
        Ok(Some(row))
    }

    /// Order the pending rows of `level` by probe key, equal keys keeping
    /// their arrival order. A level that fits in memory is ordered at
    /// once; once the queue spilled, every batch read back is ordered as
    /// it arrives, so a level past the target comes out ordered group by
    /// group.
    pub(super) fn sort_level(&mut self, level: i64) {
        self.sorted_level = Some(level);
        self.sort_resident(level);
    }

    fn sort_resident(&mut self, level: i64) {
        let run = self.prefix.iter().take_while(|row| row.level == level).count();
        if run > 1 {
            self.prefix.make_contiguous()[..run].sort_by_key(|row| row.probe);
        }
    }

    /// Move the next batch of the file's head into the deque.
    fn refill(&mut self) -> Result<(), Error> {
        let Some(tail) = self.tail.as_mut() else {
            return Ok(());
        };
        if self.head >= tail.length() {
            return Ok(());
        }
        let mut reader = tail.reader_from(self.head)?;
        let batch = reader.next_batch(&self.codec, REFILL_ROWS, self.target)?;
        self.head = reader.position();
        for mut values in batch.into_iter().flatten() {
            let probe = values.pop().ok_or(Error::InvalidRow)?.as_i64()?;
            let level = values.pop().ok_or(Error::InvalidRow)?.as_i64()?.ok_or(Error::InvalidRow)?;
            let row = WorkRow { values, level, probe };
            self.bytes += Self::row_bytes(&row);
            self.prefix.push_back(row);
        }
        self.peak = self.peak.max(self.bytes);
        if let Some(level) = self.sorted_level {
            self.sort_resident(level);
        }
        Ok(())
    }

    /// The queue at its largest, for `Recursive Union` under ANALYZE.
    pub(super) fn working_table(&self) -> WorkingTable {
        WorkingTable {
            rows: self.peak_rows,
            memory_bytes: self.peak,
            disk_bytes: self.tail.as_ref().map_or(0, SpillPartition::length),
            spill: self.tail.as_ref().map(SpillPartition::summary).unwrap_or_default(),
        }
    }
}
