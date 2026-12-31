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

//! A row buffer that is scanned again and again: the counterpart of
//! PostgreSQL's tuplestore for a materialized CTE, a transition table or a
//! working table.
//!
//! Rows stay in a `Vec` until they would exceed the target (`work_mem`).
//! Then every resident row moves to one temporary file, in insertion
//! order, and later batches append to it. The switch happens once, as in
//! PostgreSQL. A cursor reads either state from its own position, so two
//! references to one CTE can be scanned interleaved.
//!
//! Batches are the unit at both ends: the executor's pull contract is a
//! batch, and the file format (`[u32 length][row]` frames, see
//! `SpillPartition::append_row`) may become columnar later without
//! changing either side.

use std::mem::size_of;
use std::sync::{Arc, Mutex, MutexGuard};

use physical_expr::Error;
use sql_types::RowLayout;
use values::ScalarValue;

use super::{RowCodec, SpillPartition, SpillQuota, SpillStats, SpillStore, SPILL_BLOCK_SIZE};
use crate::operator::memory::{row_bytes, MemoryBudget};

type Row = Vec<ScalarValue>;

/// The largest batch a row iterator pulls when the consumer has no batch
/// size of its own, matching the batch the materializer pushes.
const CURSOR_ROWS: usize = 64;

enum State {
    /// Rows below the target, with the bytes they retain.
    Memory { rows: Vec<Row>, bytes: usize },
    /// Every row in one file in insertion order. `peak` is what the
    /// resident rows retained before the switch.
    Disk { file: SpillPartition, peak: usize },
}

/// A buffer of rows with insertion-order scans from any number of
/// independent positions, spilling past its target into one file.
///
/// The state is behind a mutex rather than a ref cell: a suspended portal
/// resumes on another session thread, and the resumable scan contract
/// (`OwnedScan`) therefore requires a `Send` cursor over this buffer.
/// Every lock is held for one batch push or one window refill only.
pub struct SpillBuffer {
    layout: Arc<RowLayout>,
    codec: RowCodec,
    target: usize,
    // Taken by the switch to the file. `None` keeps every row in memory.
    spill: Option<(Arc<SpillStore>, SpillQuota)>,
    state: Mutex<State>,
}

impl SpillBuffer {
    /// A buffer that spills once its rows retain more than `target` bytes.
    /// Without a temporary store in `memory` the target does not bind and
    /// the rows stay in memory.
    pub fn new(layout: RowLayout, target: usize, memory: &MemoryBudget) -> Self {
        // A store without a quota, as a session budget carries, never
        // refuses a byte; the statement's quota caps it in `for_execution`.
        let spill = memory.spill_store.clone().map(|store| {
            let quota = memory.spill.clone().unwrap_or_else(|| SpillQuota::new(u64::MAX));
            (store, quota)
        });
        let codec = RowCodec::new(layout.clone());
        Self {
            layout: Arc::new(layout),
            codec,
            target,
            spill,
            state: Mutex::new(State::Memory { rows: Vec::new(), bytes: 0 }),
        }
    }

    pub fn layout(&self) -> &RowLayout {
        &self.layout
    }

    /// Append a batch in order. The switch to the file is decided once per
    /// batch: when the resident rows plus this batch exceed the target, the
    /// resident rows are written first and this batch follows them.
    pub fn push_batch(&self, batch: Vec<Row>) -> Result<(), Error> {
        if batch.is_empty() {
            return Ok(());
        }
        let bytes = retained_bytes(&batch);
        let mut state = self.lock()?;
        match &mut *state {
            State::Memory { rows, bytes: resident } => {
                if self.spill.is_some() && resident.saturating_add(bytes) > self.target {
                    let taken = std::mem::take(rows);
                    let peak = *resident;
                    let file = match self.spill_file(taken.iter().chain(batch.iter())) {
                        Ok(file) => file,
                        Err(error) => {
                            // The statement fails with the error; keep the
                            // rows that were resident rather than losing them.
                            *rows = taken;
                            return Err(error);
                        }
                    };
                    *state = State::Disk { file, peak };
                    return Ok(());
                }
                for row in batch {
                    rows.try_reserve(1).map_err(|_| Error::SpillMemory)?;
                    *resident = resident.saturating_add(retained_bytes(std::slice::from_ref(&row)));
                    rows.push(row);
                }
                Ok(())
            }
            State::Disk { file, .. } => {
                for row in &batch {
                    file.append_row(&self.codec, row)?;
                }
                Ok(())
            }
        }
    }

    /// One file holding `rows` in order. A failure drops the file and
    /// releases its quota; the statement ends with the error.
    fn spill_file<'r>(&self, rows: impl IntoIterator<Item = &'r Row>) -> Result<SpillPartition, Error> {
        let (store, quota) = self.spill.as_ref().ok_or(Error::InvalidProgram)?;
        let mut file = store.create_partition(quota)?;
        for row in rows {
            file.append_row(&self.codec, row)?;
        }
        Ok(file)
    }

    /// Number of rows, in memory and on disk.
    pub fn len(&self) -> usize {
        match &*self.state_or_poisoned() {
            State::Memory { rows, .. } => rows.len(),
            State::Disk { file, .. } => usize::try_from(file.row_count()).unwrap_or(usize::MAX),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// True once every row lives in the temporary file.
    pub fn spilled(&self) -> bool {
        matches!(&*self.state_or_poisoned(), State::Disk { .. })
    }

    /// The most memory the resident rows retained.
    pub fn memory_bytes(&self) -> usize {
        match &*self.state_or_poisoned() {
            State::Memory { bytes, .. } => *bytes,
            State::Disk { peak, .. } => *peak,
        }
    }

    /// Bytes of the temporary file so far.
    pub fn disk_bytes(&self) -> u64 {
        match &*self.state_or_poisoned() {
            State::Memory { .. } => 0,
            State::Disk { file, .. } => file.length(),
        }
    }

    /// Temporary-file I/O of this buffer so far; empty while in memory.
    pub fn stats(&self) -> SpillStats {
        match &*self.state_or_poisoned() {
            State::Memory { .. } => SpillStats::default(),
            State::Disk { file, .. } => file.summary(),
        }
    }

    /// A scan from the first row with its own position.
    pub fn cursor(&self) -> SpillCursor<'_> {
        SpillCursor { buffer: self, position: ScanPosition::new() }
    }

    fn lock(&self) -> Result<MutexGuard<'_, State>, Error> {
        // A panic inside a push or a refill poisons the lock; the statement
        // that owned it is already failing.
        self.state.lock().map_err(|_| Error::InvalidProgram)
    }

    fn state_or_poisoned(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

fn retained_bytes(rows: &[Row]) -> usize {
    rows.iter()
        .fold(0usize, |bytes, row| bytes.saturating_add(row_bytes(row)).saturating_add(size_of::<Row>()))
}

/// Where one scan is, apart from the buffer it reads, so an iterator can
/// own the buffer and its position and still be sent to another thread.
pub(crate) struct ScanPosition {
    // Rows returned so far; in the disk state also the number of frames a
    // scan that began in memory has to skip.
    rows_read: u64,
    offset: u64,
    // A scan that starts in memory learns the file layout only once it
    // reads from the disk state.
    offset_valid: bool,
    window: Vec<u8>,
    window_start: u64,
}

impl ScanPosition {
    fn new() -> Self {
        Self { rows_read: 0, offset: 0, offset_valid: false, window: Vec::new(), window_start: 0 }
    }
}

/// One scan over a buffer, from the first row, with its own position. Reads
/// from the memory state clone a slice of the rows; reads from the file
/// decode frames out of a 64 KiB read-ahead window, locking the buffer once
/// per window refill.
pub struct SpillCursor<'a> {
    buffer: &'a SpillBuffer,
    position: ScanPosition,
}

impl SpillCursor<'_> {
    /// The next batch of at most `max` rows, or `None` at the end.
    pub fn next_batch(&mut self, max: usize) -> Result<Option<Vec<Row>>, Error> {
        self.buffer.read_batch(&mut self.position, max)
    }
}

impl SpillBuffer {
    /// Read the next batch of a scan at `position`.
    fn read_batch(&self, position: &mut ScanPosition, max: usize) -> Result<Option<Vec<Row>>, Error> {
        let max = max.max(1);
        let mut state = self.lock()?;
        match &mut *state {
            State::Memory { rows, .. } => {
                let start = usize::try_from(position.rows_read).map_err(|_| Error::InvalidRow)?;
                let rest = rows.get(start..).ok_or(Error::InvalidRow)?;
                if rest.is_empty() {
                    return Ok(None);
                }
                let end = start.saturating_add(max).min(start.saturating_add(rest.len()));
                position.rows_read = end as u64;
                Ok(Some(rest[..end - start].to_vec()))
            }
            State::Disk { file, .. } => {
                let length = file.length();
                if !position.offset_valid {
                    skip(position, file, length)?;
                    position.offset_valid = true;
                }
                if position.offset >= length {
                    return Ok(None);
                }
                let mut out = Vec::new();
                while out.len() < max && position.offset < length {
                    let header = resident(file, &mut position.window, &mut position.window_start, position.offset, 4, length)?;
                    let len = u64::from(u32::from_le_bytes(header.try_into().map_err(|_| Error::InvalidRow)?));
                    let end = position
                        .offset
                        .checked_add(4)
                        .and_then(|end| end.checked_add(len))
                        .filter(|end| *end <= length)
                        .ok_or(Error::InvalidRow)?;
                    let len = usize::try_from(len).map_err(|_| Error::InvalidRow)?;
                    let bytes = resident(
                        file,
                        &mut position.window,
                        &mut position.window_start,
                        position.offset + 4,
                        len,
                        length,
                    )?;
                    let row = self.codec.decode(bytes)?;
                    out.push(row);
                    position.offset = end;
                    position.rows_read += 1;
                    file.count_row_read();
                }
                Ok(Some(out))
            }
        }
    }
}

/// The buffer switched to its file after a scan returned rows: walk the
/// frames of those rows to find where the scan continues.
fn skip(position: &mut ScanPosition, file: &mut SpillPartition, length: u64) -> Result<(), Error> {
    position.offset = 0;
    let mut skipped = 0;
    while skipped < position.rows_read {
        let header = resident(file, &mut position.window, &mut position.window_start, position.offset, 4, length)?;
        let len = u64::from(u32::from_le_bytes(header.try_into().map_err(|_| Error::InvalidRow)?));
        position.offset = position
            .offset
            .checked_add(4)
            .and_then(|end| end.checked_add(len))
            .filter(|end| *end <= length)
            .ok_or(Error::InvalidRow)?;
        skipped += 1;
    }
    Ok(())
}

/// Borrow `[offset, offset + len)` through the read-ahead window, refilling
/// it with one block (or the range itself, if larger) when it does not hold
/// the range.
fn resident<'a>(
    file: &mut SpillPartition,
    window: &'a mut Vec<u8>,
    window_start: &mut u64,
    offset: u64,
    len: usize,
    length: u64,
) -> Result<&'a [u8], Error> {
    let end = offset.checked_add(len as u64).ok_or(Error::InvalidRow)?;
    if offset >= *window_start && end <= window_start.saturating_add(window.len() as u64) {
        let start = usize::try_from(offset - *window_start).map_err(|_| Error::InvalidRow)?;
        return window.get(start..start.checked_add(len).ok_or(Error::InvalidRow)?).ok_or(Error::InvalidRow);
    }
    let remaining = usize::try_from(length.checked_sub(offset).ok_or(Error::InvalidRow)?)
        .map_err(|_| Error::InvalidRow)?;
    let want = SPILL_BLOCK_SIZE.max(len).min(remaining);
    window
        .try_reserve_exact(want.saturating_sub(window.len()))
        .map_err(|_| Error::SpillMemory)?;
    window.resize(want, 0);
    file.read_exact_at(offset, window)?;
    *window_start = offset;
    window.get(..len).ok_or(Error::InvalidRow)
}

/// Row iterator over a buffer from its first row, for consumers bound to
/// the resumable scan contract (`OwnedScan`); batches are pulled underneath.
/// It owns the buffer, so it outlives the borrow that created it. The batch
/// starts at one row and doubles up to `CURSOR_ROWS`: a probe that stops at
/// its first match clones one row, a full scan soon reads in batches.
pub struct SpillRows {
    buffer: Arc<SpillBuffer>,
    position: ScanPosition,
    batch: usize,
    pending: std::vec::IntoIter<Row>,
}

impl SpillRows {
    pub fn new(buffer: Arc<SpillBuffer>) -> Self {
        Self {
            buffer,
            position: ScanPosition::new(),
            batch: 1,
            pending: Vec::new().into_iter(),
        }
    }
}

impl Iterator for SpillRows {
    type Item = Result<Row, Error>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(row) = self.pending.next() {
                return Some(Ok(row));
            }
            match self.buffer.read_batch(&mut self.position, self.batch) {
                Ok(Some(rows)) => {
                    self.batch = self.batch.saturating_mul(2).min(CURSOR_ROWS);
                    self.pending = rows.into_iter();
                }
                Ok(None) => return None,
                Err(error) => return Some(Err(error)),
            }
        }
    }
}
