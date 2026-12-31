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

//! A growing set of byte keys that spills: the deduplication set of a
//! `UNION` recursion, the key of every row emitted so far.
//!
//! Below `work_mem` it is one hash set. Past it the keys move to one file
//! per hash partition and one partition stays resident: a key of another
//! partition writes the resident one back and reads the new one in.
//! Callers that present their rows grouped by `SpillKeySet::hash` pay one
//! read and one write per partition they touch.

use std::collections::HashSet;
use std::hash::{Hash, Hasher};
use std::mem::size_of;
use std::sync::Arc;

use physical_expr::Error;
use sql_types::{ColumnDesc, Oid, RowLayout};
use values::ScalarValue;

use crate::operator::memory::MemoryBudget;
use crate::operator::spill::{PartitionSpec, RowCodec, SpillPartition, SpillQuota, SpillStats, SpillStore};
use crate::operator::HashedSet;

/// Most partitions once the set spills.
const MAX_PARTITIONS: usize = 256;
const REFILL_ROWS: usize = 64;

fn key_row(key: &[u8]) -> Result<ScalarValue, Error> {
    ScalarValue::bytes(&Oid::BYTEA.sql_type(), Arc::from(key)).map_err(Error::from)
}

fn key_of(row: Vec<ScalarValue>) -> Result<Vec<u8>, Error> {
    let mut row = row;
    let value = row.pop().ok_or(Error::InvalidRow)?;
    let bytes = value.as_bytes()?.ok_or(Error::InvalidRow)?;
    Ok(bytes.to_vec())
}

struct Partitions {
    spec: PartitionSpec,
    files: Vec<SpillPartition>,
    // The partition whose keys are in `SpillKeySet::seen`, if any.
    cached: Option<usize>,
    dirty: bool,
}

pub(crate) struct SpillKeySet {
    target: usize,
    spill: Option<(Arc<SpillStore>, SpillQuota)>,
    codec: RowCodec,
    seen: HashSet<Vec<u8>>,
    // Retained bytes of `seen`: the whole set in memory, one partition
    // once spilled.
    bytes: usize,
    peak: usize,
    rows: usize,
    // Retained bytes per key once the set spilled, to estimate its growth.
    per_key: usize,
    partitions: Option<Partitions>,
    disk: u64,
    stats: SpillStats,
}

impl SpillKeySet {
    /// Hash a key into the partition space. Callers group their rows by
    /// it, so a level reaches the set partition by partition.
    pub(crate) fn hash(key: &[u8]) -> u32 {
        let mut state = std::collections::hash_map::DefaultHasher::new();
        key.hash(&mut state);
        (state.finish() & 0xffff_ffff) as u32
    }

    /// A set that keeps at most `work_mem` of keys resident.
    pub(crate) fn new(memory: &MemoryBudget) -> Self {
        let codec = RowCodec::new(RowLayout::new(vec![ColumnDesc::new(Oid::BYTEA.sql_type(), true)]));
        let spill = memory.spill_store.clone().map(|store| {
            let quota = memory.spill.clone().unwrap_or_else(|| SpillQuota::new(u64::MAX));
            (store, quota)
        });
        Self {
            target: memory.sort_target().unwrap_or(usize::MAX),
            spill,
            codec,
            seen: HashSet::new(),
            bytes: 0,
            peak: 0,
            rows: 0,
            per_key: 0,
            partitions: None,
            disk: 0,
            stats: SpillStats::default(),
        }
    }

    /// True when `key` was not in the set; it is inserted either way.
    /// Once spilled, the key's partition is resident after the call.
    pub(crate) fn insert(&mut self, key: &[u8]) -> Result<bool, Error> {
        let index = self.partitions.as_ref().map(|p| p.spec.partition_of(Self::hash(key)));
        if let Some(index) = index {
            self.resident(index)?;
        }
        let fresh = self.seen.insert(key.to_vec());
        if fresh {
            if let Some(partitions) = self.partitions.as_mut() {
                partitions.dirty = true;
            }
            self.grow(key.len() + size_of::<Vec<u8>>() + 8);
        }
        if self.partitions.is_none() && self.spill.is_some() && self.bytes > self.target {
            self.per_key = self.bytes / self.rows.max(1);
            self.repartition(PartitionSpec::new(self.bytes.div_ceil(self.target.max(1))))?;
        }
        Ok(fresh)
    }

    fn grow(&mut self, bytes: usize) {
        self.bytes = self.bytes.saturating_add(bytes);
        self.peak = self.peak.max(self.bytes);
        self.rows += 1;
    }

    /// The partition layout callers group their rows by.
    pub(crate) fn spec(&self) -> PartitionSpec {
        self.partitions.as_ref().map_or_else(|| PartitionSpec::new(0), |p| p.spec)
    }

    pub(crate) fn spilled(&self) -> bool {
        self.partitions.is_some()
    }

    /// True when the set outgrew its partitions: the resident one is past
    /// the target, or the keys are more than the partitions can hold.
    /// The caller rebalances at a level boundary.
    pub(crate) fn overloaded(&self) -> bool {
        let Some(partitions) = &self.partitions else {
            return false;
        };
        self.bytes > self.target
            || self.rows.saturating_mul(self.per_key) > partitions.spec.count().saturating_mul(self.target)
    }

    /// Rehash the set into twice the partitions, at most `MAX_PARTITIONS`.
    pub(crate) fn rebalance(&mut self) -> Result<(), Error> {
        let count = self
            .partitions
            .as_ref()
            .map_or(0, |p| p.spec.count())
            .saturating_mul(2)
            .min(MAX_PARTITIONS);
        // At the cap the same layout is written again to no effect; a
        // partition then stays resident past the target.
        if self.partitions.as_ref().is_none_or(|p| p.spec.count() < count) {
            self.repartition(PartitionSpec::new(count))?;
        }
        Ok(())
    }

    /// Make partition `index` the resident one, writing the keys of the
    /// partition it replaces back to its file.
    fn resident(&mut self, index: usize) -> Result<(), Error> {
        let (dirty, cached) = match self.partitions.as_mut() {
            Some(partitions) if partitions.cached == Some(index) => return Ok(()),
            Some(partitions) => (partitions.dirty, partitions.cached),
            None => return Ok(()),
        };
        if dirty {
            let cached = cached.ok_or(Error::InvalidProgram)?;
            let (store, quota) = self.spill.clone().ok_or(Error::InvalidProgram)?;
            let mut file = store.create_partition(&quota)?;
            for key in &self.seen {
                file.append_row(&self.codec, &[key_row(key)?])?;
            }
            let written = file.length();
            let old = std::mem::replace(&mut self.partitions.as_mut().ok_or(Error::InvalidProgram)?.files[cached], file);
            self.disk = self.disk.saturating_sub(old.length()).saturating_add(written);
            self.account(&old);
            self.partitions.as_mut().ok_or(Error::InvalidProgram)?.dirty = false;
        }
        let mut reader = self.partitions.as_mut().ok_or(Error::InvalidProgram)?.files[index].reader()?;
        self.seen.clear();
        self.bytes = 0;
        while let Some(batch) = reader.next_batch(&self.codec, REFILL_ROWS, usize::MAX)? {
            for row in batch {
                let key = key_of(row)?;
                self.bytes = self.bytes.saturating_add(key.len() + size_of::<Vec<u8>>() + 8);
                self.seen.insert(key);
            }
        }
        drop(reader);
        let partitions = self.partitions.as_mut().ok_or(Error::InvalidProgram)?;
        partitions.cached = Some(index);
        self.peak = self.peak.max(self.bytes);
        Ok(())
    }

    /// Move every key into `spec.count()` files. No partition is resident
    /// afterwards.
    fn repartition(&mut self, spec: PartitionSpec) -> Result<(), Error> {
        let (store, quota) = self.spill.clone().ok_or(Error::InvalidProgram)?;
        let codec = self.codec.clone();
        let mut files = Vec::with_capacity(spec.count());
        for _ in 0..spec.count() {
            files.push(store.create_partition(&quota)?);
        }
        let put = |key: &[u8], files: &mut [SpillPartition]| -> Result<(), Error> {
            let file = files.get_mut(spec.partition_of(Self::hash(key))).ok_or(Error::InvalidRow)?;
            file.append_row(&codec, &[key_row(key)?])?;
            Ok(())
        };
        let old = self.partitions.take();
        let resident = std::mem::take(&mut self.seen);
        for key in &resident {
            put(key, &mut files)?;
        }
        // Every old file is read in full before it is dropped, so a failure
        // halfway leaves the statement with its error and no stale state.
        if let Some(old) = old {
            for (index, mut file) in old.files.into_iter().enumerate() {
                if old.cached == Some(index) {
                    continue;
                }
                let mut reader = file.reader()?;
                while let Some(batch) = reader.next_batch(&codec, REFILL_ROWS, usize::MAX)? {
                    for row in batch {
                        put(&key_of(row)?, &mut files)?;
                    }
                }
                self.account(&file);
            }
        }
        self.disk = files.iter().map(SpillPartition::length).sum();
        self.bytes = 0;
        self.partitions = Some(Partitions { spec, files, cached: None, dirty: false });
        Ok(())
    }

    fn account(&mut self, file: &SpillPartition) {
        let summary = file.summary();
        self.stats.add(&summary);
        self.stats.spilled = true;
    }

    pub(crate) fn stats(&self) -> HashedSet {
        HashedSet {
            rows: self.rows as u64,
            partitions: self.partitions.as_ref().map_or(0, |p| p.spec.count()),
            memory_bytes: self.peak,
            disk_bytes: self.disk,
            spill: self.stats,
        }
    }
}
