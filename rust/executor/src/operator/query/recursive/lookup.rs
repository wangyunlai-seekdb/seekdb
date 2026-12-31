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

//! The index of the fixed relation in an indexed recursion: its rows by
//! signed key, so a work row finds its matches without scanning the
//! relation again.
//!
//! Below `work_mem` it is one ordered map. Past it the rows move to one
//! file per hash partition of the key and one partition stays resident;
//! a caller that presents a level's work rows partition by partition
//! reads each partition once per level.

use std::collections::BTreeMap;
use std::hash::{Hash, Hasher};
use std::mem::size_of;
use std::sync::Arc;

use physical_expr::Error;
use sql_types::{ColumnDesc, Oid, RowLayout};
use values::{RowAccess, ScalarValue};

use crate::operator::memory::{row_bytes, MemoryBudget, MemoryLimit};
use crate::operator::spill::{PartitionSpec, RowCodec, SpillPartition, SpillQuota, SpillStats, SpillStore};
use crate::operator::{Cursor, HashedSet};

const REFILL_ROWS: usize = 64;

/// Hash a key into the partition space. Callers group their work rows by
/// the same hash, so a level reaches this index partition by partition.
pub(super) fn hash(key: i64) -> u32 {
    let mut state = std::collections::hash_map::DefaultHasher::new();
    key.hash(&mut state);
    (state.finish() & 0xffff_ffff) as u32
}

struct Partitions {
    spec: PartitionSpec,
    files: Vec<SpillPartition>,
    // The partition whose rows are in `Lookup::map`, if any.
    cached: Option<usize>,
}

pub(super) struct Lookup {
    target: usize,
    spill: Option<(Arc<SpillStore>, SpillQuota)>,
    codec: RowCodec,
    map: BTreeMap<i64, Vec<Vec<ScalarValue>>>,
    // Retained bytes of `map`: the whole index in memory, one partition
    // once spilled.
    bytes: usize,
    rows: usize,
    peak: usize,
    // Rows indexed when the map outgrew the target: `peak` over this is
    // the charge per row.
    switched_at: usize,
    // Every row goes here once the map outgrew the target, until the scan
    // ends and the rows are spread over the partitions.
    staging: Option<SpillPartition>,
    partitions: Option<Partitions>,
    disk: u64,
    stats: SpillStats,
}

impl Lookup {
    /// Index a full scan of the relation by `key`, keeping the rows in the
    /// order the scan produced them.
    pub(super) fn build<C: Cursor>(
        mut scan: C,
        layout: &RowLayout,
        key: usize,
        check: &dyn Fn() -> Result<(), C::Error>,
        memory: &MemoryBudget,
        mut reads: Option<&mut crate::operator::ProbeStats>,
    ) -> Result<Self, C::Error>
    where
        C::Error: From<Error> + From<MemoryLimit>,
    {
        let mut columns = vec![ColumnDesc::new(Oid::INT8.sql_type(), true)];
        columns.extend_from_slice(layout.columns());
        let codec = RowCodec::new(RowLayout::new(columns));
        let spill = memory.spill_store.clone().map(|store| {
            let quota = memory.spill.clone().unwrap_or_else(|| SpillQuota::new(u64::MAX));
            (store, quota)
        });
        // A hash index, sized like PostgreSQL's hash structures.
        let mut index = Self {
            target: memory.hash_target().unwrap_or(usize::MAX),
            spill,
            codec,
            map: BTreeMap::new(),
            bytes: 0,
            rows: 0,
            peak: 0,
            switched_at: 0,
            staging: None,
            partitions: None,
            disk: 0,
            stats: SpillStats::default(),
        };
        if let Some(sample) = &mut reads {
            sample.loops += 1;
        }
        while let Some(row) = scan.advance()? {
            check()?;
            if let Some(sample) = &mut reads {
                sample.rows += 1;
            }
            let row = row.into_row_values(layout).map_err(Error::from)?;
            let value = row.get(key).ok_or(Error::MissingInput)?.as_i64().map_err(Error::from)?;
            let Some(k) = value else {
                continue;
            };
            if index.staging.is_none() && index.spill.is_some() && index.bytes > index.target {
                index.switched_at = index.rows;
                let (store, quota) = index.spill.clone().ok_or(Error::InvalidProgram)?;
                let mut staging = store.create_partition(&quota)?;
                for (k, rows) in &index.map {
                    for row in rows {
                        Self::append(&index.codec, &mut staging, *k, row)?;
                    }
                }
                index.map.clear();
                index.bytes = 0;
                index.staging = Some(staging);
            }
            if let Some(staging) = index.staging.as_mut() {
                Self::append(&index.codec, staging, k, &row)?;
            } else {
                index.bytes = index.bytes.saturating_add(row_bytes(&row) + size_of::<Vec<ScalarValue>>() + 24);
                index.peak = index.peak.max(index.bytes);
                index.map.entry(k).or_default().push(row);
            }
            index.rows += 1;
        }
        if let Some(staging) = index.staging.take() {
            index.spread(staging)?;
        }
        Ok(index)
    }

    fn append(codec: &RowCodec, file: &mut SpillPartition, key: i64, row: &[ScalarValue]) -> Result<(), Error> {
        let mut values = Vec::with_capacity(row.len() + 1);
        values.push(ScalarValue::bigint(key));
        values.extend_from_slice(row);
        file.append_row(codec, &values)
    }

    /// Move the staged rows into hash partitions sized so that each one's
    /// map fits the target again.
    fn spread(&mut self, mut staging: SpillPartition) -> Result<(), Error> {
        let estimate = self.rows.saturating_mul(self.bytes_per_row());
        let spec = PartitionSpec::new(estimate.div_ceil(self.target.max(1)));
        let (store, quota) = self.spill.clone().ok_or(Error::InvalidProgram)?;
        let mut files = Vec::with_capacity(spec.count());
        for _ in 0..spec.count() {
            files.push(store.create_partition(&quota)?);
        }
        let codec = &self.codec;
        let mut reader = staging.reader()?;
        while let Some(batch) = reader.next_batch(codec, REFILL_ROWS, usize::MAX)? {
            for mut row in batch {
                let key = row.remove(0).as_i64()?.ok_or(Error::InvalidRow)?;
                let file = files.get_mut(spec.partition_of(hash(key))).ok_or(Error::InvalidRow)?;
                Self::append(codec, file, key, &row)?;
            }
        }
        let summary = staging.summary();
        self.stats.add(&summary);
        self.stats.spilled = true;
        drop(staging);
        self.disk = files.iter().map(SpillPartition::length).sum();
        self.partitions = Some(Partitions { spec, files, cached: None });
        Ok(())
    }

    fn bytes_per_row(&self) -> usize {
        // The map's charge per row before the switch, or a row's own
        // bytes when the relation switched on its first row.
        (self.peak / self.switched_at.max(1)).max(64)
    }

    /// The partition layout callers group their work rows by.
    pub(super) fn spec(&self) -> PartitionSpec {
        self.partitions.as_ref().map_or_else(|| PartitionSpec::new(0), |p| p.spec)
    }

    pub(super) fn spilled(&self) -> bool {
        self.partitions.is_some()
    }

    /// Make partition `index` resident; returns the rows read.
    pub(super) fn resident(&mut self, index: usize) -> Result<u64, Error> {
        let Some(partitions) = self.partitions.as_mut() else {
            return Ok(0);
        };
        if partitions.cached == Some(index) {
            return Ok(0);
        }
        let mut read = 0u64;
        let mut reader = partitions.files[index].reader()?;
        self.map.clear();
        self.bytes = 0;
        while let Some(batch) = reader.next_batch(&self.codec, REFILL_ROWS, usize::MAX)? {
            for mut row in batch {
                let key = row.remove(0);
                let key = key.as_i64()?.ok_or(Error::InvalidRow)?;
                self.bytes = self.bytes.saturating_add(row_bytes(&row) + size_of::<Vec<ScalarValue>>() + 24);
                self.map.entry(key).or_default().push(row);
                read += 1;
            }
        }
        partitions.cached = Some(index);
        self.peak = self.peak.max(self.bytes);
        Ok(read)
    }

    /// The rows with `key`, in the relation's order.
    pub(super) fn get(&mut self, key: i64) -> Result<&[Vec<ScalarValue>], Error> {
        if let Some(partitions) = &self.partitions {
            let index = partitions.spec.partition_of(hash(key));
            self.resident(index)?;
        }
        Ok(self.map.get(&key).map_or(&[], Vec::as_slice))
    }

    pub(super) fn stats(&self) -> HashedSet {
        HashedSet {
            rows: self.rows as u64,
            partitions: self.partitions.as_ref().map_or(0, |p| p.spec.count()),
            memory_bytes: self.peak,
            disk_bytes: self.disk,
            spill: self.stats,
        }
    }
}
