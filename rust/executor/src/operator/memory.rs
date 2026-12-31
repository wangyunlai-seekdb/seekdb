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

use std::mem::size_of;
use std::sync::Arc;

use values::ScalarValue;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MemoryLimit;

impl From<MemoryLimit> for error::Error {
    fn from(_: MemoryLimit) -> Self {
        sql_error::Diagnostic::error(sql_error::SqlState::OUT_OF_MEMORY, "out of memory").into()
    }
}

/// The memory account of one statement: the soft targets that tell sort and
/// hash operators when to spill, and the temporary-file quota. Like
/// PostgreSQL, a statement has no hard memory limit; `MemoryLimit` is only
/// reported when an allocation fails.
#[derive(Clone)]
pub struct MemoryBudget {
    pub(super) sort_target: Option<usize>,
    pub(super) hash_target: Option<usize>,
    pub(super) spill: Option<super::spill::SpillQuota>,
    pub(super) spill_store: Option<Arc<super::spill::SpillStore>>,
}

impl MemoryBudget {
    pub fn new(spill: Option<u64>) -> Self {
        let spill = spill.map(super::spill::SpillQuota::new);
        // TODO: resolve this directory through PostgreSQL-compatible
        // temp_tablespaces/default_tablespace once the executor can see the
        // tablespace catalog. Until then the OS temporary directory is used.
        let spill_store = spill
            .as_ref()
            .map(|_| Arc::new(super::spill::SpillStore::new(default_spill_dir())));
        Self {
            sort_target: None,
            hash_target: None,
            spill,
            spill_store,
        }
    }

    /// Place the statement's temporary files in `dir`. The store is only a
    /// path until the first partition is created.
    pub fn with_spill_dir(self, dir: std::path::PathBuf) -> Self {
        Self { spill_store: Some(Arc::new(super::spill::SpillStore::new(dir))), ..self }
    }

    /// Temporary files finished since the last call, as `(path, bytes)`,
    /// for PostgreSQL's `log_temp_files`.
    pub fn take_closed_temp_files(&self) -> Vec<(std::path::PathBuf, u64)> {
        self.spill_store
            .as_ref()
            .map(|store| store.take_closed_files())
            .unwrap_or_default()
    }

    /// Suspended portals share session accounting. A statement or parallel
    /// participant may further restrict the limits without resetting usage.
    pub fn for_execution(&self, control: crate::operator::ExecContext<'_>) -> Self {
        let mut budget = self.clone();
        budget.sort_target = control.sort_target;
        budget.hash_target = control.hash_target;
        if let Some(limit) = control.spill_limit() {
            budget.spill = Some(match budget.spill {
                Some(shared) => shared.capped(limit),
                None => super::spill::SpillQuota::new(limit),
            });
            // A quota without a store makes every spill path fail with
            // MemoryLimit. `MemoryBudget::default()` starts with neither, so
            // create the store lazily here as well.
            if budget.spill_store.is_none() {
                budget.spill_store = Some(Arc::new(super::spill::SpillStore::new(default_spill_dir())));
            }
        } else if budget.spill_store.is_some() {
            // A session store without a quota: the control did not carry a
            // limit, so the bytes are counted but never refused.
            budget.spill = Some(super::spill::SpillQuota::new(u64::MAX));
        }
        debug_assert_eq!(budget.spill.is_some(), budget.spill_store.is_some());
        budget
    }

    pub fn reserve(&self) -> Reservation {
        Reservation { budget: self.clone(), bytes: 0 }
    }

    /// The soft target of one sort or materialization, `work_mem`, once an
    /// execution context stated it; `None` for a session-level budget.
    pub fn sort_target(&self) -> Option<usize> {
        self.sort_target
    }

    /// The soft target of one hash structure, `work_mem` times
    /// `hash_mem_multiplier`; `None` for a session-level budget.
    pub fn hash_target(&self) -> Option<usize> {
        self.hash_target
    }
}

fn default_spill_dir() -> std::path::PathBuf {
    std::env::temp_dir().join("pgsql_tmp")
}

impl Default for MemoryBudget {
    fn default() -> Self {
        Self::new(None)
    }
}

/// A suspended operator can outlive the borrow that created its reservation.
/// The reservation owns its byte total; the budget's targets and quota are
/// shared with every other reservation of the statement.
pub struct Reservation {
    budget: MemoryBudget,
    bytes: usize,
}

impl Reservation {
    pub(super) fn bytes(&self) -> usize { self.bytes }

    pub(super) fn exceeds_sort_target(&self, additional: usize) -> bool {
        self.budget.sort_target.is_some_and(|limit| self.bytes.saturating_add(additional) > limit)
    }

    pub(super) fn sort_target(&self) -> Option<usize> {
        self.budget.sort_target
    }

    pub(super) fn exceeds_hash_target(&self, additional: usize) -> bool {
        self.budget
            .hash_target
            .is_some_and(|limit| self.bytes.saturating_add(additional) > limit)
    }

    pub fn reserve_slot<T>(&mut self, buffer: &mut Vec<T>) -> Result<(), MemoryLimit> {
        if buffer.len() == buffer.capacity() {
            let before = buffer.capacity();
            let extra = before.max(4);
            self.grow(extra.saturating_mul(size_of::<T>()))?;
            buffer.try_reserve_exact(extra).map_err(|_| MemoryLimit)?;
            self.grow((buffer.capacity() - before - extra).saturating_mul(size_of::<T>()))?;
        }
        Ok(())
    }

    pub fn grow(&mut self, bytes: usize) -> Result<(), MemoryLimit> {
        let total = self.bytes.checked_add(bytes).ok_or(MemoryLimit)?;
        self.resize(total);
        Ok(())
    }

    /// Set the charged total. The charge cannot fail: a reservation only
    /// accounts, the soft targets and the allocation decide what happens.
    pub(super) fn resize(&mut self, bytes: usize) {
        if bytes < self.bytes {
            self.release(self.bytes - bytes);
        }
        self.bytes = bytes;
    }

    pub(super) fn release(&mut self, bytes: usize) {
        if bytes != 0 {
            self.bytes -= bytes;
        }
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.release(self.bytes);
    }
}

pub(super) fn row_bytes(row: &Vec<ScalarValue>) -> usize {
    retained_bytes(row, row.capacity())
}

pub(super) fn retained_bytes(row: &[ScalarValue], capacity: usize) -> usize {
    row.iter().fold(
        capacity.saturating_mul(size_of::<ScalarValue>()),
        |bytes, value| bytes.saturating_add(value.retained_payload_bytes()),
    )
}
