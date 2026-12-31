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

//! One transition relation per event and image, shared by all triggers
//! requesting it. Aliases are bound only while that function runs.
use crate::rows::CommonRows;
use catalog::{Relation, TriggerDescriptor, TriggerEvent};
use catalog_types::ColumnVisibility;
use std::sync::Arc;
use values::ScalarValue;

/// Rows moved between two images' buffers per batch.
const IMAGE_ROWS: usize = 64;

pub(crate) struct TransitionTables {
    images: Vec<Image>,
    // The statement's budget: where the images' rows spill, and past how
    // many bytes (`work_mem`).
    memory: executor::MemoryBudget,
}

/// Transition tables and AFTER events retain the same payloads. Keep the
/// charge alive until both consumers release the image, even when deferred.
#[derive(Clone, Default)]
pub(crate) struct Captured {
    pub old: Option<Arc<executor::Reservation>>,
    pub new: Option<Arc<executor::Reservation>>,
}

struct Image {
    charges: Vec<Arc<executor::Reservation>>,
    event: TriggerEvent,
    old: bool,
    slots: Vec<usize>,
    table: CommonRows,
}

impl TransitionTables {
    /// Tables whose rows spill past the budget's sort target into its store.
    pub(crate) fn new(memory: &executor::MemoryBudget) -> Self {
        Self { images: Vec::new(), memory: memory.clone() }
    }

    fn target(&self) -> usize {
        self.memory.sort_target().unwrap_or(usize::MAX)
    }

    fn buffer(&self, columns: &[crate::SelectColumn]) -> Arc<executor::SpillBuffer> {
        Arc::new(executor::SpillBuffer::new(
            crate::rows::CommonRows::layout(columns),
            self.target(),
            &self.memory,
        ))
    }

    /// A command can have several writers for one target, including a
    /// writable CTE that modifies the same relation as its consumer. The
    /// rows move batch by batch, so a table already on disk stays there.
    pub(super) fn append(&mut self, part: Self) -> error::Result<()> {
        if self.images.is_empty() {
            *self = part;
            return Ok(());
        }
        let target = self.target();
        for image in part.images {
            if let Some(current) = self
                .images
                .iter_mut()
                .find(|i| i.event == image.event && i.old == image.old)
            {
                current.charges.extend(image.charges);
                if Arc::strong_count(&current.table.rows) > 1 {
                    // Copy on write, as the `Vec` did: a table a trigger is
                    // reading is not appended to in place.
                    let merged = executor::SpillBuffer::new(
                        current.table.rows.layout().clone(),
                        target,
                        &self.memory,
                    );
                    Self::drain(&current.table.rows, &merged)?;
                    current.table.rows = Arc::new(merged);
                }
                Self::drain(&image.table.rows, &current.table.rows)?;
            } else {
                self.images.push(image);
            }
        }
        Ok(())
    }

    /// Append every row of `from` to `into`, in order.
    fn drain(from: &executor::SpillBuffer, into: &executor::SpillBuffer) -> error::Result<()> {
        let mut cursor = from.cursor();
        while let Some(batch) = cursor.next_batch(IMAGE_ROWS).map_err(error::Error::from)? {
            into.push_batch(batch).map_err(error::Error::from)?;
        }
        Ok(())
    }

    pub(super) fn take_event(&mut self, event: TriggerEvent) -> Self {
        let images = self.images.extract_if(.., |i| i.event == event).collect();
        Self { images, memory: self.memory.clone() }
    }

    /// Inherited relations may have different column order and hidden
    /// attributes. Only the named target's visible columns enter the table.
    pub(crate) fn bind(
        &mut self,
        root: &Relation,
        member: &Relation,
        event: TriggerEvent,
    ) -> error::Result<()> {
        for old in [true, false] {
            if !root.triggers().iter().any(|t| {
                t.fires_on(event)
                    && if old {
                        t.old_table.is_some()
                    } else {
                        t.new_table.is_some()
                    }
            }) {
                continue;
            }
            let visible = root
                .codec()
                .columns()
                .iter()
                .filter(|c| c.visibility == ColumnVisibility::Visible);
            let slots = member
                .inherited_slots(root)?
                .into_iter()
                .zip(root.codec().columns())
                .filter_map(|(slot, column)| {
                    (column.visibility == ColumnVisibility::Visible).then_some(slot)
                })
                .collect();
            if let Some(image) = self
                .images
                .iter_mut()
                .find(|i| i.event == event && i.old == old)
            {
                image.slots = slots;
                continue;
            }
            let columns: Vec<crate::SelectColumn> = visible
                .map(|c| crate::SelectColumn {
                    descriptor: c.column_type.clone(),
                    name: c.name.clone(),
                    original_name: c.name.clone(),
                    schema: Vec::new(),
                    table: Vec::new(),
                    original_table: Vec::new(),
                    procedure_labels: None,
                    primary_key: false,
                    computed: false,
                    display_length: None,
                })
                .collect();
            let rows = self.buffer(&columns);
            self.images.push(Image {
                charges: Vec::new(),
                event,
                old,
                slots,
                table: CommonRows {
                    implicit_suffix: None,
                    name: Vec::new(),
                    columns,
                    rows,
                },
            });
        }
        Ok(())
    }

    pub(crate) fn capture(
        &mut self,
        event: TriggerEvent,
        old: Option<&[ScalarValue]>,
        new: Option<&[ScalarValue]>,
    ) -> error::Result<Captured> {
        let mut captured = Captured::default();
        for image in self.images.iter_mut().filter(|i| i.event == event) {
            let input = (if image.old { old } else { new }).ok_or_else(sql_error::invalid_row)?;
            let row: Vec<ScalarValue> = image
                .slots
                .iter()
                .map(|&slot| input.get(slot).cloned().ok_or_else(sql_error::invalid_row))
                .collect::<error::Result<_>>()?;
            let mut charge = self.memory.reserve();
            charge.grow(std::mem::size_of_val(row.as_slice()))?;
            for value in &row {
                charge.grow(value.retained_payload_bytes())?;
            }
            charge.reserve_slot(&mut image.charges)?;
            let charge = Arc::new(charge);
            if image.old {
                captured.old = Some(charge.clone());
            } else {
                captured.new = Some(charge.clone());
            }
            image.charges.push(charge);
            // One image per written row: a single-row batch.
            image.table.rows.push_batch(vec![row])?;
        }
        Ok(captured)
    }

    pub(super) fn bindings(
        &self,
        event: TriggerEvent,
        trigger: &TriggerDescriptor,
    ) -> error::Result<Vec<CommonRows>> {
        let mut result = Vec::new();
        for (old, alias) in [(true, &trigger.old_table), (false, &trigger.new_table)] {
            let Some(name) = alias else { continue };
            let image = self
                .images
                .iter()
                .find(|i| i.event == event && i.old == old)
                .ok_or(catalog::Error::InvalidCatalog)?;
            result.push(CommonRows {
                implicit_suffix: None,
                name: name.as_bytes().to_vec(),
                columns: image.table.columns.clone(),
                rows: image.table.rows.clone(),
            });
        }
        Ok(result)
    }
}
