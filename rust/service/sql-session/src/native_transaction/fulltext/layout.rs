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


//! Physical layouts and snapshots shared by full-text index reads.

use catalog_metadata::fulltext::IndexTable;
use cxx::UniquePtr;
use row_data::{RowLayout, Value};
use table_access::point_adapter;
use table_scan::{IndexKey, Scan, ScanRequest};
use transactions::SavepointStatement;

use crate::native_bridge::ffi::{write_native_row, NativeColumnDefinition, NativeMutation, NativeRowLayout,
    NativeRowWrite, NativeScanRow};
use crate::native_catalog::{storage_column, Catalog, Table};
use super::super::{check_code, storage::{self, RowRef}, write_cell, ExecutionError, INVALID_PHYSICAL_ROW};

pub(super) struct Relation {
    id: u64,
    tablet: u64,
    version: i64,
    catalog_version: i64,
    physical: NativeRowLayout,
    logical: RowLayout,
}

impl Relation {
    pub(super) fn base(catalog: &Catalog<'_>, table: &Table, tablet: u64)
        -> Result<Self, ExecutionError>
    {
        let columns = catalog.stored_columns(table).map_err(ExecutionError::Catalog)?;
        Self::new(table.id(), tablet, table.version(), table.catalog_version(), columns)
    }

    pub(super) fn index(catalog: &Catalog<'_>, version: i64, table: &IndexTable)
        -> Result<Self, ExecutionError>
    {
        let columns = catalog.columns_at(table.id, table.version).map_err(ExecutionError::Catalog)?;
        Self::new(table.id, table.tablet, table.version, version, columns)
    }

    fn new(
        id: u64, tablet: u64, version: i64, catalog_version: i64,
        mut columns: Vec<NativeColumnDefinition>,
    ) -> Result<Self, ExecutionError> {
        columns.sort_by_key(|column| (column.key_position == 0, column.key_position, column.id));
        let key_columns = columns.iter().take_while(|column| column.key_position != 0).count();
        if key_columns == 0 || columns[..key_columns].iter().enumerate().any(|(slot, column)| {
            column.key_position != slot as i64 + 1 || column.storage.descending
        }) {
            return Err(INVALID_PHYSICAL_ROW);
        }
        let physical = NativeRowLayout {
            columns: columns.iter().map(storage_column).collect(),
            key_columns: u32::try_from(key_columns).map_err(|_| INVALID_PHYSICAL_ROW)?,
        };
        let logical = storage::logical_layout(&physical.columns).ok_or(INVALID_PHYSICAL_ROW)?;
        Ok(Self { id, tablet, version, catalog_version, physical, logical })
    }

    pub(super) fn key_columns(&self) -> u32 {
        self.physical.key_columns
    }

    pub(super) fn id(&self) -> u64 {
        self.id
    }

    pub(super) fn column_count(&self) -> usize {
        self.physical.columns.len()
    }

    pub(super) fn slot(&self, id: u64) -> Result<usize, ExecutionError> {
        self.physical.columns.iter().position(|column| column.id == id).ok_or(INVALID_PHYSICAL_ROW)
    }

    pub(super) fn scan(
        &self, statement: &mut SavepointStatement<'_>, scan: Scan<'_>,
    ) -> Result<UniquePtr<NativeScanRow>, ExecutionError> {
        let request = ScanRequest {
            table_id: self.id, tablet_id: self.tablet, catalog_version: self.catalog_version,
            table_version: self.version, scan,
        };
        let mut code = 0;
        let cursor = storage::open_scan(statement, &request, &self.physical, &mut code);
        check_code(code)?;
        if cursor.is_null() {
            return Err(ExecutionError::InvalidHandle);
        }
        Ok(cursor)
    }

    pub(super) fn row<'row>(&'row self, cursor: &'row UniquePtr<NativeScanRow>)
        -> Result<RowRef<'row>, ExecutionError>
    {
        let raw = cursor.as_ref().ok_or(ExecutionError::InvalidHandle)?;
        Ok(RowRef::new(raw, &self.physical, &self.logical))
    }

    pub(super) fn lookup<T>(
        &self, statement: &mut SavepointStatement<'_>, key: IndexKey<'_>,
        visit: impl FnOnce(RowRef<'_>) -> Result<T, ExecutionError>,
    ) -> Result<Option<T>, ExecutionError> {
        let mut cursor = self.scan(statement, Scan::Key(&[key]))?;
        let mut found = false;
        check_code(cursor.pin_mut().advance(&mut found))?;
        if found {
            visit(self.row(&cursor)?).map(Some)
        } else {
            Ok(None)
        }
    }

    pub(super) fn change(
        &self, statement: &mut SavepointStatement<'_>, mutation: NativeMutation,
        before: &[&Value], after: &[&Value], updated_columns: &[u64],
    ) -> Result<(), ExecutionError> {
        let before = before.iter().map(|value| write_cell(value)).collect::<Result<Vec<_>, _>>()?;
        let after = after.iter().map(|value| write_cell(value)).collect::<Result<Vec<_>, _>>()?;
        let request = NativeRowWrite {
            table_id: self.id, tablet_id: self.tablet, catalog_version: self.catalog_version,
            table_version: self.version, local_index: true, creating_index: false, mutation,
            before: &before, after: &after, updated_columns,
        };
        check_code(write_native_row(point_adapter::statement(statement), &request, &self.physical))
    }
}
