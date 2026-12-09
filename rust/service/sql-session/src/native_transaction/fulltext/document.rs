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

use fulltext::ranker::DocId;
use table_access::point_adapter;
use transactions::SavepointStatement;

use crate::native_bridge::ffi;
use super::super::{check_code, ExecutionError, INVALID_PHYSICAL_ROW};

/// Match the unsigned order of the physical hidden row key in the ranker.
pub(super) fn hidden_doc_id(key: u64) -> DocId {
    u128::from(key).to_be_bytes()
}

pub(super) fn hidden_row_key(id: DocId) -> Option<u64> {
    u64::try_from(u128::from_be_bytes(id)).ok()
}

pub(in crate::native_transaction) fn next_sequence(
    statement: &mut SavepointStatement<'_>, tablet: u64,
) -> Result<u64, ExecutionError> {
    let mut value = 0;
    check_code(ffi::next_tablet_sequence(point_adapter::statement(statement), tablet, &mut value))?;
    if value == 0 {
        return Err(INVALID_PHYSICAL_ROW);
    }
    Ok(value)
}

pub(super) fn allocate(
    statement: &mut SavepointStatement<'_>, tablet: u64,
) -> Result<DocId, ExecutionError> {
    Ok(tablet_sequence(tablet, next_sequence(statement, tablet)?))
}

fn tablet_sequence(tablet: u64, sequence: u64) -> DocId {
    // The storage format copies a native-endian pair of u64s into a binary VARCHAR.
    let mut key = [0; 16];
    key[..8].copy_from_slice(&tablet.to_ne_bytes());
    key[8..].copy_from_slice(&sequence.to_ne_bytes());
    key
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hidden_keys_keep_unsigned_order_and_round_trip() {
        let keys = [1, 255, 256, i64::MAX as u64, 1 << 63, u64::MAX];
        let ids = keys.map(hidden_doc_id);
        assert!(ids.is_sorted());
        assert_eq!(ids.map(hidden_row_key), keys.map(Some));
    }

    #[test]
    fn wider_document_id_cannot_be_used_to_look_up_an_unrelated_heap_row() {
        let mut id = hidden_doc_id(42);
        id[7] = 1;
        assert_eq!(hidden_row_key(id), None);
    }

    #[test]
    fn the_same_sequence_on_two_tablets_produces_distinct_document_ids() {
        let first = tablet_sequence(1001, 42);
        let second = tablet_sequence(1002, 42);
        assert_ne!(first, second);
        assert_eq!(&first[8..], &42_u64.to_ne_bytes());
        assert_eq!(&second[..8], &1002_u64.to_ne_bytes());
    }
}
