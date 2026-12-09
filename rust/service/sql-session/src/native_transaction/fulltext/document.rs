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

/// Match the unsigned order of the physical hidden row key in the ranker.
pub(super) fn hidden_doc_id(key: u64) -> DocId {
    u128::from(key).to_be_bytes()
}

pub(super) fn hidden_row_key(id: DocId) -> Option<u64> {
    u64::try_from(u128::from_be_bytes(id)).ok()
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
}
