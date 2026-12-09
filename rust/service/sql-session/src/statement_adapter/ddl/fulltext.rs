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


//! Plan the physical auxiliary layouts for inline full-text indexes.

use catalog_metadata::{
    change::IndexDefinition,
    column_history::{ColumnDefinition, ColumnKind},
    fulltext::{
        DOC_LENGTH_PREFIX, DOCUMENT_ID_FLAG, DOCUMENT_ID_NAME, DOCUMENT_ROWKEY_NAME, HIDDEN_PRIMARY_KEY,
        ROWKEY_DOCUMENT_NAME, WORD_COUNT_PREFIX, WORD_SEGMENT_FLAG, WORD_SEGMENT_PREFIX,
        document_word_name,
    },
};
use sql_engine::{InlineIndex, InlineIndexKind};

use super::{StatementError, index_column};

// OB_MAX_USER_ROW_KEY_LENGTH caps the stored word column.
const MAX_WORD_COLUMN_SIZE: u32 = 16 * 1024;

/// The table's identity is allocated when the publisher stages these auxiliary relations.
pub(super) struct Auxiliary {
    pub name: Vec<u8>,
    pub definition: IndexDefinition,
    pub columns: Vec<ColumnDefinition>,
}

pub(super) fn plan(
    base: &[ColumnDefinition],
    indexes: Vec<InlineIndex>,
) -> Result<Vec<Auxiliary>, StatementError> {
    if indexes.is_empty() {
        return Ok(Vec::new());
    }
    let primary = base.iter().find(|column| column.key_position == 1)
        .ok_or(StatementError::Unsupported)?;
    let fulltext = indexes.iter().any(|index| matches!(index.kind, InlineIndexKind::Fulltext(_)));
    let mut next = base.iter().map(|column| column.id).max().and_then(|id| id.checked_add(1))
        .ok_or(StatementError::InvalidArgument)?;
    let mut auxiliaries = Vec::new();
    let document = if fulltext && primary.storage.id != HIDDEN_PRIMARY_KEY {
        let mut id = ColumnDefinition::for_create(
            allocate_column(&mut next)?, DOCUMENT_ID_NAME.to_vec(), ColumnKind::Varbinary, 16, 0, false,
        );
        id.storage.flags = DOCUMENT_ID_FLAG;
        let key = physical_column(&id, 1);
        let value = physical_column(&id, 0);
        auxiliaries.push(Auxiliary {
            name: ROWKEY_DOCUMENT_NAME.to_vec(),
            definition: IndexDefinition::RowkeyDocument,
            columns: vec![physical_column(primary, 1), value],
        });
        auxiliaries.push(Auxiliary {
            name: DOCUMENT_ROWKEY_NAME.to_vec(),
            definition: IndexDefinition::DocumentRowkey,
            columns: vec![key, physical_column(primary, 0)],
        });
        id
    } else {
        primary.clone()
    };
    for index in indexes {
        let source = base.get(index.slot).ok_or(StatementError::UnknownColumn)?;
        match index.kind {
            InlineIndexKind::Ordinary => auxiliaries.push(Auxiliary {
                name: index.name,
                definition: IndexDefinition::Ordinary,
                columns: vec![index_column(source, 1), index_column(primary, 2)],
            }),
            InlineIndexKind::Fulltext(parser) => {
                let mut word = term_column(&mut next, WORD_SEGMENT_PREFIX, ColumnKind::Utf8mb4,
                    source.size.min(MAX_WORD_COLUMN_SIZE))?;
                word.storage.collation_id = source.storage.collation_id;
                word.storage.flags = WORD_SEGMENT_FLAG;
                let frequency = term_column(&mut next, WORD_COUNT_PREFIX, ColumnKind::Unsigned64, 0)?;
                let length = term_column(&mut next, DOC_LENGTH_PREFIX, ColumnKind::Unsigned64, 0)?;
                let reverse = document_word_name(&index.name);
                auxiliaries.push(Auxiliary {
                    name: index.name,
                    definition: IndexDefinition::Inverted {
                        columns: vec![source.storage.id], parser: parser.clone(),
                    },
                    columns: vec![
                        physical_column(&word, 1), physical_column(&document, 2),
                        physical_column(&frequency, 0), physical_column(&length, 0),
                    ],
                });
                auxiliaries.push(Auxiliary {
                    name: reverse,
                    definition: IndexDefinition::DocumentWord(parser),
                    columns: vec![
                        physical_column(&document, 1), physical_column(&word, 2),
                        physical_column(&frequency, 0), physical_column(&length, 0),
                    ],
                });
            }
        }
    }
    Ok(auxiliaries)
}

fn physical_column(source: &ColumnDefinition, position: i64) -> ColumnDefinition {
    let mut column = ColumnDefinition::for_create(source.id, source.name.clone(),
        source.data_type, source.size, position, false);
    column.storage.collation_id = source.storage.collation_id;
    column.storage.flags = source.storage.flags;
    column
}

fn term_column(
    next: &mut i64,
    prefix: &[u8],
    kind: ColumnKind,
    size: u32,
) -> Result<ColumnDefinition, StatementError> {
    let id = allocate_column(next)?;
    let name = [prefix, id.to_string().as_bytes(), b"_0"].concat();
    let mut column = ColumnDefinition::for_create(id, name, kind, size, 0, false);
    if matches!(kind, ColumnKind::Unsigned64) {
        column.storage.collation_id = 45;
    }
    Ok(column)
}

fn allocate_column(next: &mut i64) -> Result<i64, StatementError> {
    let id = *next;
    *next = id.checked_add(1).ok_or(StatementError::InvalidArgument)?;
    Ok(id)
}
