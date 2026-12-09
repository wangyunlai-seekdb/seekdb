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

//! Full-text index definitions at a published catalog revision.

// Persisted ObIndexType and ObColumnSchemaV2 values.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(i64)]
pub enum AuxiliaryKind {
    RowkeyDocument = 11,
    DocumentRowkey = 12,
    Inverted = 13,
    DocumentWord = 14,
}

impl AuxiliaryKind {
    pub fn from_catalog_id(value: i64) -> Option<Self> {
        match value {
            11 => Some(Self::RowkeyDocument),
            12 => Some(Self::DocumentRowkey),
            13 => Some(Self::Inverted),
            14 => Some(Self::DocumentWord),
            _ => None,
        }
    }
}

pub const HIDDEN_PRIMARY_KEY: u64 = 1;
pub const HIDDEN_PRIMARY_KEY_NAME: &[u8] = b"__pk_increment";
pub const ROWKEY_DOCUMENT_NAME: &[u8] = b"fts_rowkey_doc";
pub const DOCUMENT_ROWKEY_NAME: &[u8] = b"fts_doc_rowkey";
pub const DOCUMENT_ID_NAME: &[u8] = b"__doc_id";
pub const DOCUMENT_ID_FLAG: u64 = 1 << 22;
pub const WORD_SEGMENT_FLAG: u64 = 1 << 25;
pub const WORD_SEGMENT_PREFIX: &[u8] = b"__word_segment_";
pub const WORD_COUNT_PREFIX: &[u8] = b"__word_count_";
pub const DOC_LENGTH_PREFIX: &[u8] = b"__doc_length_";

pub fn document_word_name(index_name: &[u8]) -> Vec<u8> {
    [index_name, b"_fts_doc_word"].concat()
}

#[derive(Clone)]
pub struct ParserSettings {
    pub name: Vec<u8>,
    pub properties: Vec<u8>,
}

// This payload belongs to the inverted relation, so dropping that relation also
// drops the source binding. The parser retains its own catalog fields.
const SOURCE_COLUMNS_V1: &[u8] = b"fts:1:";

pub fn encode_source_columns(columns: &[u64]) -> Vec<u8> {
    let mut encoded = SOURCE_COLUMNS_V1.to_vec();
    for (position, id) in columns.iter().enumerate() {
        if position != 0 {
            encoded.push(b',');
        }
        encoded.extend_from_slice(id.to_string().as_bytes());
    }
    encoded
}

pub fn decode_source_columns(encoded: &[u8]) -> Option<Vec<u64>> {
    let columns = std::str::from_utf8(encoded.strip_prefix(SOURCE_COLUMNS_V1)?).ok()?;
    let mut output = Vec::new();
    for name in columns.split(',') {
        let id = name.parse::<u64>().ok()?;
        if id == 0 || output.contains(&id) {
            return None;
        }
        output.push(id);
    }
    Some(output)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IndexTable {
    pub id: u64,
    pub version: i64,
    pub tablet: u64,
    pub readable: bool,
    pub writable: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DocumentId {
    HiddenPrimaryKey,
    TabletSequence {
        rowkey_to_doc: IndexTable,
        doc_to_rowkey: IndexTable,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PostingColumns {
    pub document: u64,
    pub word: u64,
    pub frequency: u64,
    pub length: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Definition {
    pub index: IndexTable,
    pub doc_word: IndexTable,
    pub base_tablet: u64,
    pub base_key: Vec<u64>,
    pub name: Vec<u8>,
    pub columns: Vec<u64>,
    pub parser_name: Vec<u8>,
    pub parser_properties: Vec<u8>,
    pub collation: u16,
    pub postings: PostingColumns,
    pub document_id: DocumentId,
}

impl Definition {
    pub fn readable(&self) -> bool {
        self.index.readable && match self.document_id {
            DocumentId::HiddenPrimaryKey => true,
            DocumentId::TabletSequence { doc_to_rowkey, .. } => doc_to_rowkey.readable,
        }
    }

    pub fn writable(&self) -> bool {
        self.index.writable && self.doc_word.writable && match self.document_id {
            DocumentId::HiddenPrimaryKey => true,
            DocumentId::TabletSequence { rowkey_to_doc, doc_to_rowkey } => {
                rowkey_to_doc.writable && doc_to_rowkey.writable
            }
        }
    }
}
