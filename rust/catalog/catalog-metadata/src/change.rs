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

//! Definitions used to create catalog objects.

use crate::column_history::ColumnDefinition;
use crate::fulltext::{AuxiliaryKind, HIDDEN_PRIMARY_KEY, ParserSettings, encode_source_columns};

pub const FIRST_USER_COLUMN_ID: i64 = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ObjectId(pub u64);

pub struct RelationDefinition {
    pub database_id: u64,
    pub user_id: u64,
    pub name: Vec<u8>,
    pub source_sql: Vec<u8>,
    pub kind: RelationKind,
    pub columns: Vec<ColumnDefinition>,
}

pub enum RelationKind {
    Table,
    Index { base: ObjectId, definition: IndexDefinition },
}

#[derive(Clone)]
pub enum IndexDefinition {
    Ordinary,
    Inverted { columns: Vec<u64>, parser: ParserSettings },
    DocumentWord(ParserSettings),
    RowkeyDocument,
    DocumentRowkey,
}

impl RelationDefinition {
    pub fn base(&self) -> Option<ObjectId> {
        match &self.kind {
            RelationKind::Table => None,
            RelationKind::Index { base, .. } => Some(*base),
        }
    }

    pub fn table_mode(&self) -> i32 {
        if self.base().is_none() && self.columns.iter().any(|column| {
            column.storage.id == HIDDEN_PRIMARY_KEY && column.key_position == 1
        }) {
            // Persisted TPKM_TABLET_SEQ_PK and TOM_TABLE_WITHOUT_PK.
            (2 << 8) | (1 << 16)
        } else {
            0
        }
    }

    pub fn rowkey_columns(&self) -> i64 {
        self.columns.iter().filter(|column| column.key_position != 0).count() as i64
    }

    pub fn index_columns(&self) -> i64 {
        match &self.kind {
            RelationKind::Table => 0,
            RelationKind::Index { definition: IndexDefinition::Ordinary | IndexDefinition::DocumentRowkey, .. } => 1,
            RelationKind::Index { .. } => self.rowkey_columns(),
        }
    }

    pub fn index_type(&self) -> i64 {
        let RelationKind::Index { definition, .. } = &self.kind else { return 0 };
        match definition {
            IndexDefinition::Ordinary => 1,
            IndexDefinition::Inverted { .. } => AuxiliaryKind::Inverted as i64,
            IndexDefinition::DocumentWord(_) => AuxiliaryKind::DocumentWord as i64,
            IndexDefinition::RowkeyDocument => AuxiliaryKind::RowkeyDocument as i64,
            IndexDefinition::DocumentRowkey => AuxiliaryKind::DocumentRowkey as i64,
        }
    }

    pub fn parser(&self) -> Option<&ParserSettings> {
        match &self.kind {
            RelationKind::Index { definition: IndexDefinition::Inverted { parser, .. } | IndexDefinition::DocumentWord(parser), .. } => Some(parser),
            _ => None,
        }
    }

    pub fn index_parameters(&self) -> Vec<u8> {
        match &self.kind {
            RelationKind::Index { definition: IndexDefinition::Inverted { columns, .. }, .. } =>
                encode_source_columns(columns),
            _ => Vec::new(),
        }
    }
}

/// Resolved identity and persisted locator of an existing relation.
pub struct RelationRemoval {
    pub id: ObjectId,
    pub database: u64,
    pub base: Option<ObjectId>,
    pub name: Vec<u8>,
    pub tablet: u64,
}

pub struct DatabaseDefinition<'a> {
    pub name: &'a [u8],
    pub source_sql: &'a [u8],
}
