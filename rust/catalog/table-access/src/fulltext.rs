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


//! Resolve local full-text indexes and their auxiliary layouts in one catalog snapshot.

use catalog_metadata::column_history::{ColumnDefinition, ColumnKind};
use catalog_metadata::fulltext::{
    AuxiliaryKind, DOC_LENGTH_PREFIX, DOCUMENT_ID_FLAG, Definition, DocumentId, HIDDEN_PRIMARY_KEY,
    IndexTable, PostingColumns, WORD_COUNT_PREFIX, WORD_SEGMENT_FLAG, decode_source_columns, document_word_name,
};

use crate::columns::{self, ColumnHistoryError};
use crate::tables::{self, AuxiliaryTableKind};
use crate::{Error, ReadStatement, Result};

const AVAILABLE: i64 = 2;
const INVISIBLE: i64 = 1;
const INDEX_DELETING: i64 = 1 << 4;

struct Auxiliary {
    kind: AuxiliaryKind,
    table: IndexTable,
    name: Vec<u8>,
    parser_name: Vec<u8>,
    parser_properties: Vec<u8>,
    source: Option<Vec<u64>>,
}

/// The base and every physical index layout are resolved at the same schema cutoff.
pub fn definitions(
    statement: &ReadStatement<'_>,
    owner: u64,
    owner_version: i64,
    cutoff: i64,
) -> Result<Vec<Definition>> {
    let mut base_tablet = None;
    tables::visit_definitions(statement, cutoff, Some(&[owner]), |base| {
        if !base.is_user_table() || base.is_user_hidden() || base.is_recycled()
            || base.version != owner_version
        {
            return Err(Error::TableNotExist);
        }
        // Local partitioned layouts require tablet routing before they can be scanned.
        base_tablet = Some((!base.is_partitioned()).then_some(base.tablet));
        Ok(())
    })?;
    let Some(base_tablet) = base_tablet.ok_or(Error::TableNotExist)? else {
        return Ok(Vec::new());
    };
    let mut auxiliaries = Vec::new();
    for candidate in tables::auxiliary_tables(statement, owner, cutoff)? {
        if !matches!(candidate.kind, AuxiliaryTableKind::Index) {
            continue;
        }
        if let Some(kind) = AuxiliaryKind::from_catalog_id(candidate.index_type) {
            if let Some(table) = read_auxiliary(statement, owner, cutoff, candidate.id, kind)? {
                auxiliaries.push(table);
            }
        }
    }
    if !auxiliaries.iter().any(|entry| entry.kind == AuxiliaryKind::Inverted) {
        return Ok(Vec::new());
    }
    if base_tablet == 0 {
        return Err(Error::InvalidData);
    }
    let base_columns = read_columns(statement, owner, owner_version)?;
    assemble(base_tablet, &base_columns, &auxiliaries, |table| {
        read_columns(statement, table.id, table.version)
    })
}

fn read_auxiliary(
    statement: &ReadStatement<'_>,
    owner: u64,
    cutoff: i64,
    id: u64,
    kind: AuxiliaryKind,
) -> Result<Option<Auxiliary>> {
    const FIELDS: &[&str] = &[
        "table_id", "schema_version", "is_deleted", "data_table_id", "tablet_id",
        "part_level", "table_name", "parser_name", "parser_properties", "index_status",
        "index_attributes_set", "database_id", "index_params",
    ];
    let key = i64::try_from(id).map_err(|_| Error::InvalidData)?;
    tables::find_table_revision(statement, key, cutoff, FIELDS, |row| {
        let required = |slot| row.integer(slot)?.ok_or(Error::NullValue);
        if required(2)? != 0 || required(3)? as u64 != owner || required(5)? != 0
            || required(11)? == 201_004 // recycle bin
        {
            return Ok(None);
        }
        let status = required(9)?;
        let writable = (1..=3).contains(&status);
        if !writable {
            return Ok(None);
        }
        let attributes = row.integer(10)?.unwrap_or_default();
        let readable = status == AVAILABLE && attributes & (INVISIBLE | INDEX_DELETING) == 0;
        let version = required(1)?;
        let tablet = required(4)?;
        if version <= 0 || tablet <= 0 {
            return Err(Error::InvalidData);
        }
        let catalog_name = row.bytes(6)?.ok_or(Error::NullValue)?;
        let name = tables::index_name(catalog_name).ok_or(Error::InvalidData)?;
        let parameters = row.bytes(12)?.unwrap_or_default();
        let source = if kind == AuxiliaryKind::Inverted && !parameters.is_empty() {
            Some(decode_source_columns(parameters).ok_or(Error::InvalidData)?)
        } else {
            None
        };
        Ok(Some(Auxiliary {
            kind,
            table: IndexTable { id, version, tablet: tablet as u64, readable, writable },
            name: name.to_vec(),
            parser_name: row.bytes(7)?.unwrap_or_default().to_vec(),
            parser_properties: row.bytes(8)?.unwrap_or_default().to_vec(),
            source,
        }))
    }).map(Option::flatten)
}

fn read_columns(statement: &ReadStatement<'_>, table: u64, version: i64) -> Result<Vec<ColumnDefinition>> {
    columns::columns_at(statement, table, version).map_err(|error| match error {
        ColumnHistoryError::Storage(error) => error,
        ColumnHistoryError::InvalidRevision | ColumnHistoryError::Missing => Error::InvalidData,
    })
}

fn rowkey(columns: &[ColumnDefinition]) -> Result<Vec<u64>> {
    let mut key = columns.iter().filter(|column| column.key_position != 0).collect::<Vec<_>>();
    key.sort_by_key(|column| column.key_position);
    if key.is_empty() || key.iter().zip(1..).any(|(column, slot)| column.key_position != slot) {
        return Err(Error::InvalidData);
    }
    Ok(key.iter().map(|column| column.storage.id).collect())
}

fn unique(
    items: &[Auxiliary],
    mut matches: impl FnMut(&Auxiliary) -> bool,
) -> Result<Option<&Auxiliary>> {
    let mut matching = items.iter().filter(|item| matches(item));
    let first = matching.next();
    if matching.next().is_some() {
        return Err(Error::InvalidData);
    }
    Ok(first)
}

fn assemble(
    base_tablet: u64,
    base_columns: &[ColumnDefinition],
    auxiliaries: &[Auxiliary],
    mut columns: impl FnMut(IndexTable) -> Result<Vec<ColumnDefinition>>,
) -> Result<Vec<Definition>> {
    let base_key = rowkey(base_columns)?;
    let mut definitions = Vec::new();
    let mut maps = None;
    for entry in auxiliaries.iter().filter(|item| item.kind == AuxiliaryKind::Inverted) {
        let doc_word_name = document_word_name(&entry.name);
        let doc_word = unique(auxiliaries, |item| {
            item.kind == AuxiliaryKind::DocumentWord && item.name == doc_word_name
        })?.ok_or(Error::InvalidData)?;
        let columns_for_index = columns(entry.table)?;
        let (postings, collation, doc_representation) = posting_columns(&columns_for_index, false)?;
        let reverse = posting_columns(&columns(doc_word.table)?, true)?;
        if reverse != (postings, collation, doc_representation) {
            return Err(Error::InvalidData);
        }
        let source = match &entry.source {
            Some(source) => {
                if source.iter().any(|&id| !base_columns.iter().any(|column| column.storage.id == id
                    && !column.storage.hidden && column.storage.collation_id == i64::from(collation)))
                {
                    return Err(Error::InvalidData);
                }
                source.clone()
            }
            None => source_columns(base_columns, postings.word, collation)?,
        };
        let document_id = match (postings.document, doc_representation) {
            (HIDDEN_PRIMARY_KEY, ColumnKind::Unsigned64) if base_key == [HIDDEN_PRIMARY_KEY] => {
                DocumentId::HiddenPrimaryKey
            }
            (document_column, ColumnKind::Varbinary) => {
                if maps.is_none() {
                    let rowkey_to_doc = unique(auxiliaries, |item| item.kind == AuxiliaryKind::RowkeyDocument)?
                        .ok_or(Error::InvalidData)?.table;
                    let doc_to_rowkey = unique(auxiliaries, |item| item.kind == AuxiliaryKind::DocumentRowkey)?
                        .ok_or(Error::InvalidData)?.table;
                    let forward = columns(rowkey_to_doc)?;
                    let reverse = columns(doc_to_rowkey)?;
                    if rowkey(&forward)? != base_key
                        || rowkey(&reverse)? != [document_column]
                        || !forward.iter().any(|column| column.storage.id == document_column
                            && column.data_type == ColumnKind::Varbinary && column.key_position == 0)
                        || !base_key.iter().all(|id| reverse.iter().any(|column| {
                            column.storage.id == *id && column.key_position == 0
                        }))
                    {
                        return Err(Error::InvalidData);
                    }
                    maps = Some((document_column, DocumentId::TabletSequence { rowkey_to_doc, doc_to_rowkey }));
                }
                let (mapped_column, document_id) = maps.ok_or(Error::InvalidData)?;
                if mapped_column != document_column {
                    return Err(Error::InvalidData);
                }
                document_id
            }
            _ => return Err(Error::InvalidData),
        };
        definitions.push(Definition {
            index: entry.table,
            doc_word: doc_word.table,
            base_tablet,
            base_key: base_key.clone(),
            name: entry.name.clone(),
            columns: source,
            parser_name: entry.parser_name.clone(),
            parser_properties: entry.parser_properties.clone(),
            collation,
            postings,
            document_id,
        });
    }
    Ok(definitions)
}

fn posting_columns(
    columns: &[ColumnDefinition],
    reverse: bool,
) -> Result<(PostingColumns, u16, ColumnKind)> {
    if columns.len() != 4 {
        return Err(Error::InvalidData);
    }
    let word_position = if reverse { 2 } else { 1 };
    let document_position = if reverse { 1 } else { 2 };
    let mut word = None;
    let mut document = None;
    let mut frequency = None;
    let mut length = None;
    for column in columns {
        let id = column.storage.id;
        match column.key_position {
            pos if pos == word_position && column.storage.flags & WORD_SEGMENT_FLAG != 0 => {
                word = Some((id, u16::try_from(column.storage.collation_id).map_err(|_| Error::InvalidData)?));
            }
            pos if pos == document_position && (id == HIDDEN_PRIMARY_KEY
                || column.storage.flags & DOCUMENT_ID_FLAG != 0) => {
                document = Some((id, column.data_type));
            }
            // Word count and document length flags are above the stored flag mask.
            0 if column.data_type == ColumnKind::Unsigned64 && column.name.starts_with(WORD_COUNT_PREFIX) => {
                frequency = Some(id);
            }
            0 if column.data_type == ColumnKind::Unsigned64 && column.name.starts_with(DOC_LENGTH_PREFIX) => {
                length = Some(id);
            }
            _ => return Err(Error::InvalidData),
        }
    }
    let (word, collation) = word.ok_or(Error::InvalidData)?;
    let (document, encoding) = document.ok_or(Error::InvalidData)?;
    Ok((PostingColumns {
        document,
        word,
        frequency: frequency.ok_or(Error::InvalidData)?,
        length: length.ok_or(Error::InvalidData)?,
    }, collation, encoding))
}

fn source_columns(base: &[ColumnDefinition], word: u64, collation: u16) -> Result<Vec<u64>> {
    let generated = base.iter().find(|column| column.storage.id == word
        && column.storage.hidden && column.storage.flags & WORD_SEGMENT_FLAG != 0)
        .ok_or(Error::InvalidData)?;
    let names = parse_word_segment(&generated.storage.current_default).ok_or(Error::InvalidData)?;
    let mut ids = Vec::with_capacity(names.len());
    for name in names {
        let source = base.iter().find(|column| !column.storage.hidden && column.name == name
            && column.storage.collation_id == i64::from(collation))
            .ok_or(Error::InvalidData)?.storage.id;
        if ids.contains(&source) {
            return Err(Error::InvalidData);
        }
        ids.push(source);
    }
    Ok(ids)
}

// The catalog stores this generated expression as plain text in cur_default_value_v2.
// Quoted identifiers may contain commas or escaped backticks.
fn parse_word_segment(expression: &[u8]) -> Option<Vec<Vec<u8>>> {
    const PREFIX: &[u8] = b"WORD_SEGMENT(";
    let expression = expression.trim_ascii();
    let (prefix, arguments) = expression.split_at_checked(PREFIX.len())?;
    if !prefix.eq_ignore_ascii_case(PREFIX) {
        return None;
    }
    let mut rest = arguments.strip_suffix(b")")?;
    let mut columns = Vec::new();
    loop {
        rest = rest.trim_ascii_start().strip_prefix(b"`")?;
        let mut column = Vec::new();
        loop {
            let (first, tail) = rest.split_first()?;
            rest = tail;
            if *first != b'`' {
                column.push(*first);
            } else if let Some(tail) = rest.strip_prefix(b"`") {
                column.push(*first);
                rest = tail;
            } else {
                break;
            }
        }
        if column.is_empty() {
            return None;
        }
        columns.push(column);
        rest = rest.trim_ascii_start();
        if rest.is_empty() {
            return Some(columns);
        }
        rest = rest.strip_prefix(b",")?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn column(id: u64, name: &[u8], kind: ColumnKind, key: i64) -> ColumnDefinition {
        ColumnDefinition::for_create(id as i64, name.to_vec(), kind, 16, key, false)
    }

    fn source_word(id: u64, expression: &[u8]) -> ColumnDefinition {
        let mut word = column(id, b"__word_segment_20_1", ColumnKind::Utf8mb4, 0);
        word.storage.flags = WORD_SEGMENT_FLAG | 1;
        word.storage.hidden = true;
        word.storage.current_default = expression.to_vec();
        word
    }

    fn postings(
        word: &ColumnDefinition,
        document: &ColumnDefinition,
        reverse: bool,
    ) -> Vec<ColumnDefinition> {
        let positions = if reverse { (2, 1) } else { (1, 2) };
        let mut word = word.clone();
        word.key_position = positions.0;
        let mut document = document.clone();
        document.key_position = positions.1;
        let mut frequency = column(word.storage.id + 1, b"__word_count_21_1", ColumnKind::Unsigned64, 0);
        frequency.storage.collation_id = 45;
        let mut length = column(word.storage.id + 2, b"__doc_length_22_1", ColumnKind::Unsigned64, 0);
        length.storage.collation_id = 45;
        vec![document, word, frequency, length]
    }

    fn auxiliary(id: u64, kind: AuxiliaryKind, name: &[u8]) -> Auxiliary {
        Auxiliary {
            kind,
            table: IndexTable { id, version: 100 + id as i64, tablet: 500 + id, readable: true, writable: true },
            name: name.to_vec(),
            parser_name: Vec::new(),
            parser_properties: Vec::new(),
            source: None,
        }
    }

    #[test]
    fn hidden_key_indexes_pair_by_name_even_when_they_share_posting_columns() {
        let key = column(HIDDEN_PRIMARY_KEY, b"__pk_increment", ColumnKind::Unsigned64, 1);
        let body = column(16, b"body", ColumnKind::Utf8mb4, 0);
        let word = source_word(20, b"WORD_SEGMENT(`body`)");
        let mut first = auxiliary(100, AuxiliaryKind::Inverted, b"by_space");
        first.parser_name = b"space".to_vec();
        let mut second = auxiliary(101, AuxiliaryKind::Inverted, b"by_ngram");
        second.table.readable = false;
        second.parser_name = b"ngram".to_vec();
        second.parser_properties = br#"{"ngram_token_size":3}"#.to_vec();
        let auxiliaries = [
            auxiliary(102, AuxiliaryKind::DocumentWord, b"by_ngram_fts_doc_word"),
            first,
            auxiliary(103, AuxiliaryKind::DocumentWord, b"by_space_fts_doc_word"),
            second,
        ];
        let read = |table: IndexTable| Ok(postings(&word, &key, table.id >= 102));
        let indexes = assemble(600, &[key.clone(), body, word.clone()], &auxiliaries, read).unwrap();
        assert_eq!(indexes.iter().map(|index| (index.index.id, index.doc_word.id)).collect::<Vec<_>>(),
            [(100, 103), (101, 102)]);
        assert_eq!(indexes[0].columns, [16]);
        assert_eq!(indexes[0].document_id, DocumentId::HiddenPrimaryKey);
        assert_eq!(indexes[0].postings, PostingColumns { document: 1, word: 20, frequency: 21, length: 22 });
        assert_eq!(indexes[0].collation, 45);
        assert!(indexes[0].readable());
        assert!(!indexes[1].readable());
        assert!(indexes[1].writable());
        assert_eq!(indexes[1].parser_properties, br#"{"ngram_token_size":3}"#);
    }

    #[test]
    fn explicit_key_indexes_resolve_the_shared_maps_and_preserve_source_order() {
        let key = column(16, b"id", ColumnKind::Signed(sql_types::IntegerWidth::Bits32), 1);
        let title = column(17, b"title", ColumnKind::Utf8mb4, 0);
        let body = column(18, b"body,x", ColumnKind::Utf8mb4, 0);
        let word = source_word(21, b"WORD_SEGMENT(`body,x`, `title`)");
        let mut document = column(20, b"__doc_id", ColumnKind::Varbinary, 0);
        document.storage.flags = DOCUMENT_ID_FLAG;
        let forward = auxiliary(100, AuxiliaryKind::RowkeyDocument, b"rowkey_doc");
        let reverse = auxiliary(101, AuxiliaryKind::DocumentRowkey, b"doc_rowkey");
        let expected = DocumentId::TabletSequence { rowkey_to_doc: forward.table, doc_to_rowkey: reverse.table };
        let mut reverse_key = key.clone();
        reverse_key.key_position = 0;
        let mut reverse_document = document.clone();
        reverse_document.key_position = 1;
        let read = |table: IndexTable| Ok(match table.id {
            100 => vec![key.clone(), document.clone()],
            101 => vec![reverse_key.clone(), reverse_document.clone()],
            _ => postings(&word, &document, table.id == 103),
        });
        let index = auxiliary(102, AuxiliaryKind::Inverted, b"combined");
        let doc_word = auxiliary(103, AuxiliaryKind::DocumentWord, b"combined_fts_doc_word");
        let base = [key.clone(), title, body, word.clone()];
        let indexes = assemble(600, &base, &[forward, reverse, index, doc_word], read).unwrap();
        assert_eq!(indexes[0].document_id, expected);
        assert_eq!(indexes[0].base_key, [16]);
        assert_eq!(indexes[0].base_tablet, 600);
        assert_eq!(indexes[0].columns, [18, 17]);
        assert!(indexes[0].readable() && indexes[0].writable());
    }

    #[test]
    fn incomplete_posting_layout_cannot_be_bound() {
        let key = column(HIDDEN_PRIMARY_KEY, b"__pk_increment", ColumnKind::Unsigned64, 1);
        let body = column(16, b"body", ColumnKind::Utf8mb4, 0);
        let word = source_word(20, b"WORD_SEGMENT(`body`)");
        let forward = auxiliary(100, AuxiliaryKind::Inverted, b"search");
        let unrelated = auxiliary(101, AuxiliaryKind::DocumentWord, b"unrelated_fts_doc_word");
        assert_eq!(
            assemble(600, &[key, body, word], &[forward, unrelated], |_| unreachable!()),
            Err(Error::InvalidData)
        );
    }

    #[test]
    fn rust_source_definition_needs_only_user_columns_and_the_hidden_key_on_the_base() {
        let key = column(HIDDEN_PRIMARY_KEY, b"__pk_increment", ColumnKind::Unsigned64, 1);
        let body = column(16, b"body", ColumnKind::Utf8mb4, 0);
        let word = source_word(20, b"");
        let mut index = auxiliary(100, AuxiliaryKind::Inverted, b"search");
        let payload = catalog_metadata::fulltext::encode_source_columns(&[16]);
        index.source = decode_source_columns(&payload);
        let doc_word = auxiliary(101, AuxiliaryKind::DocumentWord, b"search_fts_doc_word");
        let read = |table: IndexTable| Ok(postings(&word, &key, table.id == 101));
        let indexes = assemble(600, &[key.clone(), body], &[index, doc_word], read).unwrap();
        assert_eq!(indexes[0].columns, [16]);
        assert_eq!(indexes[0].postings.word, 20);
        assert!(indexes[0].readable() && indexes[0].writable());
        assert!(decode_source_columns(b"fts:2:16").is_none());
        assert!(decode_source_columns(b"fts:1:16,16").is_none());
    }
}
