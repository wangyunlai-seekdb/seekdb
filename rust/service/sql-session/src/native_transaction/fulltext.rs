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

mod document;
mod layout;
mod maintenance;

pub(super) use document::next_sequence;
pub(super) use maintenance::Writes;

use catalog_metadata::fulltext::{Definition, DocumentId};
use cxx::UniquePtr;
use document::{hidden_doc_id, hidden_row_key};
use executor::FulltextSource;
use fulltext::bm25::{CorpusStats, DocumentCount};
use fulltext::ranker::{self, DocId, Posting, Source, Start};
use fulltext_analysis::{AnalysisError, AnalyzerConfig, Parser, Term};
use layout::Relation;
use physical_plan::FulltextSearch;
use row_data::{Row, Value, ValueRef};
use sql_types::TextCollation;
use table_scan::{IndexKey, KeyPart, KeyRange, Scan};

use crate::native_bridge::ffi::NativeScanRow;
use crate::native_catalog::{Access, CatalogError, Table};
use super::{check_code, ExecutionError, ReadStatement, INVALID_PHYSICAL_ROW};

struct PostingStream {
    term: Term,
    cursor: Option<UniquePtr<NativeScanRow>>,
}

pub(super) struct PostingSource<'read, 'statement, 'txn, 'session> {
    reader: &'read ReadStatement<'statement, 'txn, 'session>,
    index: Relation,
    base: Relation,
    doc_to_rowkey: Option<(Relation, usize)>,
    projection: Vec<usize>,
    frequency: usize,
    length: usize,
    streams: Vec<PostingStream>,
}

fn rank_source_error(error: ExecutionError) -> ranker::Error {
    match error {
        ExecutionError::Engine(code) => ranker::Error::Source(code),
        _ => ranker::Error::Invalid,
    }
}

fn analyzer(definition: &Definition) -> Result<(AnalyzerConfig, TextCollation), ExecutionError> {
    let name = definition.parser_name.as_slice();
    let parser = if name.is_empty() {
        Parser::Space
    } else {
        // The C++ catalog serializes the first parser version as e.g. `ngram.1`.
        let name = name.strip_suffix(b".1").unwrap_or(name);
        Parser::parse(name).map_err(|_| INVALID_PHYSICAL_ROW)?
    };
    let config = AnalyzerConfig::parse(parser, &definition.parser_properties)
        .map_err(|_| INVALID_PHYSICAL_ROW)?;
    let collation = TextCollation::from_catalog_id(definition.collation)
        .ok_or(ExecutionError::Catalog(CatalogError::UnsupportedTable))?;
    Ok((config, collation))
}

fn analysis_error<E>(error: AnalysisError<E>) -> ExecutionError {
    match error {
        AnalysisError::Allocation => ExecutionError::Engine(-4013),
        AnalysisError::InvalidEncoding => ExecutionError::Engine(-5250),
        AnalysisError::TextSemantics(_) => INVALID_PHYSICAL_ROW,
    }
}

fn posting_id(value: ValueRef<'_>, uses_heap_key: bool) -> Result<DocId, ExecutionError> {
    match (value, uses_heap_key) {
        (ValueRef::Unsigned(key), true) => Ok(hidden_doc_id(key)),
        (ValueRef::Binary(bytes), false) => bytes.try_into().map_err(|_| INVALID_PHYSICAL_ROW),
        _ => Err(INVALID_PHYSICAL_ROW),
    }
}

fn point_key(value: &Value) -> Result<IndexKey<'_>, ExecutionError> {
    match value {
        Value::Signed(key) => Ok(IndexKey::Signed(*key)),
        Value::Unsigned(key) => Ok(IndexKey::Unsigned(*key)),
        Value::Binary(key) | Value::Text(key, _) => Ok(IndexKey::Bytes(key)),
        _ => Err(INVALID_PHYSICAL_ROW),
    }
}

impl Source for PostingSource<'_, '_, '_, '_> {
    fn corpus_stats(&mut self) -> Result<CorpusStats, ranker::Error> {
        Err(ranker::Error::Invalid)
    }

    fn document_frequency(&mut self, _term: usize) -> Result<DocumentCount, ranker::Error> {
        Err(ranker::Error::Invalid)
    }

    fn postings(&mut self, term: usize, start: Start, out: &mut [Posting])
        -> Result<(usize, bool), ranker::Error>
    {
        let state = self.streams.get_mut(term).ok_or(ranker::Error::Invalid)?;
        let uses_heap_key = self.doc_to_rowkey.is_none();
        if !matches!(start, Start::Continue) || state.cursor.is_none() {
            let prefix = KeyPart::Value(IndexKey::Bytes(&state.term.bytes));
            let seek = match start {
                Start::Restart(Some(id)) | Start::After(id) => Some(id),
                Start::Continue | Start::Restart(None) => None,
            };
            let from = match seek.as_ref() {
                None => KeyPart::Minimum,
                Some(id) if uses_heap_key => KeyPart::Value(IndexKey::Unsigned(
                    hidden_row_key(*id).ok_or(ranker::Error::Invalid)?,
                )),
                Some(id) => KeyPart::Value(IndexKey::Bytes(id)),
            };
            let lower = [prefix, from];
            let upper = [prefix, KeyPart::Maximum];
            let bounds = Scan::KeyRange(KeyRange {
                start: &lower,
                end: &upper,
                start_inclusive: seek.is_none(),
                end_inclusive: true,
            });
            let scan = self.index.scan(&mut self.reader.statement.borrow_mut().inner, bounds)
                .map_err(rank_source_error)?;
            state.cursor = Some(scan);
        }
        let cursor = state.cursor.as_mut().ok_or(ranker::Error::Invalid)?;
        for (count, slot) in out.iter_mut().enumerate() {
            let mut found = false;
            check_code(cursor.pin_mut().advance(&mut found)).map_err(rank_source_error)?;
            if !found {
                return Ok((count, true));
            }
            let row = self.index.row(cursor).map_err(rank_source_error)?;
            let value = |slot| row.value(slot).map_err(|_| ranker::Error::Invalid);
            let id = posting_id(value(1)?, uses_heap_key).map_err(rank_source_error)?;
            let ValueRef::Unsigned(frequency) = value(self.frequency)? else {
                return Err(ranker::Error::Invalid);
            };
            let ValueRef::Unsigned(length) = value(self.length)? else {
                return Err(ranker::Error::Invalid);
            };
            *slot = Posting { id, frequency, length };
        }
        Ok((out.len(), false))
    }
}

impl FulltextSource for PostingSource<'_, '_, '_, '_> {
    type Error = ExecutionError;

    fn terms(&self) -> usize {
        self.streams.len()
    }

    fn lookup_document(&mut self, id: DocId) -> Result<Option<Vec<Value>>, ExecutionError> {
        let mut statement = self.reader.statement.borrow_mut();
        let key = match &self.doc_to_rowkey {
            Some((mapping, base_key_slot)) => {
                let mapped = mapping.lookup(&mut statement.inner, IndexKey::Bytes(&id), |row| {
                    row.value(*base_key_slot).map(ValueRef::into_owned).map_err(|_| INVALID_PHYSICAL_ROW)
                })?;
                let Some(key) = mapped else { return Ok(None) };
                key
            }
            None => Value::Unsigned(hidden_row_key(id).ok_or(INVALID_PHYSICAL_ROW)?),
        };
        self.base.lookup(&mut statement.inner, point_key(&key)?, |row| {
            self.projection.iter().map(|&column| {
                row.value(column).map(ValueRef::into_owned).map_err(|_| INVALID_PHYSICAL_ROW)
            }).collect()
        })
    }

    fn rank_error(&self, error: ranker::Error) -> ExecutionError {
        match error {
            ranker::Error::Source(code) => ExecutionError::Engine(code),
            ranker::Error::NoMemory => ExecutionError::Engine(-4013),
            _ => INVALID_PHYSICAL_ROW,
        }
    }
}

pub(super) fn open<'a, 'statement, 'txn, 'session>(
    reader: &'a ReadStatement<'statement, 'txn, 'session>,
    table: &Table,
    search: &FulltextSearch,
) -> Result<PostingSource<'a, 'statement, 'txn, 'session>, ExecutionError> {
    let mut statement = reader.statement.borrow_mut();
    statement.validate(table, Access::Select)?;
    let catalog = statement.session.catalog().map_err(ExecutionError::Catalog)?;
    let definition = catalog.fulltext_definitions(table).map_err(ExecutionError::Catalog)?.into_iter()
        .find(|item| item.index.id == search.index_id && item.index.version == search.index_version
            && item.readable())
        .ok_or(ExecutionError::Catalog(CatalogError::StaleCatalog))?;
    let version = table.catalog_version();
    let base = Relation::base(&catalog, table, definition.base_tablet)?;
    let index = Relation::index(&catalog, version, &definition.index)?;
    let &[base_key] = definition.base_key.as_slice() else {
        return Err(INVALID_PHYSICAL_ROW);
    };
    if base.key_columns() != 1
        || base.slot(base_key)? != 0
        || index.key_columns() != 2
        || index.slot(definition.postings.word)? != 0
        || index.slot(definition.postings.document)? != 1
    {
        return Err(INVALID_PHYSICAL_ROW);
    }
    let frequency = index.slot(definition.postings.frequency)?;
    let length = index.slot(definition.postings.length)?;
    let doc_to_rowkey = match &definition.document_id {
        DocumentId::HiddenPrimaryKey => None,
        DocumentId::TabletSequence { doc_to_rowkey, .. } => {
            let mapping = Relation::index(&catalog, version, doc_to_rowkey)?;
            if mapping.key_columns() != 1 {
                return Err(INVALID_PHYSICAL_ROW);
            }
            let key_slot = mapping.slot(base_key)?;
            Some((mapping, key_slot))
        }
    };
    let projection = search.output_columns.iter()
        .map(|&column| base.slot(column))
        .collect::<Result<_, _>>()?;
    let (config, collation) = analyzer(&definition)?;
    let terms = config.analyze_utf8mb4(&search.search, collation)
        .map_err(analysis_error)?.terms;
    let streams = terms.into_iter().map(|term| PostingStream { term, cursor: None }).collect();
    Ok(PostingSource { reader, index, base, doc_to_rowkey, projection, frequency, length, streams })
}
