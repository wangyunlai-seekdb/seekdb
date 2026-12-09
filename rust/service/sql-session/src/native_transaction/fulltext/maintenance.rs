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

//! Maintain full-text records within the base row's write statement.

use std::{cmp::Ordering, sync::Arc};

use catalog_metadata::fulltext::{Definition, DocumentId, PostingColumns};
use fulltext_analysis::{AnalysisError, AnalyzerConfig, NativeTextError};
use row_data::{Row, Value, ValueRef};
use scalar::ExecControl;
use sql_types::{collation, CollationCoercibility, TextCollation, TextType};
use table_scan::{IndexKey, KeyPart, KeyRange, Scan};
use transactions::SavepointStatement;

use super::super::{check_code, ExecutionError, INVALID_PHYSICAL_ROW};
use super::{analysis_error, analyzer, layout::Relation, point_key};
use crate::native_bridge::ffi::{NativeMutation, NativeRowLayout};
use crate::native_catalog::{Catalog, Table};

pub(crate) struct Writes {
    indexes: Vec<Index>,
    maps: Option<Maps>,
}

struct Index {
    source: usize,
    config: AnalyzerConfig,
    collation: TextCollation,
    inverted: Relation,
    doc_word: Relation,
    postings: PostingColumns,
}

struct Maps {
    to_doc: Relation,
    to_row: Relation,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct TermRow {
    bytes: Arc<[u8]>,
    frequency: u64,
    length: u64,
}

impl Writes {
    pub(crate) fn open(
        catalog: &Catalog<'_>,
        table: &Table,
        base: &NativeRowLayout,
        definitions: Vec<Definition>,
    ) -> Result<Option<Self>, ExecutionError> {
        let Some(first) = definitions.first() else {
            return Ok(None);
        };
        let revision = table.catalog_version();
        let base_key = base.columns.first().ok_or(INVALID_PHYSICAL_ROW)?.id;
        let doc_id = first.postings.document;
        if definitions.iter().any(|definition| {
            !definition.writable()
                || definition.document_id != first.document_id
                || definition.base_key.as_slice() != [base_key]
                || definition.postings.document != doc_id
        }) {
            return Err(INVALID_PHYSICAL_ROW);
        }
        let maps = match first.document_id {
            DocumentId::HiddenPrimaryKey => None,
            DocumentId::TabletSequence {
                rowkey_to_doc,
                doc_to_rowkey,
            } => {
                let to_doc = Relation::index(catalog, revision, &rowkey_to_doc)?;
                let to_row = Relation::index(catalog, revision, &doc_to_rowkey)?;
                if to_doc.key_columns() != 1
                    || to_row.key_columns() != 1
                    || to_doc.slot(base_key)? != 0
                    || to_doc.slot(doc_id)? != 1
                    || to_row.slot(doc_id)? != 0
                    || to_row.slot(base_key)? != 1
                {
                    return Err(INVALID_PHYSICAL_ROW);
                }
                Some(Maps { to_doc, to_row })
            }
        };
        let indexes = definitions
            .into_iter()
            .map(|definition| {
                let &[column] = definition.columns.as_slice() else {
                    return Err(INVALID_PHYSICAL_ROW);
                };
                let source = base
                    .columns
                    .iter()
                    .position(|meta| meta.id == column)
                    .ok_or(INVALID_PHYSICAL_ROW)?;
                let (config, collation) = analyzer(&definition)?;
                let inverted = Relation::index(catalog, revision, &definition.index)?;
                let doc_word = Relation::index(catalog, revision, &definition.doc_word)?;
                let postings = definition.postings;
                for (table, key1, key2) in [
                    (&inverted, postings.word, postings.document),
                    (&doc_word, postings.document, postings.word),
                ] {
                    if table.column_count() != 4
                        || table.key_columns() != 2
                        || table.slot(key1)? != 0
                        || table.slot(key2)? != 1
                        || table.slot(postings.frequency)? != 2
                        || table.slot(postings.length)? != 3
                    {
                        return Err(INVALID_PHYSICAL_ROW);
                    }
                }
                Ok(Index {
                    source,
                    config,
                    collation,
                    inverted,
                    doc_word,
                    postings,
                })
            })
            .collect::<Result<_, _>>()?;
        Ok(Some(Self { indexes, maps }))
    }

    pub(crate) fn owns_index(&self, id: u64) -> bool {
        self.indexes
            .iter()
            .any(|index| index.inverted.id() == id || index.doc_word.id() == id)
            || self
                .maps
                .as_ref()
                .is_some_and(|maps| maps.to_doc.id() == id || maps.to_row.id() == id)
    }

    pub(crate) fn mutate(
        &self,
        statement: &mut SavepointStatement<'_>,
        tablet: u64,
        before: &[Value],
        after: &[Value],
        control: ExecControl<'_>,
    ) -> Result<(), ExecutionError> {
        control.check()?;
        let old_key = before.first();
        let new_key = after.first();
        if old_key.is_some()
            && new_key.is_some()
            && self
                .indexes
                .iter()
                .all(|index| before.get(index.source) == after.get(index.source))
        {
            return Ok(());
        }
        let key = old_key.or(new_key).ok_or(INVALID_PHYSICAL_ROW)?;
        let document = match (&self.maps, key) {
            (None, Value::Unsigned(_)) => key.clone(),
            (Some(maps), _) if old_key.is_none() => {
                let id = super::document::allocate(statement, tablet)?;
                control.check()?;
                let document = Value::Binary(Arc::from(id));
                maps.to_doc.change(
                    statement,
                    NativeMutation::Insert,
                    &[],
                    &[key, &document],
                    &[],
                )?;
                maps.to_row.change(
                    statement,
                    NativeMutation::Insert,
                    &[],
                    &[&document, key],
                    &[],
                )?;
                document
            }
            (Some(maps), _) => maps
                .to_doc
                .lookup(statement, point_key(key)?, |row| {
                    match row.value(1).map_err(|_| INVALID_PHYSICAL_ROW)? {
                        ValueRef::Binary(bytes) if bytes.len() == 16 => {
                            Ok(Value::Binary(Arc::from(bytes)))
                        }
                        _ => Err(INVALID_PHYSICAL_ROW),
                    }
                })?
                .ok_or(INVALID_PHYSICAL_ROW)?,
            _ => return Err(INVALID_PHYSICAL_ROW),
        };

        for index in &self.indexes {
            let old = before.get(index.source);
            let new = after.get(index.source);
            if old != new {
                index.update(statement, &document, old.is_some(), new, control)?;
            }
        }
        if let (None, Some(maps)) = (new_key, &self.maps) {
            maps.to_row.change(
                statement,
                NativeMutation::Delete,
                &[&document, key],
                &[],
                &[],
            )?;
            maps.to_doc.change(
                statement,
                NativeMutation::Delete,
                &[key, &document],
                &[],
                &[],
            )?;
        }
        Ok(())
    }
}

impl Index {
    fn old_terms(
        &self,
        statement: &mut SavepointStatement<'_>,
        document: &Value,
        control: ExecControl<'_>,
    ) -> Result<Vec<TermRow>, ExecutionError> {
        let doc = match document {
            Value::Unsigned(key) => IndexKey::Unsigned(*key),
            Value::Binary(bytes) => IndexKey::Bytes(bytes),
            _ => return Err(INVALID_PHYSICAL_ROW),
        };
        let prefix = KeyPart::Value(doc);
        let start = [prefix, KeyPart::Minimum];
        let end = [prefix, KeyPart::Maximum];
        let mut cursor = self.doc_word.scan(
            statement,
            Scan::KeyRange(KeyRange {
                start: &start,
                end: &end,
                start_inclusive: true,
                end_inclusive: true,
            }),
        )?;
        let mut terms = Vec::new();
        loop {
            control.check()?;
            let mut found = false;
            check_code(cursor.pin_mut().advance(&mut found))?;
            if !found {
                return Ok(terms);
            }
            let row = self.doc_word.row(&cursor)?;
            let value = |slot| row.value(slot).map_err(|_| INVALID_PHYSICAL_ROW);
            let (
                ValueRef::Text(bytes, _),
                ValueRef::Unsigned(frequency),
                ValueRef::Unsigned(length),
            ) = (value(1)?, value(2)?, value(3)?)
            else {
                return Err(INVALID_PHYSICAL_ROW);
            };
            terms.push(TermRow {
                bytes: Arc::from(bytes),
                frequency,
                length,
            });
        }
    }

    fn new_terms(
        &self,
        field: Option<&Value>,
        control: ExecControl<'_>,
    ) -> Result<Vec<TermRow>, ExecutionError> {
        control.check()?;
        let bytes = match field {
            None | Some(Value::Null) => return Ok(Vec::new()),
            Some(Value::Text(bytes, _)) => bytes,
            _ => return Err(INVALID_PHYSICAL_ROW),
        };
        let batch = self
            .config
            .analyze_utf8mb4_with_check(bytes, self.collation, || control.check())
            .map_err(|error| match error {
                AnalysisError::TextSemantics(NativeTextError::Interrupted(reason)) => reason.into(),
                error => analysis_error(error),
            })?;
        control.check()?;
        let mut terms: Vec<_> = batch
            .terms
            .into_iter()
            .map(|term| TermRow {
                bytes: Arc::from(term.bytes),
                frequency: term.frequency as u64,
                length: batch.document_length as u64,
            })
            .collect();
        terms.sort_unstable_by(|a, b| collation::compare(self.collation, &a.bytes, &b.bytes));
        Ok(terms)
    }

    fn update(
        &self,
        statement: &mut SavepointStatement<'_>,
        document: &Value,
        existed: bool,
        new: Option<&Value>,
        control: ExecControl<'_>,
    ) -> Result<(), ExecutionError> {
        let old = if existed {
            self.old_terms(statement, document, control)?
        } else {
            Vec::new()
        };
        let new = self.new_terms(new, control)?;
        term_changes(self.collation, &old, &new, control, |before, after| {
            self.update_relation(statement, &self.inverted, true, document, before, after)?;
            self.update_relation(statement, &self.doc_word, false, document, before, after)
        })
    }

    fn update_relation(
        &self,
        statement: &mut SavepointStatement<'_>,
        relation: &Relation,
        inverted: bool,
        document: &Value,
        before: Option<&TermRow>,
        after: Option<&TermRow>,
    ) -> Result<(), ExecutionError> {
        let text = TextType::utf8mb4(self.collation, CollationCoercibility::Implicit);
        let values = |term: &TermRow| {
            [
                Value::Text(Arc::clone(&term.bytes), text),
                Value::Unsigned(term.frequency),
                Value::Unsigned(term.length),
            ]
        };
        match (before, after) {
            (Some(old), Some(new)) if old.bytes == new.bytes => {
                let old = values(old);
                let new = values(new);
                relation.change(
                    statement,
                    NativeMutation::Update,
                    &fields(document, &old, inverted),
                    &fields(document, &new, inverted),
                    &[self.postings.frequency, self.postings.length],
                )
            }
            (old, new) => {
                if let Some(old) = old {
                    relation.change(
                        statement,
                        NativeMutation::Delete,
                        &fields(document, &values(old), inverted),
                        &[],
                        &[],
                    )?;
                }
                if let Some(new) = new {
                    relation.change(
                        statement,
                        NativeMutation::Insert,
                        &[],
                        &fields(document, &values(new), inverted),
                        &[],
                    )?;
                }
                Ok(())
            }
        }
    }
}

fn fields<'a>(document: &'a Value, values: &'a [Value; 3], inverted: bool) -> [&'a Value; 4] {
    if inverted {
        [&values[0], document, &values[1], &values[2]]
    } else {
        [document, &values[0], &values[1], &values[2]]
    }
}

fn term_changes(
    collation: TextCollation,
    old: &[TermRow],
    new: &[TermRow],
    control: ExecControl<'_>,
    mut apply: impl FnMut(Option<&TermRow>, Option<&TermRow>) -> Result<(), ExecutionError>,
) -> Result<(), ExecutionError> {
    let mut old = old.iter().peekable();
    let mut new = new.iter().peekable();
    loop {
        control.check()?;
        let order = match (old.peek(), new.peek()) {
            (None, None) => return Ok(()),
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (Some(before), Some(after)) => {
                collation::compare(collation, &before.bytes, &after.bytes)
            }
        };
        let before = if order != Ordering::Greater {
            old.next()
        } else {
            None
        };
        let after = if order != Ordering::Less {
            new.next()
        } else {
            None
        };
        if before != after {
            apply(before, after)?;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cancellation_stops_posting_changes_between_terms() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::time::{Duration, Instant};

        let cancellation = AtomicBool::new(false);
        let control =
            ExecControl::new(Instant::now() + Duration::from_secs(60), false, Some(&cancellation));
        let terms = [b"database".as_slice(), b"engine".as_slice()].map(|term| TermRow {
            bytes: Arc::from(term),
            frequency: 1,
            length: 2,
        });
        let mut changes = Vec::new();
        let result = term_changes(TextCollation::Utf8mb4GeneralCi, &[], &terms, control, |_, term| {
            changes.push(Arc::clone(&term.unwrap().bytes));
            cancellation.store(true, Ordering::Release);
            Ok(())
        });
        assert_eq!(result, Err(scalar::ExecutionInterruption::Cancelled.into()));
        assert_eq!(changes, [Arc::clone(&terms[0].bytes)]);
    }

    #[test]
    fn shorter_document_updates_every_surviving_posting() {
        let row = |term: &[u8], frequency, length| TermRow {
            bytes: Arc::from(term),
            frequency,
            length,
        };
        let original = [row(b"database", 2, 3), row(b"engine", 1, 3)];
        let updated = [row(b"database", 1, 2), row(b"engine", 1, 2)];
        let mut changes = Vec::new();
        term_changes(
            TextCollation::Utf8mb4GeneralCi,
            &original,
            &updated,
            ExecControl::default(),
            |before, after| {
                changes.push((before.cloned(), after.cloned()));
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(
            changes,
            [
                (Some(original[0].clone()), Some(updated[0].clone())),
                (Some(original[1].clone()), Some(updated[1].clone())),
            ]
        );
    }
}
