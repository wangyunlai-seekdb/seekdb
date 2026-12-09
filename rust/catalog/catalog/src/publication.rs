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

//! Publish one complete catalog change under the native writer lease.

use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

use catalog_metadata::change::{DatabaseDefinition, ObjectId, RelationDefinition, RelationRemoval};
use catalog_metadata::fulltext::{self, AuxiliaryKind, DocumentId, IndexTable};
use catalog_metadata::name_matches;
use transactions::{SavepointStatement, WriteTransaction};

use table_access::catalog::{
    committed_schema_version, finish_catalog_change, reserve_tablet_id, visit_databases,
};
use crate::write::{database, relation};
use crate::StagedRelation;
use table_access::tables::{visit_definitions, visit_indexes};
use table_access::{Error, Result, Statement};

const STALE: Error = Error::Engine(-5627);
pub const DATABASE_EXISTS: Error = Error::Engine(-5158);
const TABLE_EXISTS: Error = Error::Engine(-5020);
const INDEX_EXISTS: Error = Error::Engine(-5025);

static WRITER: Mutex<bool> = Mutex::new(false);
static AVAILABLE: Condvar = Condvar::new();

pub struct CatalogWriter {
    _private: (),
}

impl CatalogWriter {
    pub fn acquire(deadline: Instant, check_cancelled: impl Fn() -> Result<()>) -> Result<Self> {
        let mut held = WRITER.lock().unwrap();
        loop {
            check_cancelled()?;
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(Error::Engine(-4012));
            }
            if !*held {
                *held = true;
                return Ok(Self { _private: () });
            }
            (held, _) = AVAILABLE
                .wait_timeout(held, left.min(Duration::from_millis(5)))
                .unwrap();
        }
    }

    pub fn publish(
        &mut self,
        deadline: i64,
        mut allocate_revision: impl FnMut() -> Result<i64>,
        edit: impl FnOnce(&mut CatalogEdit<'_, '_>) -> Result<()>,
        before_commit: impl FnOnce() -> Result<()>,
    ) -> Result<i64> {
        let mut transaction = WriteTransaction::begin(deadline)?;
        let mut statement = transaction.savepoint_statement()?;
        let result = (|| {
            let base_version =
                committed_schema_version(&Statement::from_handle(statement.handle()).reader())?;
            let mut catalog = CatalogEdit {
                statement: &mut statement,
                allocate_revision: &mut allocate_revision,
                base_version,
                version: base_version,
            };
            edit(&mut catalog)?;
            let end = catalog.next_revision()?;
            finish_catalog_change(&mut Statement::from_handle(statement.handle()), end)?;
            Ok::<_, Error>(end)
        })();
        let finished = statement.finish(result.is_ok());
        let version = result?;
        finished?;
        if let Err(error) = before_commit() {
            transaction.rollback()?;
            return Err(error);
        }
        transaction.commit()?;
        Ok(version)
    }
}

/// Storage still requires a durable reservation before creating any tablets.
pub fn reserve_tablets(count: usize, deadline: i64) -> Result<Vec<u64>> {
    let mut transaction = WriteTransaction::begin(deadline)?;
    let mut tablets = Vec::with_capacity(count);
    for _ in 0..count {
        tablets.push(reserve_tablet_id(&mut Statement::from_handle(
            transaction.statement()?,
        ))?);
    }
    transaction.commit()?;
    Ok(tablets)
}

pub struct CatalogEdit<'a, 'tx> {
    statement: &'a mut SavepointStatement<'tx>,
    allocate_revision: &'a mut dyn FnMut() -> Result<i64>,
    base_version: i64,
    version: i64,
}

impl<'tx> CatalogEdit<'_, 'tx> {
    pub fn statement(&mut self) -> &mut SavepointStatement<'tx> {
        self.statement
    }

    pub fn require_database(&mut self, id: u64, expected: i64) -> Result<()> {
        let mut found = false;
        let statement = Statement::from_handle(self.statement.handle());
        visit_databases(
            &statement.reader(),
            self.base_version,
            Some(&[id]),
            |database| {
                found = !database.recycled && database.version == expected;
                Ok(())
            },
        )?;
        if found {
            Ok(())
        } else {
            Err(STALE)
        }
    }

    pub fn require_table(&mut self, id: ObjectId, expected: i64) -> Result<()> {
        let mut found = false;
        let statement = Statement::from_handle(self.statement.handle());
        visit_definitions(
            &statement.reader(),
            self.base_version,
            Some(&[id.0]),
            |table| {
                found = table.is_user_table() && !table.is_recycled() && table.version == expected;
                Ok(())
            },
        )?;
        if found {
            Ok(())
        } else {
            Err(STALE)
        }
    }

    pub fn create_database(
        &mut self,
        id: ObjectId,
        definition: &DatabaseDefinition<'_>,
        case_sensitive: bool,
    ) -> Result<()> {
        let statement = Statement::from_handle(self.statement.handle());
        visit_databases(&statement.reader(), self.base_version, None, |current| {
            if !current.recycled && name_matches(case_sensitive, current.name, definition.name) {
                return Err(DATABASE_EXISTS);
            }
            Ok(())
        })?;
        let revision = self.next_revision()?;
        database::create(
            &mut Statement::from_handle(self.statement.handle()),
            definition,
            id.0,
            revision,
        )
    }

    pub fn create_relation<'def>(
        &mut self,
        id: ObjectId,
        tablet: u64,
        definition: &'def RelationDefinition,
        case_sensitive: bool,
    ) -> Result<StagedRelation<'def>> {
        let statement = Statement::from_handle(self.statement.handle());
        let reader = statement.reader();
        if let Some(base) = definition.base() {
            visit_indexes(&reader, base.0, self.base_version, |table| {
                let name = table.index_name().ok_or(Error::InvalidData)?;
                if name_matches(false, name, &definition.name) {
                    return Err(INDEX_EXISTS);
                }
                Ok(())
            })?;
        } else {
            visit_definitions(&reader, self.base_version, None, |table| {
                if table.database == definition.database_id
                    && !table.is_user_hidden()
                    && !table.is_recycled()
                    && !table.is_index()
                    && name_matches(case_sensitive, table.name, &definition.name)
                {
                    return Err(TABLE_EXISTS);
                }
                Ok(())
            })?;
        }
        let revision = self.next_revision()?;
        let relation = StagedRelation {
            table_id: id.0,
            tablet_id: tablet,
            revision,
            definition,
        };
        relation::create(
            &mut Statement::from_handle(self.statement.handle()),
            &relation,
        )?;
        Ok(relation)
    }

    /// Stage deletion of one table and its supported local indexes.
    /// The caller must remove the resulting tablets in this same transaction.
    pub fn drop_table(&mut self, id: ObjectId, expected: i64, sql: &[u8]) -> Result<Vec<u64>> {
        use table_access::relations::Relation;
        use table_access::tables::{auxiliary_tables, AuxiliaryTableKind};

        self.require_table(id, expected)?;
        let statement = Statement::from_handle(self.statement.handle());
        let reader = statement.reader();
        for relation in [Relation::ForeignKey, Relation::Constraint, Relation::Trigger] {
            relation.visit_live(&reader, id.0, self.base_version, |_| Err(Error::Unsupported))?;
        }

        let auxiliaries = auxiliary_tables(&reader, id.0, self.base_version)?;
        if auxiliaries.iter().any(|table| !matches!(table.kind, AuxiliaryTableKind::Index)
            || (table.index_type != 1 && AuxiliaryKind::from_catalog_id(table.index_type).is_none())) {
            return Err(Error::Unsupported);
        }
        let mut ids: Vec<_> = auxiliaries.into_iter().map(|table| table.id).collect();
        ids.push(id.0);
        let mut objects = Vec::with_capacity(ids.len());
        visit_definitions(&reader, self.base_version, Some(&ids), |table| {
            let supported = if table.id == id.0 {
                table.is_index_organized()
            } else {
                table.is_available_index() && table.data_table == id.0
            };
            if !supported || table.is_partitioned() || table.is_user_hidden() || table.tablet == 0 {
                return Err(Error::Unsupported);
            }
            objects.push(RelationRemoval {
                id: ObjectId(table.id),
                database: table.database,
                base: (table.id != id.0).then_some(id),
                name: table.name.to_vec(),
                tablet: table.tablet,
            });
            Ok(())
        })?;
        if objects.len() != ids.len() {
            return Err(STALE);
        }
        objects.sort_by_key(|object| object.id == id);

        let mut tablets = Vec::with_capacity(objects.len());
        for object in objects {
            self.remove_relation(&object, sql)?;
            tablets.push(object.tablet);
        }
        Ok(tablets)
    }

    /// Stage one available local index and return all tablets owned by the drop.
    pub fn drop_index(
        &mut self, base: ObjectId, base_version: i64, id: ObjectId, expected: i64, sql: &[u8],
    ) -> Result<Vec<u64>> {
        let statement = Statement::from_handle(self.statement.handle());
        let reader = statement.reader();
        let mut selected = None;
        visit_definitions(&reader, self.base_version, Some(&[id.0]), |index| {
            if index.version != expected || index.data_table != base.0 {
                return Err(STALE);
            }
            if !index.is_available_index()
                || index.is_partitioned() || index.is_user_hidden() || index.tablet == 0
            {
                return Err(Error::Unsupported);
            }
            let target = RelationRemoval {
                id,
                database: index.database,
                base: Some(base),
                name: index.name.to_vec(),
                tablet: index.tablet,
            };
            selected = Some((target, index.index_type));
            Ok(())
        })?;
        let (target, kind) = selected.ok_or(STALE)?;
        let objects = match kind {
            1 => vec![target],
            kind if AuxiliaryKind::from_catalog_id(kind) == Some(AuxiliaryKind::Inverted) => {
                fulltext_removals(&reader, base, base_version, self.base_version, id)?
            }
            _ => return Err(Error::Unsupported),
        };
        let mut tablets = Vec::with_capacity(objects.len());
        for object in objects {
            self.remove_relation(&object, sql)?;
            tablets.push(object.tablet);
        }
        Ok(tablets)
    }

    /// Stage the catalog deletion of one relation resolved by the caller at
    /// this publication's base version. The caller owns dependency checks and
    /// must register tablet removal in the same transaction.
    pub fn remove_relation(&mut self, target: &RelationRemoval, sql: &[u8]) -> Result<()> {
        let revision = self.next_revision()?;
        relation::remove(&mut Statement::from_handle(self.statement.handle()), target, revision, sql)
    }

    /// Stage the removal of a database already resolved by the caller.
    /// The caller owns its membership and dependency decisions.
    pub fn remove_database(&mut self, id: ObjectId, sql: &[u8]) -> Result<()> {
        let revision = self.next_revision()?;
        database::remove(&mut Statement::from_handle(self.statement.handle()), id.0, revision, sql)
    }

    fn next_revision(&mut self) -> Result<i64> {
        let next = (self.allocate_revision)()?;
        if next <= self.version {
            return Err(STALE);
        }
        self.version = next;
        Ok(next)
    }
}

fn fulltext_removals(
    reader: &table_access::ReadStatement<'_>,
    base: ObjectId,
    base_version: i64,
    cutoff: i64,
    id: ObjectId,
) -> Result<Vec<RelationRemoval>> {
    let indexes = table_access::fulltext::definitions(reader, base.0, base_version, cutoff)?;
    let target = indexes.iter().find(|definition| definition.index.id == id.0).ok_or(STALE)?;
    let mut group = vec![target.index, target.doc_word];
    if matches!(target.document_id, DocumentId::TabletSequence { .. }) {
        // Other domain index types may also share the mapping tablets.
        let auxiliaries = table_access::tables::auxiliary_tables(reader, base.0, cutoff)?;
        let other_domain = auxiliaries.iter().any(|table| {
            matches!(table.kind, table_access::tables::AuxiliaryTableKind::Index)
                && table.index_type != 1 && AuxiliaryKind::from_catalog_id(table.index_type).is_none()
        });
        group = fulltext_drop_group(target, &indexes, other_domain);
    }
    let ids = group.iter().map(|table| table.id).collect::<Vec<_>>();
    let mut objects = Vec::with_capacity(group.len());
    visit_definitions(reader, cutoff, Some(&ids), |index| {
        let assigned = group.iter().find(|table| table.id == index.id).ok_or(STALE)?;
        if !index.is_available_index() || index.is_partitioned() || index.is_recycled()
            || index.data_table != base.0 || index.version != assigned.version
            || index.tablet != assigned.tablet
        {
            return Err(STALE);
        }
        objects.push(RelationRemoval {
            id: ObjectId(index.id),
            database: index.database,
            base: Some(base),
            name: index.name.to_vec(),
            tablet: index.tablet,
        });
        Ok(())
    })?;
    if objects.len() != group.len() {
        return Err(STALE);
    }
    Ok(objects)
}

fn fulltext_drop_group(
    target: &fulltext::Definition,
    indexes: &[fulltext::Definition],
    other_domain: bool,
) -> Vec<IndexTable> {
    let mut group = vec![target.index, target.doc_word];
    if let DocumentId::TabletSequence { rowkey_to_doc, doc_to_rowkey } = target.document_id {
        let shared = indexes.iter().any(|index| index.index.id != target.index.id
            && index.document_id == target.document_id);
        if !shared && !other_domain {
            group.extend([rowkey_to_doc, doc_to_rowkey]);
        }
    }
    group
}

#[cfg(test)]
mod tests {
    use super::*;
    use catalog_metadata::fulltext::PostingColumns;

    fn table(id: u64) -> IndexTable {
        IndexTable { id, version: 101, tablet: id + 500, readable: true, writable: true }
    }

    fn index(id: u64, document_id: DocumentId) -> fulltext::Definition {
        fulltext::Definition {
            index: table(id),
            doc_word: table(id + 1),
            base_tablet: 600,
            base_key: vec![16],
            name: b"search".to_vec(),
            columns: vec![17],
            parser_name: b"space".to_vec(),
            parser_properties: Vec::new(),
            collation: 45,
            postings: PostingColumns { document: 20, word: 21, frequency: 22, length: 23 },
            document_id,
        }
    }

    #[test]
    fn shared_document_maps_are_released_only_after_the_last_dependent_index() {
        let rowkey_to_doc = table(101);
        let doc_to_rowkey = table(102);
        let document_id = DocumentId::TabletSequence { rowkey_to_doc, doc_to_rowkey };
        let indexes = [index(103, document_id), index(105, document_id)];
        let [first, last] = &indexes;
        assert_eq!(fulltext_drop_group(first, &indexes, false), [first.index, first.doc_word]);
        assert_eq!(fulltext_drop_group(last, &indexes[1..], false),
            [last.index, last.doc_word, rowkey_to_doc, doc_to_rowkey]);
        assert_eq!(fulltext_drop_group(last, &indexes[1..], true), [last.index, last.doc_word]);
    }
}

impl Drop for CatalogWriter {
    fn drop(&mut self) {
        *WRITER.lock().unwrap() = false;
        AVAILABLE.notify_one();
    }
}
