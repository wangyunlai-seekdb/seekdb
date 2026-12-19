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

use super::{Access, BindingId, ScanSource, VirtualSource};
use catalog::{Oid, Relation};
use engine::TabletRead;
use executor::plan::{AnnSearch, FulltextSearch};
use executor::{
    AnnReader, CandidateLookup, Cursor, FulltextReader, FulltextSource, IndexReader,
    PartitionReader, PartitionedReader, ReadTypes, ScanBounds, ScanReader,
};
use fulltext::{
    bm25::{CorpusStats, DocumentCount},
    ranker::{DocId, Error as RankError, Posting, Source, Start},
};
use sql_types::RowLayout;
use values::{RowAccess, ScalarValue};
use row_store::IndexEncoding;
use std::cell::{Cell, OnceCell};
use std::ops::RangeInclusive;

pub(crate) enum BaseRead {
    Stored { table: Relation, reads: Vec<(usize, TabletRead)>, with_oid: Option<RowLayout> },
    Virtual { layout: RowLayout, source: VirtualSource, oid: Oid, replay: CatalogReplay },
}

impl VirtualSource {
    // Opt in only views derived from the bound catalog snapshot. Sequences,
    // activity, locks, settings and new providers read live data by default.
    fn stable_metadata(self) -> bool {
        use catalog::SystemView::*;
        matches!(self, Self::System(
            Tables | Views | Indexes | UserMappings | Roles | InfoSchemata
            | InfoSequences | InfoTables | InfoViews | InfoColumns
        ))
    }
}

type VirtualRows = Vec<Vec<ScalarValue>>;

/// A descriptor may replay a small catalog expansion on repeated scans.
/// Single-pass scans move rows directly out of the cursor.
#[derive(Default)]
pub(crate) struct CatalogReplay {
    seen: Cell<bool>,
    rows: OnceCell<VirtualRows>,
}

impl CatalogReplay {
    fn fits(rows: &VirtualRows) -> bool {
        const MAX_BYTES: usize = 1024 * 1024;
        let mut bytes = rows.capacity().saturating_mul(size_of::<Vec<ScalarValue>>());
        for row in rows {
            bytes = bytes.saturating_add(row.capacity().saturating_mul(size_of::<ScalarValue>()));
            for value in row {
                bytes = bytes.saturating_add(value.retained_payload_bytes());
            }
            if bytes > MAX_BYTES {
                return false;
            }
        }
        bytes <= MAX_BYTES
    }

    fn open<'a>(
        &'a self,
        layout: &'a RowLayout,
        source: VirtualSource,
        read: impl FnOnce() -> error::Result<VirtualRows>,
    ) -> error::Result<QueryCursor<'a>> {
        let repeated = source.stable_metadata() && self.seen.replace(true);
        if repeated {
            if let Some(rows) = self.rows.get() {
                return Ok(QueryCursor::Catalog(layout, rows.iter()));
            }
        }
        let rows = read()?;
        if repeated && Self::fits(&rows) {
            let saved = self.rows.get_or_init(|| rows);
            Ok(QueryCursor::Catalog(layout, saved.iter()))
        } else {
            Ok(QueryCursor::Virtual { layout, rows: rows.into_iter() })
        }
    }
}

pub(crate) enum Probe {
    Clustered,
    Secondary(TabletRead, IndexEncoding, Oid),
}

impl Access<'_> {
    fn virtual_rows(&self, source: VirtualSource, oid: Oid) -> error::Result<Vec<Vec<ScalarValue>>> {
        use catalog::SystemView;
        let (config, settings) = self.settings.ok_or_else(sql_error::invalid_row)?;
        match source {
            VirtualSource::System(SystemView::Activity) => Ok(self.instance.backends.rows()),
            VirtualSource::System(SystemView::Settings) => {
                Ok(crate::Session::settings_rows(config, settings, self.owner))
            }
            VirtualSource::System(SystemView::FileSettings) => crate::system_view::file_settings(config),
            _ => {
                let tx = self.owner.map(|owner| self.instance.engine().catalog_transaction(owner));
                let tx = tx.as_ref().map(|tx| tx as &dyn catalog_storage::Edit);
                let role = Oid(settings.current_role());
                let resolver = self.resolver()?;
                Ok(match source {
                    VirtualSource::Sequence => vec![resolver.sequence_row(oid, role, tx)?],
                    VirtualSource::System(view) => resolver.metadata(view, role, tx)?,
                })
            }
        }
    }

    fn open_base(&self, version: &BindingId, slots: Option<&[usize]>) -> error::Result<BaseRead> {
        if let ScanSource::Virtual(source) = version.source {
            return Ok(BaseRead::Virtual {
                layout: crate::system_view::layout(source.fields()),
                source,
                oid: version.version.oid,
                replay: CatalogReplay::default(),
            });
        }
        let table = self.resolve(version)?;
        let layout = table.codec().layout();
        let with_oid = slots.is_none_or(|s| s.contains(&layout.len())).then(|| {
            let columns = (0..layout.len()).map(|i| layout.column(i).unwrap().clone());
            RowLayout::new(columns.chain([sql_types::ColumnDesc {
                sql_type: sql_types::Oid::OID.sql_type(),
                nullable: false,
            }]).collect())
        });
        // Selected slots are ordered and deduplicated by the executor.
        // Only pass real attributes through the parent-to-leaf mapping.
        let slots = slots.map(|s| s.strip_suffix(&[layout.len()]).unwrap_or(s));
        let reads = self.binding(version)?
            .leaves()
            .map(|(i, leaf)| {
                let projection = match slots {
                    Some(slots) => leaf.codec().projection(&leaf.leaf_slots(slots)?)?,
                    None => None,
                };
                Ok((i, self.instance.engine().read(
                    leaf.leaf()?.base.tablet,
                    &self.snapshot,
                    projection.as_deref(),
                )?))
            })
            .collect::<error::Result<_>>()?;
        Ok(BaseRead::Stored { table, reads, with_oid })
    }
}

pub(super) struct LeafCursor<'a> {
    parent: &'a RowLayout,
    table: &'a Relation,
    rows: crate::RowCursor<'a>,
}

impl<'a> LeafCursor<'a> {
    pub(super) fn advance(&mut self) -> error::Result<Option<values::Row>> {
        Ok(self
            .rows
            .advance()?
            .map(|row| self.table.parent_row(self.parent, row))
            .transpose()?)
    }
}

pub(super) fn scan<'a>(
    parent: &'a Relation,
    table: &'a Relation,
    read: &'a TabletRead,
    selection: ScanBounds,
) -> error::Result<LeafCursor<'a>> {
    let (first, last) = match selection {
        ScanBounds::Full => (None, None),
        ScanBounds::PrimaryKey(key) => (Some(key), Some(key)),
        ScanBounds::PrimaryRange { first, last } => (Some(first), Some(last)),
    };
    Ok(LeafCursor {
        parent: parent.codec().layout(),
        table,
        rows: row_store::scan(table.codec(), read, first, last)?,
    })
}

pub(crate) enum QueryCursor<'a> {
    Stored(std::vec::IntoIter<LeafCursor<'a>>, Option<&'a RowLayout>),
    Virtual { layout: &'a RowLayout, rows: std::vec::IntoIter<Vec<ScalarValue>> },
    Catalog(&'a RowLayout, std::slice::Iter<'a, Vec<ScalarValue>>),
}

/// A scan can expose the physical leaf identity without extending the
/// stored row or growing its value buffer.
struct ScanRow<'a> {
    data: values::Row,
    origin: Option<(&'a RowLayout, Oid)>,
}

impl RowAccess for ScanRow<'_> {
    fn into_row_values(self, layout: &RowLayout) -> Result<Vec<ScalarValue>, values::Error> {
        // The decoder already owns the row. Avoid rebuilding its values
        // and growing a narrow projection to the Vec minimum capacity.
        if self.origin.is_none() {
            return self.data.into_row_values(layout);
        }
        if self.column_count() != layout.len() {
            return Err(values::Error::InvalidRow);
        }
        let slot = self.data.column_count();
        let oid = self.value(slot, &layout.columns()[slot].sql_type)?.into_owned();
        let mut row = self.data.into_values();
        row.reserve_exact(1);
        row.push(oid);
        Ok(row)
    }

    fn column_count(&self) -> usize {
        self.data.column_count() + usize::from(self.origin.is_some())
    }
    fn value<'a>(
        &'a self,
        slot: usize,
        ty: &'a sql_types::SqlType,
    ) -> Result<values::ScalarValueView<'a>, values::Error> {
        if let Some((_, oid)) = self.origin.filter(|_| slot == self.data.column_count()) {
            return values::ScalarValueView::signed_with_type(ty, oid.into());
        }
        self.data.value(slot, ty)
    }
}

impl Cursor for QueryCursor<'_> {
    type Error = error::Error;

    fn advance(&mut self) -> error::Result<Option<impl RowAccess + '_>> {
        let (layout, row) = match self {
            Self::Stored(cursors, with_oid) => {
                while let Some(cursor) = cursors.as_mut_slice().first_mut() {
                    if let Some(row) = cursor.advance()? {
                        return Ok(Some(ScanRow {
                            data: row,
                            origin: with_oid.map(|layout| (layout, cursor.table.oid())),
                        }));
                    }
                    cursors.next();
                }
                return Ok(None);
            }
            Self::Catalog(layout, rows) => (*layout, rows.next().cloned()),
            Self::Virtual { layout, rows } => (*layout, rows.next()),
        };
        row.map(|row| values::Row::new(layout, row)
            .map(|data| ScanRow { data, origin: None })
            .map_err(|_| sql_error::invalid_row()))
            .transpose()
    }
}

impl ReadTypes for Access<'_> {
    type Table = BindingId;
    type Error = error::Error;
}

impl ScanReader for Access<'_> {
    fn layout(storage: &BaseRead) -> &RowLayout {
        match storage {
            BaseRead::Stored { table, with_oid, .. } => {
                with_oid.as_ref().unwrap_or_else(|| table.codec().layout())
            }
            BaseRead::Virtual { layout, .. } => layout,
        }
    }

    type Storage = BaseRead;
    type Cursor<'a>
        = QueryCursor<'a>
    where
        Self: 'a;

    fn prepare(&self, table: &BindingId) -> error::Result<BaseRead> {
        self.open_base(table, None)
    }

    fn validate(&self, table: &BindingId) -> error::Result<()> {
        // LIMIT 0 skips scan(), including the sequence read permission check.
        match table.source {
            ScanSource::Virtual(VirtualSource::Sequence) => {
                self.virtual_rows(VirtualSource::Sequence, table.version.oid).map(drop)
            }
            _ => self.prepare(table).map(drop),
        }
    }

    fn can_reuse_rows(storage: &BaseRead) -> bool {
        match storage {
            BaseRead::Stored { .. } => true,
            BaseRead::Virtual { source, .. } => source.stable_metadata(),
        }
    }

    fn prepare_selected(
        &self,
        table: &BindingId,
        slots: &[usize],
    ) -> error::Result<BaseRead> {
        self.open_base(table, Some(slots))
    }

    fn scan<'a>(
        &'a self,
        table: &'a BaseRead,
        selection: ScanBounds,
    ) -> error::Result<QueryCursor<'a>> {
        match table {
            BaseRead::Stored { table, reads, with_oid } => {
                let cursors = reads.iter()
                    .map(|(i, read)| scan(table, &table.leaves()[*i], read, selection))
                    .collect::<error::Result<Vec<_>>>()?;
                Ok(QueryCursor::Stored(cursors.into_iter(), with_oid.as_ref()))
            }
            BaseRead::Virtual { layout, source, oid, replay } if matches!(selection, ScanBounds::Full) => {
                replay.open(layout, *source, || self.virtual_rows(*source, *oid))
            }
            _ => Err(sql_error::unsupported()),
        }
    }
}

impl<'tx> IndexReader for Access<'tx> {
    type Index = Oid;
    type Probe = Probe;

    fn invalid_row() -> error::Error {
        sql_error::invalid_row()
    }

    fn prepare_index(&self, base: &BaseRead, id: &Oid) -> error::Result<Probe> {
        let BaseRead::Stored { table, .. } = base else {
            return Err(sql_error::invalid_row());
        };
        let target = table.index_target(*id)?;
        if target.tablet == table.leaf()?.base.tablet {
            return Ok(Probe::Clustered);
        }
        let read = self
            .instance
            .engine()
            .read(target.tablet, &self.snapshot, None)?;
        Ok(Probe::Secondary(read, target.encoding, *id))
    }

    fn tuple_rows<'a>(
        &'a self, base: &'a BaseRead, probe: &'a Probe, key: &executor::plan::TupleSearch,
        check: &mut dyn FnMut() -> error::Result<()>,
    ) -> error::Result<Box<dyn Iterator<Item = error::Result<Vec<ScalarValue>>> + 'a>> {
        use scalar::Comparison;
        let BaseRead::Stored { table, reads, with_oid } = base else { return Err(sql_error::invalid_row()) };
        let Probe::Secondary(index, IndexEncoding::Tuple, id) = probe else { return Err(sql_error::invalid_row()) };
        let lower = (key.comparison != Comparison::Le).then_some(key.bound.as_slice());
        let upper = (key.comparison != Comparison::Ge).then_some(key.bound.as_slice());
        let rows = row_store::tuple_range(index, lower, upper)?;
        let finish = move |mut values: Vec<ScalarValue>| {
            if with_oid.is_some() { values.push(ScalarValue::bigint(i64::from(table.oid()))); }
            values
        };
        if key.bitmap {
            let mut bitmap = row_store::LocatorBitmap::default();
            for row in rows {
                check()?;
                bitmap.insert(&row?.1)?;
            }
            let [(_, read)] = reads.as_slice() else { return Err(sql_error::invalid_row()) };
            return Ok(Box::new(bitmap.locators().map(move |id| {
                let mut point = row_store::scan(table.codec(), read, Some(id), Some(id))?;
                let row = point.advance()?.ok_or_else(sql_error::invalid_row)?;
                Ok(finish(row.into_values()))
            })));
        }
        let covering = table.index_target(*id)?.covering_key(table.codec()).ok_or_else(sql_error::invalid_row)?;
        Ok(Box::new(rows.map(move |row| {
            let (key, payload) = row?;
            Ok(finish(covering.decode(table.codec(), &key, &payload)?))
        })))
    }

    fn lookup(
        &self,
        base: &BaseRead,
        probe: &Probe,
        key: &executor::plan::IndexSearch,
    ) -> error::Result<impl Iterator<Item = error::Result<i64>> + use<'tx>> {
        let BaseRead::Stored { reads, .. } = base else {
            return Err(sql_error::invalid_row());
        };
        let (read, encoding) = match probe {
            Probe::Clustered => (
                &reads.first().ok_or_else(sql_error::invalid_row)?.1,
                IndexEncoding::PackedColumn,
            ),
            Probe::Secondary(read, encoding, _) => (read, *encoding),
        };
        use executor::plan::IndexSearch;
        let cursor = match key {
            IndexSearch::Point(value) => row_store::lookup(read, encoding, value)?,
            IndexSearch::SignedRange { lower, upper } if encoding == IndexEncoding::Signed =>
                row_store::signed_range(read, *lower, *upper)?,
            _ => return Err(sql_error::invalid_row()),
        };
        Ok(cursor.map(|key| key.map_err(Into::into)))
    }
}

impl AnnReader for Access<'_> {
    fn ann(
        &self,
        _: &BindingId,
        _: &AnnSearch,
    ) -> error::Result<(Vec<u64>, impl CandidateLookup<Error = error::Error>)> {
        Err::<(Vec<u64>, NoIndex), _>(sql_error::unsupported())
    }
}

impl FulltextReader for Access<'_> {
    fn fulltext(
        &self,
        _: &BindingId,
        _: &FulltextSearch,
    ) -> error::Result<impl FulltextSource<Error = error::Error>> {
        Err::<NoIndex, _>(sql_error::unsupported())
    }
}

impl PartitionedReader for Access<'_> {
    fn worker_unavailable() -> error::Error {
        sql_error::unsupported()
    }

    fn snapshot<'a>(
        &'a self,
        _: &'a BaseRead,
    ) -> error::Result<impl PartitionReader<Error = error::Error> + 'a> {
        Err::<NoIndex, _>(sql_error::unsupported())
    }
}

impl PartitionReader for NoIndex {
    type Error = error::Error;
    fn open(
        &self,
        _: RangeInclusive<i64>,
    ) -> error::Result<impl Cursor<Error = error::Error> + '_> {
        Err::<QueryCursor<'_>, _>(sql_error::unsupported())
    }
}

pub(crate) struct NoIndex;

impl CandidateLookup for NoIndex {
    type Error = error::Error;
    fn lookup(&mut self, _: u64) -> error::Result<Option<ScalarValue>> {
        Err(sql_error::unsupported())
    }
}

impl Source for NoIndex {
    fn corpus_stats(&mut self) -> Result<CorpusStats, RankError> {
        Err(RankError::Invalid)
    }
    fn document_frequency(&mut self, _: usize) -> Result<DocumentCount, RankError> {
        Err(RankError::Invalid)
    }
    fn postings(
        &mut self,
        _: usize,
        _: Start,
        _: &mut [Posting],
    ) -> Result<(usize, bool), RankError> {
        Err(RankError::Invalid)
    }
}

impl FulltextSource for NoIndex {
    type Error = error::Error;
    fn terms(&self) -> usize {
        0
    }
    fn lookup_document(&mut self, _: DocId) -> error::Result<Option<ScalarValue>> {
        Err(sql_error::unsupported())
    }
    fn rank_error(&self, _: RankError) -> error::Error {
        sql_error::unsupported()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sql_types::ColumnDesc;

    #[test]
    fn repeated_metadata_reads_are_bounded_and_live_sources_never_replay() {
        use catalog::SystemView;
        let layout = RowLayout::new(vec![ColumnDesc::new(sql_types::Oid::INT8.sql_type(), false)]);
        for (source, expected) in [
            (VirtualSource::System(SystemView::InfoColumns), [1, 2, 2]),
            (VirtualSource::System(SystemView::Sequences), [1, 2, 3]),
            (VirtualSource::Sequence, [1, 2, 3]),
        ] {
            let replay = CatalogReplay::default();
            for (index, value) in expected.into_iter().enumerate() {
                let mut cursor = replay.open(&layout, source, || {
                    Ok(vec![vec![ScalarValue::bigint(index as i64 + 1)]])
                }).unwrap();
                let row = cursor.advance().unwrap().unwrap().into_row_values(&layout).unwrap();
                assert_eq!(row, [ScalarValue::bigint(value)]);
                assert!(cursor.advance().unwrap().is_none());
            }
        }
        let payload = ScalarValue::binary(vec![0; 1024 * 1024].into());
        assert!(!CatalogReplay::fits(&vec![vec![payload]]));
        assert!(!CatalogReplay::fits(&vec![Vec::with_capacity(50_000)]));
    }

    #[test]
    fn owned_scan_rows_transfer_the_buffer_and_append_only_requested_tableoid() {
        let column = ColumnDesc::new(sql_types::Oid::INT4.sql_type(), false);
        let layout = RowLayout::new(vec![column.clone()]);
        let data = values::Row::new(&layout, vec![ScalarValue::integer(42)]).unwrap();
        let buffer = data.values().as_ptr();
        let row = ScanRow { data, origin: None }.into_row_values(&layout).unwrap();
        assert_eq!(row.as_ptr(), buffer);
        let extended = RowLayout::new(vec![
            column,
            ColumnDesc::new(sql_types::Oid::OID.sql_type(), false),
        ]);
        let row = ScanRow {
            data: values::Row::new(&layout, row).unwrap(),
            origin: Some((&extended, Oid(123))),
        };
        assert_eq!(row.into_row_values(&extended).unwrap(), [
            ScalarValue::integer(42), ScalarValue::bigint(123),
        ]);
    }
}
