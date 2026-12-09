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

//! The synchronous storage contract for table rows and ordered storage keys.

pub mod index_search;

/// A physical field read from a pinned row or supplied as part of a row image.
/// A byte slice is valid only while its row or caller-owned buffer is borrowed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Cell<'row> {
    Null,
    Signed(i64),
    Unsigned(u64),
    Bytes(&'row [u8]),
}

impl<'row> TryFrom<row_data::ValueRef<'row>> for Cell<'row> {
    type Error = row_data::Error;

    fn try_from(value: row_data::ValueRef<'row>) -> Result<Self, Self::Error> {
        use row_data::ValueRef;
        match value {
            ValueRef::Null => Ok(Self::Null),
            ValueRef::Signed(integer) => Ok(Self::Signed(integer)),
            ValueRef::Unsigned(integer) => Ok(Self::Unsigned(integer)),
            ValueRef::Text(bytes, _) | ValueRef::Binary(bytes) => Ok(Self::Bytes(bytes)),
            _ => Err(row_data::Error::InvalidRow),
        }
    }
}

/// Decode the engine's normalized in-memory signed value, shared by its
/// supported physical signed integer column widths.
pub fn decode_signed(bytes: &[u8]) -> Option<i64> {
    Some(i64::from_ne_bytes(bytes.try_into().ok()?))
}

/// Decode the engine's normalized in-memory unsigned value.
pub fn decode_unsigned(bytes: &[u8]) -> Option<u64> {
    Some(u64::from_ne_bytes(bytes.try_into().ok()?))
}

/// A non-NULL value of a physical key column.
/// Bytes are interpreted as text or binary using the storage column's metadata.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IndexKey<'key> {
    Signed(i64),
    Unsigned(u64),
    Bytes(&'key [u8]),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum KeyPart<'key> {
    Value(IndexKey<'key>),
    Minimum,
    Maximum,
}

/// A bounded local-index scan over (index key, primary key).
/// Both limits are inclusive. MIN/MAX span all primary-key suffixes.
pub struct IndexRange<'key> {
    start: [KeyPart<'key>; 2],
    end: [KeyPart<'key>; 2],
}

impl<'key> IndexRange<'key> {
    pub fn prefix(value: IndexKey<'key>) -> Self {
        Self {
            start: [KeyPart::Value(value), KeyPart::Minimum],
            end: [KeyPart::Value(value), KeyPart::Maximum],
        }
    }

    pub fn start(&self) -> &[KeyPart<'key>; 2] {
        &self.start
    }

    pub fn end(&self) -> &[KeyPart<'key>; 2] {
        &self.end
    }
}

/// A full-width interval in the table's physical rowkey order.
pub struct KeyRange<'key> {
    pub start: &'key [KeyPart<'key>],
    pub end: &'key [KeyPart<'key>],
    pub start_inclusive: bool,
    pub end_inclusive: bool,
}

/// A request borrows key bytes through synchronous cursor creation. The
/// cursor retains its own end points for the scan's entire lifetime.
pub enum Scan<'key> {
    All,
    Point(i64),
    PrimaryRange { first: i64, last: i64 },
    Index(IndexRange<'key>),
    /// Point lookup by all columns of a typed physical rowkey.
    Key(&'key [IndexKey<'key>]),
    KeyRange(KeyRange<'key>),
}

pub struct ScanRequest<'key> {
    pub table_id: u64,
    pub tablet_id: u64,
    pub catalog_version: i64,
    pub table_version: i64,
    pub scan: Scan<'key>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unsigned_storage_values_keep_the_high_bit_and_require_eight_bytes() {
        let id = u64::MAX - 1;
        let value = Cell::try_from(row_data::ValueRef::Unsigned(id)).unwrap();
        assert_eq!(value, Cell::Unsigned(id));

        let bytes = id.to_ne_bytes();
        assert_eq!(decode_unsigned(&bytes), Some(id));
        assert_eq!(decode_unsigned(&bytes[..7]), None);
    }

    #[test]
    fn index_bounds_span_primary_key_suffixes_and_preserve_bytes() {
        let key = IndexKey::Bytes(b"\0\xff");
        let range = IndexRange::prefix(key);
        assert_eq!(*range.start(), [KeyPart::Value(key), KeyPart::Minimum]);
        assert_eq!(*range.end(), [KeyPart::Value(key), KeyPart::Maximum]);
    }
}
