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

//! Character operations shared by the built-in UTF8MB4 collations.

use super::{find, hex, matches_at, skip_whitespace, GENERAL_DATA};

const ALPHANUMERIC: u8 = 0o007;
const SPACE_CONTROL_OR_PUNCTUATION: u8 = 0o070;

pub fn lowercase(code: u32) -> u32 {
    if code < 0x80 {
        return u32::from((code as u8).to_ascii_lowercase());
    }
    let Ok(bmp) = u16::try_from(code) else {
        return code;
    };
    let page = GENERAL_DATA.page_index[usize::from(bmp >> 8)];
    if page == u8::MAX {
        code
    } else {
        u32::from(GENERAL_DATA.lowercase[usize::from(page)][usize::from(bmp & 0xff)])
    }
}

pub fn is_alphanumeric(code: u32) -> bool {
    u16::try_from(code)
        .is_ok_and(|bmp| ALPHANUMERIC_CODEPOINTS[usize::from(bmp >> 3)] & (1 << (bmp & 7)) != 0)
}

pub fn byte_is_alphanumeric(byte: u8) -> bool {
    BYTE_CLASSES[usize::from(byte)] & ALPHANUMERIC != 0
}

pub fn byte_is_space_control_or_punctuation(byte: u8) -> bool {
    BYTE_CLASSES[usize::from(byte)] & SPACE_CONTROL_OR_PUNCTUATION != 0
}

// The C++ ctype functions classify a decoded code point and a raw byte separately.
static ALPHANUMERIC_CODEPOINTS: [u8; 8192] = read_codepoint_classes(include_bytes!(
    "../../../../../src/oblib/lib/charset/ob_uctype.h"
));

static BYTE_CLASSES: [u8; 256] = read_byte_classes();

const fn read_byte_classes() -> [u8; 256] {
    let general = read_byte_table(
        include_bytes!("../../../../../src/oblib/lib/charset/ob_ctype_utf8_tab.h"),
        b"ctype_utf8mb4[]",
    );
    let unicode = read_byte_table(
        include_bytes!("../../../../../src/oblib/lib/charset/ob_ctype_uca_tab.h"),
        b"ctype_utf8[]",
    );
    let mut index = 0;
    while index < general.len() {
        assert!(general[index] == unicode[index]);
        index += 1;
    }
    general
}

const fn read_byte_table(source: &[u8], name: &[u8]) -> [u8; 256] {
    let start = find(source, b"{", find(source, name, 0)) + 1;
    let (unused, mut cursor) = decimal_byte(source, start);
    assert!(unused == 0);
    let mut table = [0; 256];
    let mut index = 0;
    while index < table.len() {
        assert!(source[cursor] == b',');
        let (flags, end) = decimal_byte(source, cursor + 1);
        table[index] = flags;
        index += 1;
        cursor = end;
    }
    assert!(matches_at(source, b"};", cursor));
    table
}

const fn read_codepoint_classes(source: &[u8]) -> [u8; 8192] {
    let dispatch = find(source, b"ob_uni_ctype[256]", 0);
    let mut entry = find(source, b"{", dispatch) + 1;
    let mut declaration = 0;
    let mut bitmap = [0; 8192];
    let mut high = 0;
    let page_name = b"uctype_page";
    while high < 256 {
        entry = skip_whitespace(source, entry);
        assert!(source[entry] == b'{');
        let (default, end) = decimal_byte(source, entry + 1);
        assert!(source[end] == b',');
        entry = skip_whitespace(source, end + 1);
        if matches_at(source, b"NULL", entry) {
            if default & ALPHANUMERIC != 0 {
                let mut i = high * 32;
                while i < (high + 1) * 32 {
                    bitmap[i] = 0xff;
                    i += 1;
                }
            }
            entry += b"NULL".len();
        } else {
            assert!(matches_at(source, page_name, entry));
            entry += page_name.len();
            assert!(page_number(source, entry) == high);
            entry += 2;

            declaration = find(source, page_name, declaration) + page_name.len();
            assert!(declaration < dispatch && page_number(source, declaration) == high);
            let mut value = find(source, b"{", declaration) + 1;
            let mut low = 0;
            while low < 256 {
                let (flags, end) = decimal_byte(source, value);
                if flags & ALPHANUMERIC != 0 {
                    bitmap[high * 32 + low / 8] |= 1 << (low & 7);
                }
                low += 1;
                value = end;
                if low < 256 {
                    assert!(source[value] == b',');
                    value += 1;
                }
            }
            assert!(matches_at(source, b"};", value));
            declaration = value + 2;
        }
        entry = skip_whitespace(source, entry);
        assert!(source[entry] == b'}');
        entry = skip_whitespace(source, entry + 1);
        high += 1;
        if source[entry] == b',' {
            entry += 1;
        } else {
            assert!(high == 256);
        }
    }
    assert!(matches_at(source, b"};", skip_whitespace(source, entry)));
    bitmap
}

const fn page_number(source: &[u8], start: usize) -> usize {
    (hex(source[start]) * 16 + hex(source[start + 1])) as usize
}

const fn decimal_byte(source: &[u8], start: usize) -> (u8, usize) {
    let mut i = skip_whitespace(source, start);
    assert!(source[i].is_ascii_digit());
    let mut n = 0;
    while source[i].is_ascii_digit() {
        n = n * 10 + (source[i] - b'0');
        i += 1;
    }
    (n, skip_whitespace(source, i))
}
