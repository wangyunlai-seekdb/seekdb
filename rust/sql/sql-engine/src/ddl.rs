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

use parser::{DatabaseDefinitionSyntax, IndexKind, IndexMethod, IndexParserPropertyKind, Node, NodeKind, TableIndexSource, TableMutationSyntax, TableNameSyntax};

pub use binding::ddl::CreateIndex;
use catalog_metadata::column_history::{ColumnDefinition, ColumnKind};
use catalog_metadata::fulltext::{ParserSettings, ROWKEY_DOCUMENT_NAME, DOCUMENT_ROWKEY_NAME, document_word_name};
use fulltext_analysis::{AnalyzerConfig, Parser, ParserPropertyValue};

use crate::{StatementError, TableReference};

pub enum DdlStatement<'sql> {
    CreateTable(CreateTable<'sql>),
    DropTables { relations: Vec<TableReference<'sql>>, if_exists: bool },
    CreateIndex(CreateIndex<'sql>),
    DropIndex { table: TableReference<'sql>, name: &'sql [u8] },
    CreateDatabase { name: &'sql [u8], if_not_exists: bool },
}

/// Resolve the native DDL shape before invoking the catalog publisher.
pub(crate) fn prepare_ddl<E>(node: &Node) -> Result<Option<DdlStatement<'_>>, StatementError<E>> {
    let ddl = match node.kind() {
        NodeKind::CreateTable => {
            let ddl = binding::ddl::create_table(node).map_err(|error| match error {
                binding::ddl::CreateTableError::Unsupported => StatementError::Unsupported,
                binding::ddl::CreateTableError::InvalidEngine => StatementError::Syntax,
            })?;
            let syntax = ddl.syntax;
            DdlStatement::CreateTable(CreateTable {
                target: TableReference {
                    database: syntax.name.database.map(Node::as_text),
                    name: syntax.name.table.as_text(),
                },
                if_not_exists: syntax.if_not_exists,
                ignored_engines: ddl.ignored_engines,
                elements: syntax.elements,
            })
        }
        NodeKind::DropTable => {
            let Some(TableMutationSyntax::Drop { relations, view: false, temporary: false, if_exists }) =
                node.table_mutation()
            else {
                return Err(StatementError::Unsupported);
            };
            let relations = relations.iter().map(|relation| {
                let name = TableNameSyntax::from_relation(relation);
                TableReference { database: name.database.map(Node::as_text), name: name.table.as_text() }
            }).collect();
            DdlStatement::DropTables { relations, if_exists }
        }
        NodeKind::CreateIndex => DdlStatement::CreateIndex(
            binding::ddl::create_index(node).ok_or(StatementError::Unsupported)?,
        ),
        NodeKind::DropIndex => {
            let syntax = node.drop_index().ok_or(StatementError::Unsupported)?;
            DdlStatement::DropIndex {
                table: TableReference {
                    database: syntax.table.database.map(Node::as_text),
                    name: syntax.table.table.as_text(),
                },
                name: syntax.index.as_text(),
            }
        }
        NodeKind::CreateDatabase => {
            let Some(DatabaseDefinitionSyntax::Create { name, if_not_exists, options }) =
                node.database_definition()
            else {
                return Err(StatementError::Unsupported);
            };
            if !options.is_empty() {
                return Err(StatementError::Unsupported);
            }
            DdlStatement::CreateDatabase { name, if_not_exists }
        }
        _ => return Ok(None),
    };
    Ok(Some(ddl))
}

pub struct CreateTable<'sql> {
    pub target: TableReference<'sql>,
    pub if_not_exists: bool,
    pub ignored_engines: Vec<&'sql [u8]>,
    elements: &'sql [Node],
}

pub struct CreateTableElements {
    pub columns: Vec<ColumnDefinition>,
    pub indexes: Vec<InlineIndex>,
}

pub struct InlineIndex {
    pub name: Vec<u8>,
    pub slot: usize,
    pub kind: InlineIndexKind,
}

pub enum InlineIndexKind {
    Ordinary,
    Fulltext(ParserSettings),
}

impl CreateTable<'_> {
    /// Bind column and inline index declarations after the caller authorizes the target.
    pub fn bind_elements<E>(&self) -> Result<CreateTableElements, StatementError<E>> {
        let (indexes, columns): (Vec<_>, Vec<_>) = self.elements.iter()
            .partition(|element| matches!(element.table_index_source(), Some(TableIndexSource::Explicit(_))));
        let fulltext = indexes.iter().any(|element| {
            matches!(element.table_index_source(), Some(TableIndexSource::Explicit(index)) if index.kind == IndexKind::Fulltext)
        });
        let columns = binding::ddl::bind_table_columns(columns, fulltext).map_err(|error| match error {
            binding::ddl::ColumnError::Unsupported => StatementError::Unsupported,
            binding::ddl::ColumnError::UnknownColumn => StatementError::UnknownColumn,
        })?;
        let indexes = bind_inline_indexes(&indexes, &columns)?;
        Ok(CreateTableElements { columns, indexes })
    }
}

fn bind_inline_indexes<E>(elements: &[&Node], columns: &[ColumnDefinition]) -> Result<Vec<InlineIndex>, StatementError<E>> {
    use catalog_metadata::name_matches;

    let mut indexes = Vec::<InlineIndex>::new();
    for element in elements {
        let Some(TableIndexSource::Explicit(index)) = element.table_index_source() else {
            return Err(StatementError::Unsupported);
        };
        let mut keys = index.columns();
        let key = keys.next().ok_or(StatementError::Unsupported)?;
        if index.method != IndexMethod::Default || index.partition.is_some() || keys.len() != 0
            || key.prefix.is_some() || key.explicit_direction
        {
            return Err(StatementError::Unsupported);
        }
        let column = key.plain_name.ok_or(StatementError::Unsupported)?;
        let name = index.name.or((index.kind == IndexKind::Fulltext).then_some(column))
            .filter(|name| !name.is_empty() && name.len() <= 64 && !name.contains(&0))
            .ok_or(StatementError::Unsupported)?;
        if indexes.iter().any(|other| name_matches(false, &other.name, name)) {
            return Err(StatementError::DuplicateIndex);
        }
        let slot = columns.iter().position(|item| item.visible && name_matches(false, &item.name, column))
            .ok_or(StatementError::UnknownColumn)?;
        let kind = match index.kind {
            IndexKind::Normal if index.options.is_empty() && columns[slot].key_position == 0
                && columns[slot].data_type.supports_native_index_key()
                && columns.iter().all(|column| column.visible) => InlineIndexKind::Ordinary,
            IndexKind::Fulltext if columns[slot].data_type == ColumnKind::Utf8mb4 => {
                InlineIndexKind::Fulltext(bind_fulltext_options(index.options)?)
            }
            _ => return Err(StatementError::Unsupported),
        };
        indexes.push(InlineIndex { name: name.to_vec(), slot, kind });
    }
    // Auxiliary tables share the same persisted index-name namespace.
    let fulltext = indexes.iter().filter(|index| matches!(index.kind, InlineIndexKind::Fulltext(_)));
    if fulltext.clone().next().is_some() && indexes.iter().any(|index| {
        name_matches(false, &index.name, ROWKEY_DOCUMENT_NAME) || name_matches(false, &index.name, DOCUMENT_ROWKEY_NAME)
    }) {
        return Err(StatementError::DuplicateIndex);
    }
    for item in fulltext {
        let private_name = document_word_name(&item.name);
        if indexes.iter().any(|index| name_matches(false, &index.name, &private_name)) {
            return Err(StatementError::DuplicateIndex);
        }
    }
    Ok(indexes)
}

fn bind_fulltext_options<E>(options: &[Node]) -> Result<ParserSettings, StatementError<E>> {
    use IndexParserPropertyKind as Property;

    let mut parser = None;
    let mut properties = None;
    let mut local = false;
    for option in options {
        match option.kind() {
            NodeKind::ParserName if parser.is_none() => {
                parser = Some(Parser::parse(option.index_parser_name())
                    .map_err(|_| StatementError::InvalidArgument)?);
            }
            NodeKind::ParserProperties if properties.is_none() => properties = Some(option),
            NodeKind::IndexScope if !local && !option.index_option_global() => local = true,
            _ => return Err(StatementError::Unsupported),
        }
    }
    let parser = parser.unwrap_or(Parser::Space);
    let values = properties.into_iter().flat_map(Node::index_parser_properties).map(|property| {
        let name = match property.kind {
            Property::MinTokenSize => "min_token_size",
            Property::MaxTokenSize => "max_token_size",
            Property::NgramTokenSize => "ngram_token_size",
            Property::MinNgramSize => "min_ngram_size",
            Property::MaxNgramSize => "max_ngram_size",
            Property::IkMode => {
                let text = std::str::from_utf8(property.text).map_err(|_| StatementError::InvalidArgument)?;
                return Ok(("ik_mode", ParserPropertyValue::Text(text)));
            }
            Property::StopwordTable | Property::DictTable | Property::QuantifierTable =>
                return Err(StatementError::Unsupported),
        };
        Ok((name, ParserPropertyValue::Integer(property.number)))
    }).collect::<Result<Vec<_>, StatementError<E>>>()?;
    let properties = AnalyzerConfig::ddl_properties(parser, values).map_err(|_| StatementError::InvalidArgument)?;
    Ok(ParserSettings { name: parser.name().as_bytes().to_vec(), properties: properties.into_bytes() })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bind(sql: &[u8]) -> Result<CreateTableElements, StatementError<()>> {
        let parsed = parser::parse(sql, parser::SqlMode::default(), parser::ParseMode::Sql,
            parser::StackBounds { low: 0, high: usize::MAX })
            .map_err(|_| StatementError::Syntax)?;
        let Some(DdlStatement::CreateTable(table)) = prepare_ddl(parsed.root())? else {
            return Err(StatementError::Unsupported);
        };
        table.bind_elements()
    }

    #[test]
    fn inline_fulltext_without_sql_primary_key_preserves_the_text_column() {
        let Ok(table) = bind(b"CREATE TABLE docs(body VARCHAR(200), FULLTEXT(body))") else {
            panic!("inline full-text table should bind");
        };
        let key = &table.columns[0];
        assert_eq!(key.storage.id, catalog_metadata::fulltext::HIDDEN_PRIMARY_KEY);
        assert_eq!(key.key_position, 1);
        assert!(!key.visible);
        let [index] = table.indexes.as_slice() else { panic!("expected one full-text index") };
        assert_eq!(index.name, b"body");
        assert_eq!(table.columns[index.slot].name, b"body");
        let InlineIndexKind::Fulltext(parser) = &index.kind else { panic!("expected a full-text index") };
        assert_eq!(parser.name, b"space");
        assert_eq!(
            AnalyzerConfig::parse(Parser::Space, &parser.properties),
            AnalyzerConfig::parse(Parser::Space, b""),
        );
    }

    #[test]
    fn fulltext_options_remain_bound_to_their_own_index() {
        let Ok(table) = bind(b"CREATE TABLE docs(id INT PRIMARY KEY, title VARCHAR(80), body VARCHAR(200), \
            FULLTEXT KEY title_terms(title) WITH PARSER ngram PARSER_PROPERTIES=(ngram_token_size=3), \
            FULLTEXT KEY body_terms(body) WITH PARSER ik PARSER_PROPERTIES=(ik_mode='max_word'))") else {
            panic!("both valid parser definitions should bind");
        };
        assert!(table.columns[0].visible);
        let [title, body] = table.indexes.as_slice() else { panic!("expected two full-text indexes") };
        let InlineIndexKind::Fulltext(ngram) = &title.kind else { panic!("expected a full-text index") };
        let InlineIndexKind::Fulltext(ik) = &body.kind else { panic!("expected a full-text index") };
        assert_eq!(table.columns[title.slot].name, b"title");
        assert_eq!(ngram.name, b"ngram");
        assert_eq!(ngram.properties, br#"{"ngram_token_size":3}"#);
        assert_eq!(table.columns[body.slot].name, b"body");
        assert_eq!(ik.name, b"ik");
        assert_eq!(ik.properties, br#"{"ik_mode":"max_word"}"#);
    }

    #[test]
    fn invalid_options_and_colliding_auxiliary_names_fail_before_publication() {
        assert!(matches!(
            bind(b"CREATE TABLE docs(id INT PRIMARY KEY, body VARCHAR(200), \
                FULLTEXT INDEX ft(body) WITH PARSER ngram PARSER_PROPERTIES=(ngram_token_size=0))"),
            Err(StatementError::InvalidArgument)
        ));
        assert!(matches!(
            bind(b"CREATE TABLE docs(id INT PRIMARY KEY, body VARCHAR(200), \
                FULLTEXT INDEX ft(body), INDEX ft_fts_doc_word(body))"),
            Err(StatementError::DuplicateIndex)
        ));
        assert!(matches!(
            bind(b"CREATE TABLE docs(id INT PRIMARY KEY, body VARCHAR(200), txt VARCHAR(200), \
                FULLTEXT INDEX ft(body, txt))"),
            Err(StatementError::Unsupported)
        ));
    }
}
