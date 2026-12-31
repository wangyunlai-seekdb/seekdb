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

use crate::Ddl;
use catalog::{OperatorClassDefinition, Oid, TableName};

impl<S: catalog_storage::SchemaChange> Ddl<'_, S> {
    pub(crate) fn create_operator(&self, name: TableName<'_>, left: Oid, right: Oid, function: Oid, options: catalog::OperatorOptions<'_>) -> error::Result<()> {
        self.execute(|catalog| Ok(catalog.stage_operator(name, left, right, function, options)?))
    }

    pub(crate) fn create_operator_family(&self, name: TableName<'_>, method: catalog::IndexMethod) -> error::Result<()> {
        self.execute(|catalog| Ok(catalog.create_operator_family(name, method)?))
    }

    pub(crate) fn alter_operator_family(&self, id: Oid, changes: &[catalog::FamilyChange]) -> error::Result<()> {
        self.execute(|catalog| Ok(catalog.alter_operator_family(id, changes)?))
    }

    pub(crate) fn create_operator_class(
        &self,
        name: TableName<'_>,
        def: OperatorClassDefinition,
    ) -> error::Result<()> {
        self.execute(|catalog| Ok(catalog.stage_operator_class(name, def)?))
    }
}
