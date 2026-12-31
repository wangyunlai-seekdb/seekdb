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

//! Borrow operator shapes without traversing filters, samples or bindings.
//! Only the calling rewrite knows which wrappers it can preserve.

use crate::LogicalPlan;
use physical_plan::{
    Operator as Node, PrimaryKeySelection, PrimaryScan, Projection, ProjectionItem as Item,
    ScanAccess,
};
use query::{ColumnRef, Expr, JoinKind, Predicate, RelationIndex, RelationRef, Var};
use sql_types::Oid;

pub(super) fn int4_key(expr: &Expr) -> Option<(usize, u64)> {
    let Expr::Column(ColumnRef::Column(v)) = expr else {
        return None;
    };
    if v.column_type.sql_type.builtin() != Some(Oid::INT4) {
        return None;
    }
    Some((v.relation.0, v.catalog_id()?.0))
}

/// A column of the immediate parent and a local column, in either operand order.
pub(super) fn correlated_columns<'a>(
    left: &'a Expr,
    right: &'a Expr,
) -> Option<(&'a Var, &'a Var)> {
    match (left, right) {
        (
            Expr::OuterColumn {
                levels: 1,
                value: ColumnRef::Column(outer),
            },
            Expr::Column(ColumnRef::Column(inner)),
        )
        | (
            Expr::Column(ColumnRef::Column(inner)),
            Expr::OuterColumn {
                levels: 1,
                value: ColumnRef::Column(outer),
            },
        ) => Some((outer, inner)),
        _ => None,
    }
}

/// Borrow both inputs and all ON conditions of an unlocked join without ON probes.
pub(super) fn logical_join<'a, 'sql>(
    node: &'a LogicalPlan<'sql>,
    expected: JoinKind,
) -> Option<(
    &'a LogicalPlan<'sql>,
    &'a LogicalPlan<'sql>,
    &'a [Predicate],
)> {
    let LogicalPlan::Join {
        left,
        right,
        kind,
        conditions,
        on_probes,
        lock: None,
    } = node
    else {
        return None;
    };
    (*kind == expected && on_probes.is_empty()).then_some((left, right, conditions))
}

/// Only a direct, non-lateral projection without a row-presence marker.
/// Callers decide whether they can preserve a final output mapping.
pub(super) fn inline_projection<'a, 'sql>(
    node: &'a LogicalPlan<'sql>,
) -> Option<(
    &'a LogicalPlan<'sql>,
    &'a [query::TargetEntry<'sql>],
    &'a [usize],
)> {
    let LogicalPlan::Inline {
        input,
        lateral: false,
        row_presence: false,
        ..
    } = node
    else {
        return None;
    };
    let LogicalPlan::Project {
        input,
        columns,
        final_outputs,
        ..
    } = input.as_ref()
    else {
        return None;
    };
    Some((input, columns, final_outputs))
}

/// An unlocked logical scan without TABLESAMPLE or index hints.
/// Rules requiring a particular snapshot, partition set or ONLY check those separately.
pub(super) fn logical_scan<'a, 'sql>(
    node: &'a LogicalPlan<'sql>,
) -> Option<(RelationIndex, &'a RelationRef<'sql>)> {
    match node {
        LogicalPlan::Scan {
            table,
            relation,
            lock: None,
        } if table.sampling.is_none() && table.index_hints.is_none() => Some((*relation, table)),
        _ => None,
    }
}

pub(super) fn scan_at(node: &LogicalPlan<'_>, index: usize) -> bool {
    logical_scan(node).is_some_and(|(relation, _)| relation.0 == index)
}

/// A serial scan of the entire table, with no range or point selection.
pub(super) fn full_scan<T, I>(node: &Node<T, I>) -> Option<&T> {
    match node {
        Node::Scan {
            table,
            access: ScanAccess::Table(PrimaryScan::Serial(PrimaryKeySelection::Full)),
        } => Some(table),
        _ => None,
    }
}

/// A rewrite using the items alone cannot carry a projection's memo slots.
pub(super) fn unmemoized_items(expressions: &Projection) -> Option<&[Item]> {
    match expressions {
        Projection::Expressions {
            items,
            memo_slots: 0,
            ..
        } => Some(items),
        _ => None,
    }
}

pub(super) fn projection<T, I>(node: &Node<T, I>) -> Option<(&Node<T, I>, &[Item])> {
    let Node::Projection { input, expressions } = node else {
        return None;
    };
    Some((input, unmemoized_items(expressions)?))
}
