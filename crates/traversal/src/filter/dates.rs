//! Date facts belong to one candidate, including when filters are shared by workers.
use std::cell::OnceCell;
use std::collections::HashMap;

use super::{
    CompareOp, FilterASTNode, FilterCondition, FilterExpression, FilterInput, FilterMode,
    MatchAddon, MatchResult, MisMatchAddon, extract_date_from_dir_name,
};

pub(super) struct Evaluation<'a> {
    pub(super) input: FilterInput<'a>,
    pub(super) now_epoch: i64,
    current: OnceCell<Option<i64>>,
    include: Option<&'a FilterExpression>,
    ancestors: Option<AncestorDates<'a>>,
}

struct AncestorDates<'a> {
    starts: HashMap<(&'a str, CompareOp), Option<usize>>,
    bounds: Option<(i64, i64)>,
    // Only != can reject an interior date while accepting both endpoints.
    days: Vec<i64>,
    parent: &'a str,
    remaining: std::str::Split<'a, char>,
    offset: usize,
    keep_days: bool,
}

impl<'a> Evaluation<'a> {
    pub(super) fn new(
        input: FilterInput<'a>,
        now_epoch: i64,
        include: Option<&'a FilterExpression>,
    ) -> Self {
        Self {
            input,
            now_epoch,
            include,
            current: OnceCell::new(),
            ancestors: None,
        }
    }

    fn ancestor_dates(&mut self) -> &mut AncestorDates<'a> {
        self.ancestors.get_or_insert_with(|| {
            let parent = self
                .input
                .file_path
                .and_then(|p| p.trim_end_matches('/').rsplit_once('/'))
                .map_or("", |(parent, _)| parent);
            AncestorDates {
                parent,
                remaining: parent.split('/'),
                offset: 0,
                starts: HashMap::new(),
                bounds: None,
                days: Vec::new(),
                keep_days: self
                    .include
                    .is_some_and(|e| e.root.has_date_operator(Some(CompareOp::Ne))),
            }
        })
    }

    // Reuse a positive glob lookup from the exclusion proof. No lookup means
    // the normal matcher must still check all ancestors.
    pub(super) fn cached_ancestor_match(&self, pattern: &str) -> Option<bool> {
        self.ancestors
            .as_ref()?
            .starts
            .get(&(pattern, CompareOp::Eq))
            .map(Option::is_some)
    }

    pub(super) fn excluded_by_ancestor(&mut self, root: &'a FilterASTNode) -> bool {
        let dates = self.ancestor_dates();
        while let Some((end, day)) = dates.next_day() {
            if root.excludes_subtree_at(dates.parent, end, day, &mut dates.starts) {
                return true;
            }
        }
        false
    }

    pub(super) fn evaluate_dir_date(
        &mut self,
        operator: CompareOp,
        epoch: i64,
        mode: FilterMode,
    ) -> MatchResult {
        // An include leaf must satisfy every dated ancestor, even inside OR.
        if mode != FilterMode::Exclude {
            let dates = self.ancestor_dates();
            let matches = |day| matches_date(operator, epoch, day);
            let allowed = if operator == CompareOp::Ne {
                dates.days.iter().copied().all(matches)
            } else {
                dates
                    .bounds
                    .is_none_or(|(lo, hi)| matches(lo) && matches(hi))
            };
            if !allowed || !dates.remaining_match(matches) {
                return MatchResult::MisMatch(MisMatchAddon::FullPathNotMatch);
            }
        }
        if self.input.file_type != Some("dir") {
            return MatchResult::Match(MatchAddon::NonPath);
        }
        match *self
            .current
            .get_or_init(|| self.input.file_name.and_then(extract_date_from_dir_name))
        {
            None => MatchResult::Match(MatchAddon::NonPath),
            Some(day) if matches_date(operator, epoch, day) => MatchResult::Match(MatchAddon::Path),
            Some(_) => MatchResult::MisMatch(MisMatchAddon::FullPathNotMatch),
        }
    }
}

impl AncestorDates<'_> {
    // Stop at the first rejection. A later OR branch checks the accumulated
    // bounds (or individual days for !=) before continuing the same iterator.
    fn next_day(&mut self) -> Option<(usize, i64)> {
        for name in self.remaining.by_ref() {
            let end = self.offset + name.len();
            self.offset = end + 1;
            if let Some(day) = extract_date_from_dir_name(name) {
                self.bounds = Some(
                    self.bounds
                        .map_or((day, day), |(lo, hi)| (lo.min(day), hi.max(day))),
                );
                if self.keep_days {
                    self.days.push(day);
                }
                return Some((end, day));
            }
        }
        None
    }

    fn remaining_match(&mut self, matches: impl Fn(i64) -> bool) -> bool {
        while let Some((_, day)) = self.next_day() {
            if !matches(day) {
                return false;
            }
        }
        true
    }
}

impl FilterASTNode {
    // A failed observation can bypass pruning. Only facts that exclude a whole
    // subtree at the SAME ancestor are inherited. Never synthesize its metadata.
    fn excludes_subtree_at<'a>(
        &'a self,
        parent: &str,
        end: usize,
        day: i64,
        starts: &mut HashMap<(&'a str, CompareOp), Option<usize>>,
    ) -> bool {
        match self {
            Self::And(a, b) => {
                a.excludes_subtree_at(parent, end, day, starts)
                    && b.excludes_subtree_at(parent, end, day, starts)
            }
            Self::Or(a, b) => {
                a.excludes_subtree_at(parent, end, day, starts)
                    || b.excludes_subtree_at(parent, end, day, starts)
            }
            Self::Condition(FilterCondition::DirDate { operator, epoch }) => {
                matches_date(*operator, *epoch, day)
            }
            Self::Condition(
                condition @ FilterCondition::Path {
                    raw_value,
                    operator,
                    ..
                },
            ) => starts
                .entry((raw_value, *operator))
                .or_insert_with(|| condition.first_subtree_match(parent))
                .is_some_and(|start| start <= end),
            Self::Condition(_) => false,
        }
    }
}

impl FilterCondition {
    // Once a path leaf proves a subtree, it holds for all deeper dates.
    // Find its first such prefix once, not a full ancestor scan per date.
    fn first_subtree_match(&self, parent: &str) -> Option<usize> {
        let Self::Path {
            operator,
            pattern,
            pattern_parts,
            ..
        } = self
        else {
            return None;
        };
        let mut ends = parent
            .match_indices('/')
            .map(|(i, _)| i)
            .chain([parent.len()]);
        if *operator == CompareOp::Eq {
            return ends.find(|&i| pattern.matches_with(&parent[..i], super::GLOB_MATCH_OPTIONS));
        }
        // Only a mismatch before the first ** proves an inherited !=.
        let fixed = pattern_parts
            .iter()
            .take_while(|p| p.as_str() != "**")
            .count();
        ends.take(fixed).find(|&i| {
            matches!(
                self.evaluate_path(Some(&parent[..i]), Some("dir"), None),
                MatchResult::Match(MatchAddon::Path)
            )
        })
    }
}

fn matches_date(operator: CompareOp, epoch: i64, day: i64) -> bool {
    match operator {
        CompareOp::Eq => day.div_euclid(86_400) == epoch.div_euclid(86_400),
        CompareOp::Ne => day.div_euclid(86_400) != epoch.div_euclid(86_400),
        CompareOp::Lt => day < epoch,
        CompareOp::Gt => day > epoch,
        CompareOp::Le => day <= epoch,
        CompareOp::Ge => day >= epoch,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::AssertTestValue;
    use crate::filter::parse_filter_expression;

    #[test]
    fn rejecting_a_date_stops_early_and_later_branches_resume_the_scan() {
        let input = FilterInput {
            file_path: Some("20240101/20240501/20240201/plain"),
            file_type: Some("file"),
            ..FilterInput::default()
        };
        for (rule, scanned, skip) in [
            ("dir_date >= 20240301", 1, true),
            ("dir_date >= 20240301 or dir_date <= 20240301", 2, true),
            ("dir_date >= 20240301 or dir_date != 20240101", 1, true),
            ("dir_date >= 20240301 or dir_date != 20240201", 3, true),
            ("dir_date >= 20240301 or dir_date != 20240301", 3, false),
        ] {
            let expr = parse_filter_expression(rule).assert_value("parse dates");
            let mut ctx = Evaluation::new(input, 0, Some(&expr));
            let result = expr.evaluate(&mut ctx, FilterMode::Include);
            assert_eq!(matches!(result, MatchResult::MisMatch(_)), skip, "{rule}");
            assert_eq!(ctx.ancestor_dates().offset, scanned * 9, "{rule}");
        }
    }
}
