//! Date facts belong to one candidate, including when filters are shared by workers.
use std::cell::OnceCell;
use std::collections::HashMap;

use glob::Pattern;

use super::{
    CompareOp, FilterASTNode, FilterCondition, FilterExpression, FilterInput, FilterMode,
    GLOB_MATCH_OPTIONS, MatchAddon, MatchResult, MisMatchAddon, PathSegment,
    extract_date_from_dir_name,
};

pub(super) struct Evaluation<'a> {
    pub(super) input: FilterInput<'a>,
    pub(super) now_epoch: i64,
    current: OnceCell<Option<i64>>,
    include: Option<&'a FilterExpression>,
    ancestors: Option<AncestorDates<'a>>,
}

struct AncestorDates<'a> {
    starts: HashMap<&'a str, Option<usize>>,
    prefixes: HashMap<&'a str, FixedPrefix>,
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
                prefixes: HashMap::new(),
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
            .get(pattern)
            .map(Option::is_some)
    }

    pub(super) fn excluded_by_ancestor(&mut self, root: &'a FilterASTNode) -> bool {
        let dates = self.ancestor_dates();
        while let Some((end, day)) = dates.next_day() {
            if root.excludes_subtree_at(dates, end, day) {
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
        dates: &mut AncestorDates<'a>,
        end: usize,
        day: i64,
    ) -> bool {
        match self {
            Self::And(a, b) => {
                a.excludes_subtree_at(dates, end, day) && b.excludes_subtree_at(dates, end, day)
            }
            Self::Or(a, b) => {
                a.excludes_subtree_at(dates, end, day) || b.excludes_subtree_at(dates, end, day)
            }
            Self::Condition(FilterCondition::DirDate { operator, epoch }) => {
                matches_date(*operator, *epoch, day)
            }
            Self::Condition(FilterCondition::Path {
                raw_value,
                operator: CompareOp::Ne,
                pattern,
                pattern_parts,
                ..
            }) => dates
                .prefixes
                .entry(raw_value)
                .or_default()
                .disjoint_through(&dates.parent[..end], pattern, pattern_parts),
            Self::Condition(condition @ FilterCondition::Path { raw_value, .. }) => dates
                .starts
                .entry(raw_value)
                .or_insert_with(|| condition.first_subtree_match(dates.parent))
                .is_some_and(|start| start <= end),
            Self::Condition(_) => false,
        }
    }
}

/// Paths are inspected in increasing depth. Remember the next unchecked
/// component so later dates only pay for the intervening names.
#[derive(Default)]
struct FixedPrefix {
    offset: usize,
    depth: usize,
    disjoint: bool,
    names: usize,
}

impl FixedPrefix {
    fn disjoint_through(&mut self, path: &str, pattern: &Pattern, parts: &[PathSegment]) -> bool {
        if self.disjoint || self.offset >= path.len() || self.depth >= parts.len() {
            return self.disjoint;
        }
        for name in path[self.offset..].split('/') {
            let Some(PathSegment(part)) = parts.get(self.depth) else {
                break;
            };
            if part.as_str() == "**" {
                self.depth = parts.len();
                break;
            }
            let end = self.offset + name.len();
            self.depth += 1;
            self.offset = end + 1;
            // Empty names count towards the raw prefix limit, but trimming
            // a trailing slash yields the same directory as the previous step.
            if name.is_empty() {
                continue;
            }
            self.names += 1;
            // At full depth the raw glob decides. A shorter prefix has one
            // component per non-empty name and cannot span extra separators.
            self.disjoint = if self.depth == parts.len() {
                !pattern.matches_with(&path[..end], GLOB_MATCH_OPTIONS)
            } else {
                self.depth != self.names || !part.matches_with(name, GLOB_MATCH_OPTIONS)
            };
            if self.disjoint {
                break;
            }
        }
        self.disjoint
    }
}

impl FilterCondition {
    // A positive glob match holds for all deeper dates.
    // Find its first such prefix once, not a full ancestor scan per date.
    fn first_subtree_match(&self, parent: &str) -> Option<usize> {
        let Self::Path {
            pattern,
            pattern_parts,
            has_double_wildcard,
            ..
        } = self
        else {
            return None;
        };
        let mut ends = parent
            .match_indices('/')
            .map(|(i, _)| i)
            .chain([parent.len()]);
        let matches = |&i: &usize| pattern.matches_with(&parent[..i], GLOB_MATCH_OPTIONS);
        if !has_double_wildcard {
            // Count literal separators outside character classes, including
            // consecutive separators retained by the original object key.
            let names: usize = pattern_parts.iter().map(|p| p.0.as_str().len()).sum();
            return ends.nth(pattern.as_str().len() - names).filter(matches);
        }
        let min = pattern_parts
            .iter()
            .filter(|p| p.0.as_str() != "**")
            .count();
        ends.skip(min.saturating_sub(1)).find(matches)
    }
}

pub(super) fn matches_date(operator: CompareOp, epoch: i64, day: i64) -> bool {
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
    fn negative_prefix_advances_only_to_the_date_being_checked() {
        let pattern = format!("{}ok", "*/".repeat(128));
        let expr =
            parse_filter_expression(&format!("path != '{pattern}' and dir_date >= 20200101"))
                .assert_value("long pattern");
        let path = format!("20240229/{}20240501/{}ok", "a/".repeat(63), "a/".repeat(63));
        let input = FilterInput {
            file_path: Some(&path),
            file_type: Some("dir"),
            ..FilterInput::default()
        };
        let mut ctx = Evaluation::new(input, 0, None);
        let dates = ctx.ancestor_dates();
        for expected in [1, 65] {
            let (end, day) = dates.next_day().assert_value("date");
            assert!(!expr.root.excludes_subtree_at(dates, end, day));
            let prefix = &dates.prefixes[pattern.as_str()];
            assert_eq!((prefix.depth, prefix.offset), (expected, end + 1));
            assert!(!expr.root.excludes_subtree_at(dates, end, day));
            assert_eq!(dates.prefixes[pattern.as_str()].depth, expected);
        }
    }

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
