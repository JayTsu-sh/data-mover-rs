#[cfg(test)]
use std::cell::Cell;
use std::collections::HashMap;

use super::{
    CompareOp, FilterASTNode, FilterCondition, FilterExpression, FilterInput, FilterMode,
    MatchAddon, MatchResult, MisMatchAddon,
};

impl FilterCondition {
    // A suffix after ** can still match below a directory whose name misses it.
    fn exclusion_can_flip_below_directory(&self, mode: FilterMode) -> bool {
        matches!(
            (mode, self),
            (FilterMode::Exclude, Self::Path {
                operator: CompareOp::Ne,
                pattern_after_wildcard,
                ..
            }) if !pattern_after_wildcard.is_empty()
        )
    }

    pub(super) fn negate_path_match(
        &self,
        positive: &MatchResult,
        mode: FilterMode,
    ) -> MatchResult {
        match positive {
            MatchResult::Match(MatchAddon::Path | MatchAddon::Mixed) => {
                MatchResult::MisMatch(MisMatchAddon::FullPathNotMatch)
            }
            MatchResult::Match(_) | MatchResult::PartialMatch => {
                MatchResult::MisMatch(MisMatchAddon::Other)
            }
            // A suffix mismatch hides only this directory, even in an exclusion AND.
            MatchResult::MisMatch(MisMatchAddon::Other)
                if self.exclusion_can_flip_below_directory(mode) =>
            {
                MatchResult::PartialMatch
            }
            MatchResult::MisMatch(_) => MatchResult::Match(MatchAddon::Path),
            MatchResult::LazyMatch => MatchResult::LazyMatch,
        }
    }
}

/// One candidate only. A glob that matches any prefix is inherited at every
/// deeper level, even when short-circuiting skipped the matching component.
pub(super) struct PrefixMatches<'a> {
    path: &'a str,
    pub(super) ancestor_depth: Option<usize>,
    first: HashMap<&'a str, Option<usize>>,
}

impl<'a> PrefixMatches<'a> {
    pub(super) fn matches(
        &mut self,
        pattern: &super::PathPatternMatch<'a>,
        prefix: &str,
        depth: usize,
    ) -> bool {
        let hit = *self
            .first
            .entry(pattern.raw_value)
            .or_insert_with(|| super::first_matching_ancestor(self.path, pattern));
        // Full matches see the original spelling. Only inherited matches
        // ignore empty components, just like match_path_with_pattern.
        if prefix.starts_with('/') || prefix.contains("//") {
            hit.is_some_and(|d| d < depth)
                || pattern
                    .pattern
                    .matches_with(prefix, super::GLOB_MATCH_OPTIONS)
        } else {
            hit.is_some_and(|d| d <= depth)
        }
    }

    pub(super) fn inherited(&self, pattern: &str) -> Option<bool> {
        self.first.get(pattern).map(Option::is_some)
    }
}

impl FilterExpression {
    // A failed observation may have left a directory open without visiting its filter.
    // Evaluate the entire expression on the same dated prefix. Neither the child's
    // metadata nor a lazy size match proves anything about the missing parent.
    pub(super) fn evaluate_exclusion(&self, input: &FilterInput<'_>, now: i64) -> MatchResult {
        let Some(path) = input.file_path.filter(|_| self.root.has_date()) else {
            return self.evaluate(input, now, FilterMode::Exclude);
        };
        let path = path.trim_end_matches('/');
        let mut prefixes = PrefixMatches {
            path,
            ancestor_depth: None,
            first: HashMap::new(),
        };
        let mut depth = 0;
        let mut start = 0;
        for (end, _) in path.match_indices('/') {
            let name = &path[start..end];
            start = end + 1;
            depth += usize::from(!name.is_empty());
            if super::extract_date_from_dir_name(name).is_none() {
                continue;
            }
            prefixes.ancestor_depth = Some(depth);
            let parent = FilterInput {
                file_name: Some(name),
                file_path: Some(&path[..end]),
                file_type: Some("dir"),
                extension: Some(super::extension(name)),
                size: None,
                accessed_epoch: None,
                modified_epoch: None,
            };
            if matches!(
                Self::evaluate_recursive(
                    &self.root,
                    &parent,
                    now,
                    FilterMode::Exclude,
                    Some(&mut prefixes)
                ),
                MatchResult::Match(MatchAddon::Path | MatchAddon::Mixed)
            ) {
                return MatchResult::Match(MatchAddon::Path);
            }
        }
        prefixes.ancestor_depth = None;
        Self::evaluate_recursive(
            &self.root,
            input,
            now,
            FilterMode::Exclude,
            Some(&mut prefixes),
        )
    }

    /// Select the newest rule that can affect this pair of ordered expressions.
    /// Before v6, an entry-only decision could skip a path or date subtree constraint.
    pub(crate) fn selection_version(include: Option<&Self>, exclude: Option<&Self>) -> u8 {
        fn visit(node: &FilterASTNode, mode: FilterMode, could_skip: bool) -> u8 {
            match node {
                FilterASTNode::And(pair) => visit(&pair.left, mode, could_skip).max(visit(
                    &pair.right,
                    mode,
                    could_skip || mode == FilterMode::Include,
                )),
                FilterASTNode::Or(pair) if mode == FilterMode::Exclude => {
                    visit(&pair.left, mode, could_skip).max(visit(&pair.right, mode, true))
                }
                // v5 already checked both sides of AND inside include OR branches.
                FilterASTNode::Or(pair) => {
                    let branch = FilterMode::IncludeOrBranch;
                    5.max(visit(&pair.left, branch, could_skip)).max(visit(
                        &pair.right,
                        branch,
                        could_skip,
                    ))
                }
                // Every date condition reads directory names. Old keys can
                // admit impossible dates or lose files under an exclusion.
                FilterASTNode::Condition(FilterCondition::DirDate { .. }) => {
                    if mode == FilterMode::Exclude { 11 } else { 10 }
                }
                FilterASTNode::Condition(condition)
                    if condition.exclusion_can_flip_below_directory(mode) =>
                {
                    7
                }
                FilterASTNode::Condition(_) if could_skip && node.can_prune() => 6,
                FilterASTNode::Condition(_) => 4,
            }
        }
        // An exclude that only hid the directory could bypass the whole include.
        let included = include.map_or(2, |expr| {
            visit(&expr.root, FilterMode::Include, exclude.is_some())
        });
        let excluded = exclude.map_or(2, |expr| visit(&expr.root, FilterMode::Exclude, false));
        included.max(excluded)
    }
}

/// Only positive path matches are inherited by every descendant of a matched directory.
/// A negative path match can become false below it when `**` precedes another component.
pub(super) fn allows_unfiltered_descendants(node: &FilterASTNode) -> bool {
    match node {
        FilterASTNode::Condition(FilterCondition::Path {
            operator: CompareOp::Eq,
            ..
        }) => true,
        FilterASTNode::And(pair) | FilterASTNode::Or(pair) => {
            allows_unfiltered_descendants(&pair.left) && allows_unfiltered_descendants(&pair.right)
        }
        FilterASTNode::Condition(_) => false,
    }
}

#[cfg(test)]
thread_local! {
    pub(super) static PREFIX_CHECKS: Cell<usize> = const { Cell::new(0) };
    pub(super) static EVALUATED_LEAVES: Cell<usize> = const { Cell::new(0) };
}

#[cfg(test)]
mod tests {
    use super::EVALUATED_LEAVES;
    use crate::AssertTestValue;
    use crate::filter::{FilterInput, parse_filter_expression, should_skip};
    use crate::time_util::now_secs;

    fn decision(
        include: &str,
        exclude: Option<&str>,
        path: &str,
        kind: &str,
        modified_epoch: Option<i64>,
    ) -> (bool, bool, bool) {
        let include = parse_filter_expression(include).assert_value("include");
        let exclude = exclude.map(|text| parse_filter_expression(text).assert_value("exclude"));
        should_skip(
            Some(&include),
            exclude.as_ref(),
            FilterInput {
                file_name: path.rsplit('/').next(),
                file_path: Some(path),
                file_type: Some(kind),
                modified_epoch,
                accessed_epoch: None,
                size: Some(0),
                extension: Some(""),
            },
            None,
        )
    }

    #[test]
    fn dated_exclusions_bound_globstar_prefix_work_per_candidate() {
        for depth in [8, 64, 128] {
            let path = "20240501/".repeat(depth) + "x";
            for rule in [
                "path == '**/cache' and dir_date <= 20240301",
                "dir_date <= 20240301 or path == '**/cache'",
                "dir_date >= 20240301 and path == '**/**/cache'",
            ] {
                super::PREFIX_CHECKS.set(0);
                assert!(!decision("type == file", Some(rule), &path, "file", None).0);
                let checks = super::PREFIX_CHECKS.get();
                assert!(checks <= depth, "{depth}: {checks} checks for {rule}");
            }
        }
    }

    #[test]
    fn dated_exclusions_inherit_undated_matches_across_short_circuits() {
        for rule in [
            "dir_date > 20240301 and path == '**/cache'",
            "path == '**/cache' and dir_date > 20240301",
            "(name == 20240501 and path == '**/**/cache') and dir_date > 20240301",
        ] {
            let skip = |path| decision("type == file", Some(rule), path, "file", None).0;
            assert!(skip("20240101/cache/20240501/x"), "{rule}");
            assert!(!skip("20240501/cache/20240101/x"), "{rule}");
            assert!(!skip("20240501/cache/x"), "{rule}");
            assert!(skip("cache/20240501/x"), "{rule}");
        }
    }

    #[test]
    fn directory_short_circuits_skip_branches_that_cannot_prune() {
        let names = "name == '*.csv' or name == '*.txt'";
        let include = format!("type == file and ({names})");
        let exclude = format!("type == dir or ({names})");
        for (include, exclude) in [
            (include.as_str(), None),
            (names, Some(exclude.as_str())),
            (names, Some("type == dir")),
        ] {
            EVALUATED_LEAVES.set(0);
            assert_eq!(
                decision(include, exclude, "k", "dir", None),
                (true, true, true)
            );
            assert_eq!(EVALUATED_LEAVES.get(), 1, "{include}, {exclude:?}");
        }
    }

    #[test]
    fn outer_dates_check_ancestors_but_not_file_names() {
        let include = "dir_date <= 20240301";
        for path in ["20240501/x/recent", "20240501/20240101/recent"] {
            assert!(decision(include, None, path, "file", None).0);
        }
        assert!(!decision(include, None, "20240101/20240501", "file", None).0);
        assert_eq!(
            decision(include, None, "20240501/x", "dir", None),
            (true, false, false)
        );
    }

    #[test]
    fn date_alternative_checks_only_dated_directories_in_the_relative_path() {
        let include = "dir_date <= 20240301 or name == pick";
        for file in ["20240501", "20240101/misc/20240501", "20240501/misc/pick"] {
            assert!(!decision(include, None, file, "file", None).0, "{file}");
        }
        for file in ["20240501/misc/old", "20240101/20240501/old"] {
            assert!(decision(include, None, file, "file", None).0, "{file}");
        }
        assert_eq!(
            decision(include, None, "20240501/misc", "dir", None),
            (true, true, true)
        );
        // An exclude still wins over the independent name match.
        assert!(decision(include, Some("name == pick"), "20240501/pick", "file", None).0);
    }

    #[test]
    fn pre_epoch_date_excludes_prune_the_correct_utc_day() {
        for (op, blocked, allowed) in [
            ("==", "19691231", "19700101"),
            ("!=", "19700101", "19691231"),
        ] {
            let exclude = format!("dir_date {op} '1969-12-31T12:00:00'");
            assert_eq!(
                decision("type == dir", Some(&exclude), blocked, "dir", None),
                (true, false, false)
            );
            assert_eq!(
                decision("type == dir", Some(&exclude), allowed, "dir", None),
                (false, true, true)
            );
        }
    }

    #[test]
    fn lisa3849_exclude_remains_active_below_a_matched_path() {
        let include = "path == k";
        let exclude = Some("name == 123.txt");
        assert_eq!(
            decision(include, exclude, "k", "dir", None),
            (false, true, true)
        );
        assert!(decision(include, exclude, "k/123.txt", "file", None).0);
        assert!(!decision(include, exclude, "k/top.txt", "file", None).0);
    }

    #[test]
    fn lisa3849_missing_directory_time_does_not_disable_child_filtering() {
        let include = "path == k and modified > 7d";
        assert_eq!(
            decision(include, None, "k", "dir", None),
            (false, true, true)
        );
        let now = now_secs();
        assert!(!decision(include, None, "k/old.txt", "file", Some(now - 30 * 86_400)).0);
        assert!(decision(include, None, "k/new.txt", "file", Some(now - 86_400)).0);
    }

    #[test]
    fn mixed_or_keeps_child_filtering_and_path_ancestor_matching() {
        let include = "path == k or name == '*.pdf'";
        assert_eq!(
            decision(include, None, "k", "dir", None),
            (false, true, true)
        );
        assert!(!decision(include, None, "k/plain.txt", "file", None).0);
        assert!(!decision(include, None, "outside.pdf", "file", None).0);
        assert!(decision(include, None, "outside.txt", "file", None).0);
    }

    #[test]
    fn positive_path_combinations_preserve_subtree_admission() {
        for include in [
            "path == k",
            "path == k and path == '**'",
            "path == k or path == elsewhere",
            "(path == k and path == '**') or path == elsewhere",
        ] {
            assert_eq!(
                decision(include, None, "k", "dir", None),
                (false, true, false),
                "{include}"
            );
        }
    }

    #[test]
    fn positive_paths_inherit_ancestors_when_globstars_match_zero_segments() {
        for include in ["path == 'k/**/a'", "path == 'k/**/**/a'", "path == '**/a'"] {
            let exclude = Some("name == blocked");
            assert_eq!(
                decision(include, exclude, "k/a", "dir", None),
                (false, true, true),
                "{include}"
            );
            assert!(
                !decision(include, exclude, "k/a/allowed", "file", None).0,
                "{include}"
            );
            assert!(
                decision(include, exclude, "k/a/blocked", "file", None).0,
                "{include}"
            );
        }
    }

    #[test]
    fn negated_globstar_excludes_prune_only_proven_subtrees() {
        let exclude = "path != 'k/**/keep'";
        let check = |path, text| decision("type == dir", Some(text), path, "dir", None);
        assert_eq!(check("k/a", exclude), (true, true, true));
        assert_eq!(check("k/a/keep", exclude), (false, true, true));
        assert_eq!(check("unrelated", exclude), (true, false, false));
        // An independent positive path exclusion still prunes the subtree.
        for text in [
            "path != 'k/**/keep' or path == k",
            "path == k or path != 'k/**/keep'",
        ] {
            assert_eq!(check("k/a", text), (true, false, false));
        }
    }

    #[test]
    fn negative_path_with_a_wildcard_must_recheck_descendants() {
        let include = "path != 'k/**/blocked'";
        assert_eq!(
            decision(include, None, "k/a", "dir", None),
            (false, true, true)
        );
        assert!(decision(include, None, "k/a/blocked", "file", None).0);
        assert!(!decision(include, None, "k/a/allowed", "file", None).0);
    }

    #[test]
    fn positive_and_negative_path_combinations_keep_child_filtering() {
        for include in [
            "path == k and path != 'k/**/blocked'",
            "path == k or path != 'k/**/blocked'",
            "path != 'k/**/blocked' or path == elsewhere",
        ] {
            assert_eq!(
                decision(include, None, "k/a", "dir", None),
                (false, true, true),
                "{include}"
            );
        }
    }

    #[test]
    fn subtree_admission_gate_preserves_file_and_pruned_directory_decisions() {
        assert_eq!(
            decision("path == k", Some("name == blocked"), "k/file", "file", None),
            (false, false, false)
        );
        assert_eq!(
            decision("path == k", Some("name == blocked"), "other", "dir", None),
            (true, false, false)
        );
        assert_eq!(
            decision("path == k", Some("path == k"), "k", "dir", None),
            (true, false, false)
        );
    }
}
