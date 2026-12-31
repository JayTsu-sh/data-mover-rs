use super::{CompareOp, FilterASTNode, FilterCondition, FilterExpression, FilterMode};

impl FilterASTNode {
    // Only consulted on a directory that would otherwise short-circuit.
    pub(super) fn has_directory_date(&self) -> bool {
        match self {
            Self::And(left, right) | Self::Or(left, right) => {
                left.has_directory_date() || right.has_directory_date()
            }
            Self::Condition(condition) => matches!(condition, FilterCondition::DirDate { .. }),
        }
    }
}

impl FilterExpression {
    /// A skipped subtree can already be behind a saved cursor. Select by expression
    /// shape, even for branches that happened to short-circuit on the last scan.
    pub(crate) fn selection_version(include: Option<&Self>, exclude: Option<&Self>) -> u8 {
        fn visit(node: &FilterASTNode, mode: FilterMode, path_version: u8) -> u8 {
            match node {
                // Either operand can now provide the OR's subtree decision.
                FilterASTNode::Or(left, right) => visit(left, mode, 5).max(visit(right, mode, 5)),
                FilterASTNode::And(left, right) => {
                    let version = if mode == FilterMode::Exclude {
                        path_version.max(4)
                    } else {
                        path_version
                    };
                    visit(left, mode, version).max(visit(right, mode, version))
                }
                FilterASTNode::Condition(FilterCondition::DirDate { .. }) => 5,
                FilterASTNode::Condition(FilterCondition::Path {
                    operator: CompareOp::Ne,
                    pattern_after_wildcard,
                    ..
                }) if mode == FilterMode::Exclude && !pattern_after_wildcard.is_empty() => {
                    path_version.max(4)
                }
                FilterASTNode::Condition(FilterCondition::Path { .. }) => path_version,
                FilterASTNode::Condition(FilterCondition::Modified { .. })
                    if mode == FilterMode::Exclude =>
                {
                    3
                }
                FilterASTNode::Condition(_) => 2,
            }
        }
        let included = include.map_or(2, |e| visit(&e.root, FilterMode::Include, 2));
        let excluded = exclude.map_or(2, |e| visit(&e.root, FilterMode::Exclude, 2));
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
        FilterASTNode::And(left, right) | FilterASTNode::Or(left, right) => {
            allows_unfiltered_descendants(left) && allows_unfiltered_descendants(right)
        }
        FilterASTNode::Condition(_) => false,
    }
}

#[cfg(test)]
mod selection_matrix;

#[cfg(test)]
mod tests {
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
                size: Some(0),
                extension: Some(""),
            },
            None,
        )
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
    fn a_rejected_date_directory_still_blocks_transparent_files() {
        // Files have no directory date and would otherwise satisfy the first branch.
        for rule in [
            "dir_date <= 20240301 or name == pick",
            "name == pick or dir_date <= 20240301",
        ] {
            assert_eq!(
                decision(rule, None, "20240501", "dir", None),
                (true, true, true)
            );
            assert!(decision(rule, None, "20240501/misc/plain", "file", None).0);
            assert!(!decision(rule, None, "20240501/misc/pick", "file", None).0);
            assert!(!decision(rule, None, "20240101/plain", "file", None).0);
        }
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

    #[test]
    fn directory_calendar_rejects_impossible_days_but_accepts_leap_days() {
        for value in [
            "20240231",
            "230229",
            "19000229",
            "2024-04-31",
            "2024-03-01T24:00:00",
        ] {
            assert!(
                parse_filter_expression(&format!("dir_date == '{value}'")).is_err(),
                "{value}"
            );
        }
        for (parent, skip) in [
            ("20240231", false),
            ("bad_230229", false),
            ("19000229", false),
            ("2024-04-31", false),
            ("20000229", true),
            ("240229", true),
            ("20240231_2024-02-29", true),
            ("2024-04-31_20240229", true),
        ] {
            let path = format!("{parent}/plain");
            assert_eq!(
                decision("dir_date < 19000101", None, &path, "file", None).0,
                skip,
                "{path}"
            );
        }
    }

    #[test]
    fn directory_equality_uses_utc_days_before_the_epoch() {
        for (op, same, later) in [("==", false, true), ("!=", true, false)] {
            let rule = format!("dir_date {op} '1969-12-31T12:00:00' or type == dir");
            for (path, skip) in [("19691231/plain", same), ("19700101/plain", later)] {
                assert_eq!(
                    decision(&rule, None, path, "file", None).0,
                    skip,
                    "{rule} {path}"
                );
            }
        }
    }
}
