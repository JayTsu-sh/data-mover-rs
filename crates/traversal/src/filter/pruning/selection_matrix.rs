//! Compare DSL traversal with an independent file-level rule on a small fixed tree.
//! The scheduler, pagination and replay are exercised separately in `s3_tests`.
use crate::AssertTestValue;
use crate::filter::{FilterExpression, FilterInput, parse_filter_expression, should_skip};

fn reaches_file(
    include: &FilterExpression,
    exclude: Option<&FilterExpression>,
    file: &str,
    modified: Option<i64>,
) -> bool {
    for end in file
        .match_indices('/')
        .map(|(end, _)| end)
        .chain([file.len()])
    {
        let path = &file[..end];
        let dir = end < file.len();
        let input = FilterInput {
            file_path: Some(path),
            file_name: path.rsplit('/').next(),
            file_type: Some(if dir { "dir" } else { "file" }),
            modified_epoch: modified,
            size: Some(0),
            extension: Some(""),
        };
        let (skip, descend, recheck) =
            should_skip(Some(include), exclude, input, Some(1_800_000_000));
        if !dir {
            return !skip;
        }
        if !descend {
            return false;
        }
        if !recheck {
            return true;
        }
    }
    unreachable!()
}

fn check_paths(include: &str, require_both: bool, exclude: Option<&str>, prune_old: bool) {
    let match_rule = parse_filter_expression(include).assert_value("include");
    let exclude_rule = exclude.map(|s| parse_filter_expression(s).assert_value("exclude"));
    for first in ["other", "keep", "20240501", "20240231", "20240101"] {
        for second in [
            "misc",
            "old",
            "20240501",
            "20240101",
            "2024-04-31",
            "20240229",
        ] {
            // Only May 1 fails the date test. Invalid dates are ordinary names.
            let date_ok = first != "20240501" && second != "20240501";
            let hidden = prune_old && first == "other" && second == "old";
            for name in ["pick", "plain"] {
                let path = format!("{first}/{second}/{name}");
                let selected = first == "other" || name == "pick";
                let allowed = if require_both {
                    selected && date_ok
                } else {
                    selected || date_ok
                };
                for mtime in [None, Some(0), Some(1_799_999_980)] {
                    assert_eq!(
                        reaches_file(&match_rule, exclude_rule.as_ref(), &path, mtime),
                        allowed && !hidden,
                        "{path} {include} {exclude:?} {mtime:?}"
                    );
                }
            }
        }
    }
}

#[test]
fn file_selection_matches_literal_date_and_path_sets() {
    // 8 includes × 7 excludes × 60 paths × 3 timestamp states.
    for either in [
        "path == other or name == pick",
        "name == pick or path == other",
    ] {
        for (op, require_both) in [("and", true), ("or", false)] {
            for include in [
                format!("({either}) {op} dir_date <= 20240301"),
                format!("dir_date <= 20240301 {op} ({either})"),
            ] {
                for exclude in [
                    None,
                    Some("path == 20240501 and type == dir"),
                    Some("modified > 7d and type == dir"),
                ] {
                    check_paths(&include, require_both, exclude, false);
                }
                for exclude in [
                    "(path == '*' and type == dir) or path == 'other/old'",
                    "path == 'other/old' or (path == '*' and type == dir)",
                    "(modified > 7d and type == dir) or path == 'other/old'",
                    "path == 'other/old' or (modified > 7d and type == dir)",
                ] {
                    check_paths(&include, require_both, Some(exclude), true);
                }
            }
        }
    }
}

#[test]
fn every_selected_key_remains_reachable_across_empty_segments() {
    for (pattern, key) in [
        ("a/*/*/c", "a//b/c"),
        ("a//b/c", "a//b/c"),
        ("a/*/**/c", "a//b/c"),
        ("a//**/c", "a//b/c"),
        ("a/*/*/*/c", "a///b/c"),
        ("a//b", "a//b/c"),
        ("[!/]*/*/名/c", "a//名/c"),
        ("*/a/b/c", "/a/b/c"),
        ("a/*/b/*/c", "a//b//c"),
    ] {
        for rule in [
            format!("path == '{pattern}' or path == 'x/y/z'"),
            format!("path == 'x/y/z' or path == '{pattern}'"),
            format!("(name == c and path == '{pattern}') or path == 'x/y/z'"),
        ] {
            let include = parse_filter_expression(&rule).assert_value("include");
            for exclude in [None, Some("name == b"), Some("type == dir")] {
                let hidden = exclude.map(|r| parse_filter_expression(r).assert_value("exclude"));
                assert!(
                    reaches_file(&include, hidden.as_ref(), key, None),
                    "{rule} {exclude:?} {key}"
                );
            }
        }
    }
}

#[test]
fn hidden_directory_only_needs_includes_with_a_subtree_proof() {
    let names = (0..128)
        .map(|i| format!("name == '*.log{i}'"))
        .collect::<Vec<_>>()
        .join(" or ");
    let include = parse_filter_expression(&names).assert_value("name list");
    assert!(!include.can_prune);
    for (text, can_prune) in [
        ("type == dir and size == 0", false),
        ("extension == txt or modified > 7d", false),
        ("path == keep or name == pick", false),
        ("path == keep and name == pick", true),
        ("(name == pick and path == keep) or path == logs", true),
        ("path == keep or dir_date <= 20240101", true),
    ] {
        let expr = parse_filter_expression(text).assert_value("include");
        assert_eq!(expr.can_prune, can_prune, "{text}");
    }
}
