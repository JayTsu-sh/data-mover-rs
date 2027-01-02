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

#[test]
fn exclusion_lookups_cannot_change_inherited_includes() {
    for (pat, key) in [
        ("/", "20240501/sub"),
        ("keep", "//keep/20240501/sub"),
        ("*/20240501", "a/20240501/sub"),
        ("**/keep", "a/keep/20240501/sub"),
    ] {
        let path = format!("path == '{pat}'");
        let include = parse_filter_expression(&path).assert_value("include");
        for rule in [
            format!("{path} and dir_date == 20240101"),
            format!("dir_date == 20240101 and {path}"),
        ] {
            let exclude = parse_filter_expression(&rule).assert_value("exclude");
            let input = FilterInput {
                file_path: Some(key),
                file_name: Some("sub"),
                file_type: Some("dir"),
                ..Default::default()
            };
            let guarded = parse_filter_expression(&format!("({rule}) and name == never"))
                .assert_value("guarded");
            assert_eq!(
                should_skip(Some(&include), Some(&guarded), input, None),
                (false, true, true),
                "{rule} {key}"
            );
            assert_eq!(
                should_skip(None, Some(&exclude), input, None),
                (true, true, true),
                "{rule} {key}"
            );
        }
    }
}

#[test]
fn named_prefix_proofs_agree_with_or_without_parent_observation() {
    for (pattern, parent, prune) in [
        ("a/x/*", "a//20240101", true),
        ("a/x/20240101", "a//20240101", true),
        ("a/x/b", "a//b/20240101", true),
        ("a/x/*/*", "a///b/20240101", true),
        ("a/x/b/**/c", "a//b/20240101", true),
        ("keep/**/c", "//20240101", true),
        ("a/x/**/c", "a//b/20240101", true),
        ("a/x/*/c", "a//20240101", true),
        ("a/*/b", "a//b/20240101", false),
        ("a//b", "a//b/20240101", false),
        ("a/*/**/c", "a//20240101", false),
        ("*/a", "a//b/20240101", false),
        ("*/a", "//20240101", false),
        ("a/**/b", "a/20240101", false),
    ] {
        let path = format!("path != '{pattern}'");
        for rule in [
            format!("{path} and dir_date == 20240101"),
            format!("dir_date == 20240101 and {path}"),
        ] {
            let exclude = parse_filter_expression(&rule).assert_value("exclude");
            let decide = |key: &str| {
                should_skip(
                    None,
                    Some(&exclude),
                    FilterInput {
                        file_path: Some(key),
                        file_type: Some("dir"),
                        file_name: key.rsplit('/').next(),
                        ..Default::default()
                    },
                    None,
                )
            };
            let child = format!("{parent}/20240501");
            assert_eq!(decide(&child), (prune, !prune, !prune), "{rule} {child}");
            assert_eq!(decide(parent).1, !prune, "{rule} {parent}");
        }
    }
}

#[test]
fn single_component_proofs_start_at_the_first_eligible_date() {
    for (path, parent, prune) in [
        ("path == '*'", "/keep/20240101", true),
        ("path == keep", "//keep/b/20240101", true),
        ("path == '?'", "///名//20240101", true),
        ("path != drop", "//keep/20240101", true),
        ("path != keep", "//keep/20240101", false),
        ("path == '*'", "/20240101", false),
        ("path == '*'", "20240101", true),
        ("path != '*'", "/20240101", false),
        ("path != keep", "/20240101", true),
        ("path == keep", "/other/keep/20240101", false),
        ("path == '*/keep'", "/keep/20240101", true),
        ("path == '*/keep'", "//keep/20240101", false),
    ] {
        let date = "dir_date == 20240101";
        for rule in [format!("{path} and {date}"), format!("{date} and {path}")] {
            let exclude = parse_filter_expression(&rule).assert_value("exclude");
            let child = format!("{parent}/20240501");
            for key in [parent, child.as_str()] {
                let input = FilterInput {
                    file_path: Some(key),
                    file_name: key.rsplit('/').next(),
                    file_type: Some("dir"),
                    ..Default::default()
                };
                let decision = should_skip(None, Some(&exclude), input, None);
                assert_eq!(decision.1, !prune, "{rule} {key}");
                if key == child {
                    assert_eq!(decision, (prune, !prune, !prune), "{rule} {key}");
                }
            }
        }
    }
}

#[test]
fn recursive_includes_only_need_hidden_directories_with_a_fixed_prefix() {
    for (rule, expected) in [
        ("path == '**/keep'", false),
        ("path == '**/**/keep'", false),
        ("path == '**/keep/f' or path == logs", false),
        ("path == '**/keep' and name == a", false),
        ("path == '**/keep' and path == logs", true),
        ("path == 'keep/**/f'", true),
        ("path != '**/keep'", true),
        ("path == '**/keep' and dir_date >= 20240101", true),
    ] {
        let include = parse_filter_expression(rule).assert_value("include");
        assert_eq!(include.can_prune, expected, "{rule}");
    }
}

#[test]
#[cfg(not(windows))]
fn all_named_components_keep_raw_and_relative_paths_reachable() {
    let hide = parse_filter_expression("type == dir").assert_value("exclude");
    for pat in ["*", "?*", "*?", "*?*", "[!/]*", "*[!/]*"] {
        let positive = parse_filter_expression(&format!("path == '{pat}'")).assert_value("include");
        assert!(!positive.can_prune, "{pat}");
        for first in ["x", ".hidden", "名", "🦀", "two words", r"a\b", "20240101"] {
            for prefix in ["", "/", "//"] {
                let key = format!("{prefix}{first}/sub/file");
                for exclude in [None, Some(&hide)] {
                    assert!(reaches_file(&positive, exclude, &key, None), "{pat} {key}");
                }
            }
        }
    }
}

#[test]
fn glob_separator_respects_real_ancestor_boundaries() {
    for (pattern, file) in [
        (r"a\b/c", "a/b/c"),
        (r"a\b/**/c", "a/b/c"),
        ("a/b/c", r"a\b/c"),
        ("a/b/c", r"a\b\c"),
        ("a/b", r"a\b/extra/c"),
        ("a/b/**/c", r"a\b/c"),
        ("**/a/b", r"parent/a\b/c"),
    ] {
        let rule = format!("path == '{pattern}' or path == 'x/y'");
        let f = parse_filter_expression(&rule).assert_value("include");
        assert_eq!(
            reaches_file(&f, None, file, None),
            cfg!(windows),
            "{rule} {file}"
        );
        let rule = format!("path != '{pattern}'");
        let exclude = parse_filter_expression(&rule).assert_value("exclude");
        let all = parse_filter_expression("type == file").assert_value("files");
        assert_eq!(
            reaches_file(&all, Some(&exclude), file, None),
            cfg!(windows),
            "{rule} {file}"
        );
    }
    // A backslash inside a name cannot create an inheritable directory.
    let f = parse_filter_expression("path == 'a/b'").assert_value("fixed");
    assert!(!reaches_file(&f, None, r"a/b\c/file", None));
}

#[test]
fn glob_separator_preserves_directory_emission_and_failed_parent_proofs() {
    let directory = |rule: &str, path: &str| {
        let exclude = parse_filter_expression(rule).assert_value("exclude");
        should_skip(
            None,
            Some(&exclude),
            FilterInput {
                file_type: Some("dir"),
                file_name: path.rsplit('/').next(),
                file_path: Some(path),
                ..FilterInput::default()
            },
            Some(1_800_000_000),
        )
    };
    for rule in [
        "path != 'a/20240101' and dir_date == 20240101",
        "dir_date == 20240101 and path != 'a/20240101'",
    ] {
        for parent in [r"a/20240101\b", r"a/20240101\b\x", "a/20240101-extra"] {
            assert_eq!(directory(rule, parent), (true, false, false));
            assert_eq!(
                directory(rule, &format!("{parent}/20240501")),
                (true, false, false)
            );
        }
    }
    for path in [r"a\b\c", r"a/b\c"] {
        assert_eq!(directory("path == 'a/b'", path), (false, true, true));
        assert_eq!(directory("path != 'a/b'", path), (true, false, false));
    }
    for path in ["a/b/x", r"a\b/x", r"a/b\x", r"a\b\x"] {
        let same = cfg!(windows) || !path.contains('\\');
        assert_eq!(directory("path == 'a/b/**/c'", path), (false, true, true));
        assert_eq!(directory("path != 'a/b/**/c'", path), (true, same, same));
    }
}

#[test]
fn glob_separator_incremental_proofs_equal_a_fresh_check() {
    use super::super::{FixedPrefix, PathSegment, split_glob_components};
    for pat in [
        "*/x/*", "*/x/?*", "*/x/**/f", "*/x", "*/*/*", "*/x//*/f", "a/x/*/**",
    ] {
        let parts = split_glob_components(pat)
            .into_iter()
            .map(|s| PathSegment(glob::Pattern::new(&s).assert_value("segment")))
            .collect::<Vec<_>>();
        for path in [
            "a//20240101/next",
            "a///20240101/next",
            r"20240301\/20240101/20240501",
            r"20240301\\/20240101/20240501",
            r"a/20240301\/20240101/next",
        ] {
            let mut cursor = FixedPrefix::default();
            for end in path.match_indices('/').map(|(i, _)| i).chain([path.len()]) {
                assert_eq!(
                    cursor.disjoint_through(&path[..end], &parts),
                    FixedPrefix::default().disjoint_through(&path[..end], &parts),
                    "{pat} {path} {end}"
                );
            }
        }
    }
}

#[test]
fn glob_separator_rebuilds_the_same_exclusion_across_dates() {
    for pat in ["*/x/*", "*/x/**/f", "*/x/?*"] {
        let term = format!("path != '{pat}'");
        for rule in [
            format!("{term} and dir_date == 20240101"),
            format!("dir_date == 20240101 and {term}"),
        ] {
            let f = parse_filter_expression(&rule).assert_value("dated negative");
            assert_eq!(
                FilterExpression::selection_version(None, Some(&f)),
                if cfg!(windows) { 13 } else { 9 }
            );
            for path in [r"20240301\/20240101", r"20240301\/20240101/20240501"] {
                let d = should_skip(
                    None,
                    Some(&f),
                    FilterInput {
                        file_path: Some(path),
                        file_type: Some("dir"),
                        file_name: path.rsplit('/').next(),
                        ..FilterInput::default()
                    },
                    Some(0),
                );
                assert_eq!(d, (true, false, false), "{rule} {path}");
            }
        }
    }
}

#[test]
fn glob_separator_empty_components_need_a_name_to_confirm_disjointness() {
    use super::super::{FixedPrefix, PathSegment, split_glob_components};

    for (pat, named_confirms) in [("*/x", false), ("*/x/*", false), ("*/x/**/f", true)] {
        let parts = split_glob_components(pat)
            .into_iter()
            .map(|s| PathSegment(glob::Pattern::new(&s).assert_value("segment")))
            .collect::<Vec<_>>();
        // Exercise the proof itself on every platform, even where the
        // public entry point normalizes away trailing storage separators.
        let mut cursor = FixedPrefix::default();
        for (key, expected) in [
            ("a/", false),
            ("a//", false),
            ("a///", false),
            ("a////b", named_confirms),
        ] {
            assert_eq!(
                cursor.disjoint_through(key, &parts),
                expected,
                "{pat} {key}"
            );
            assert_eq!(
                FixedPrefix::default().disjoint_through(key, &parts),
                expected,
                "{pat} {key}"
            );
        }
        if !cfg!(windows) {
            continue;
        }
        let term = format!("path != '{pat}'");
        for rule in [
            term.clone(),
            format!("{term} and dir_date == 20240101"),
            format!("dir_date == 20240101 and {term}"),
        ] {
            let f = parse_filter_expression(&rule).assert_value("negative");
            let decide = |path: &str| {
                should_skip(
                    None,
                    Some(&f),
                    FilterInput {
                        file_path: Some(path),
                        file_type: Some("dir"),
                        file_name: path.rsplit('/').next(),
                        ..FilterInput::default()
                    },
                    Some(0),
                )
            };
            for count in 2..=4 {
                let parent = format!("20240101{}", "\\".repeat(count));
                assert_eq!(decide(&parent), (true, true, true), "{rule} {parent}");
                let next = format!("{parent}/20240501");
                let expected = if rule == term {
                    (true, !named_confirms, !named_confirms)
                } else {
                    (false, true, true)
                };
                assert_eq!(decide(&next), expected, "{rule} {next}");
                let same = format!("{parent}/20240101");
                assert_eq!(
                    decide(&same),
                    (true, !named_confirms, !named_confirms),
                    "{rule} {same}"
                );
            }
        }
    }
}

#[test]
fn pruning_after_an_alternative_survives_grouping_and_operand_order() {
    let input = FilterInput {
        file_path: Some("drop"),
        file_name: Some("drop"),
        file_type: Some("dir"),
        ..Default::default()
    };
    let hidden = parse_filter_expression("type == dir").assert_value("hidden");
    for group in [
        "(name == extra or path == keep or path == logs)",
        "(path == logs or (path == keep or name == extra))",
        "((path == keep or name == extra) and type == file)",
        "(dir_date == 20240101 or name == extra or path == keep)",
    ] {
        for proof in [
            "path != drop",
            "path == keep",
            "path != '**/drop'",
            "path == 'keep/pick'",
            "path == 'logs/**/a'",
        ] {
            for rule in [
                format!("{group} and {proof}"),
                format!("{proof} and {group}"),
            ] {
                let include = parse_filter_expression(&rule).assert_value("include");
                for exclude in [None, Some(&hidden)] {
                    assert_eq!(
                        should_skip(Some(&include), exclude, input, None),
                        (true, false, false),
                        "{rule}"
                    );
                }
            }
        }
    }
}

#[test]
fn pruning_after_an_alternative_preserves_reachable_descendants() {
    let group = "(name == extra or path == keep)";
    for (rhs, version, reaches) in [
        ("path != drop", 14, false),
        ("path != '[z-a]'", 5, true),
        ("path != '.data-mover-*'", 5, true),
        ("(path != drop or dir_date == 20240101)", 5, true),
        ("(name == extra and path != drop)", 14, false),
        ("path != '**/private'", 14, true),
        ("path == '**/extra'", 5, true),
        ("type == file", 5, true),
        ("dir_date == 20240101", 5, true),
    ] {
        let rule = format!("{group} and {rhs}");
        let f = parse_filter_expression(&rule).assert_value("include");
        assert_eq!(
            reaches_file(&f, None, "drop/y/extra", None),
            reaches,
            "{rule}"
        );
        assert_eq!(
            FilterExpression::selection_version(Some(&f), None),
            version,
            "{rule}"
        );
    }
}

#[test]
fn pruning_after_an_alternative_preserves_listing_short_circuits() {
    let input = FilterInput {
        file_name: Some("drop"),
        file_path: Some("drop"),
        file_type: Some("dir"),
        ..Default::default()
    };
    for rhs in ["[z-a]", ".data-mover-*"] {
        let rule = format!("type == file and (name == extra or path == logs) and path != '{rhs}'");
        let f = parse_filter_expression(&rule)
            .assert_value("include")
            .for_listing();
        assert_eq!(FilterExpression::selection_version(Some(&f), None), 5);
        assert_eq!(should_skip(Some(&f), None, input, None), (true, true, true));

        // A vacuous tail must not erase a complete rejection in an earlier OR.
        let complete =
            format!("type == file and (path == keep or path == logs) and path != '{rhs}'");
        let f = parse_filter_expression(&complete)
            .assert_value("include")
            .for_listing();
        assert_eq!(FilterExpression::selection_version(Some(&f), None), 14);
        assert_eq!(
            should_skip(Some(&f), None, input, None),
            (true, false, false)
        );
    }
}

#[test]
fn glob_separator_outer_and_keeps_a_complete_or_proof_in_either_order() {
    let input = FilterInput {
        file_name: Some("drop"),
        file_path: Some("drop"),
        file_type: Some("dir"),
        ..Default::default()
    };
    let hidden = parse_filter_expression("type == dir").assert_value("exclude");
    for left in [
        "type == file",
        "name == extra",
        "path != 'drop/**/f'",
        "path == '**/keep'",
    ] {
        for right in [
            "(path == keep or path == logs)",
            "(path == 'keep/a' or path == 'logs/**/x')",
        ] {
            for rule in [format!("{left} and {right}"), format!("{right} and {left}")] {
                let f = parse_filter_expression(&rule)
                    .assert_value("include")
                    .for_listing();
                for exclude in [None, Some(&hidden)] {
                    assert_eq!(
                        should_skip(Some(&f), exclude, input, Some(0)),
                        (true, false, false),
                        "{rule}"
                    );
                }
            }
        }
    }
}

#[test]
fn mixed_progress_requires_a_local_miss_and_a_proof_on_the_same_directory() {
    for left in [
        "path == '/'",
        "path != drop",
        "type == dir",
        "size >= 0",
        "path == keep",
    ] {
        for rule in [
            format!("{left} and path == keep and (type == file or name == extra)"),
            format!("{left} and (path == keep and (type == file or name == extra))"),
        ] {
            let f = parse_filter_expression(&rule)
                .assert_value("include")
                .for_listing();
            assert_eq!(
                FilterExpression::selection_version(Some(&f), None),
                2,
                "{rule}"
            );
        }
    }
    for (left, version) in [
        ("path == '/'", 5),
        ("path == '**'", 5),
        ("path != drop", 5),
        ("type == dir", 5),
        ("dir_date == 20240101", 5),
        ("type == file", 14),
        ("(type == dir and name == extra)", 14),
        ("(path == keep or name == extra)", 14),
    ] {
        let rule = format!("{left} and (path == keep or path == logs)");
        let f = parse_filter_expression(&rule)
            .assert_value("include")
            .for_listing();
        assert_eq!(
            FilterExpression::selection_version(Some(&f), None),
            version,
            "{rule}"
        );
    }
    let root =
        parse_filter_expression("path != drop and path != '/' and (type == file or name == extra)")
            .assert_value("include")
            .for_listing();
    assert_eq!(FilterExpression::selection_version(Some(&root), None), 14);
    let raw = parse_filter_expression("path == drop and (path == keep or path == logs)")
        .assert_value("include");
    for (f, path) in [(root, ""), (raw, "/drop")] {
        let input = FilterInput {
            file_name: Some(""),
            file_path: Some(path),
            file_type: Some("dir"),
            ..Default::default()
        };
        assert_eq!(
            should_skip(Some(&f), None, input, None),
            (true, false, false)
        );
    }
}

#[test]
fn calendar_pruning_and_path_globs_disagree_on_invalid_january_names() {
    for (rule, expected) in [
        (
            "path == '**/2024-*'",
            [(true, true), (true, true), (true, true)],
        ),
        (
            "path == '**/2024-01-*'",
            [(true, true), (false, true), (true, true)],
        ),
        (
            "dir_date >= 20240201",
            [(false, false), (true, true), (true, true)],
        ),
    ] {
        let f = parse_filter_expression(rule).assert_value("filter");
        for (dir, (emit, descend)) in ["2024-01-31", "2024-02-29", "2024-01-99"]
            .into_iter()
            .zip(expected)
        {
            let input = FilterInput {
                file_path: Some(dir),
                file_name: Some(dir),
                file_type: Some("dir"),
                ..Default::default()
            };
            let (skip, scan, _) = should_skip(Some(&f), None, input, Some(0));
            assert_eq!((!skip, scan), (emit, descend), "{rule} {dir}");
            assert_eq!(
                reaches_file(&f, None, &format!("{dir}/item"), None),
                emit,
                "{rule} {dir}/item"
            );
        }
    }
}
