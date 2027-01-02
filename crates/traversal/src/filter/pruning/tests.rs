use crate::AssertTestValue;
use crate::filter::{FilterInput, parse_filter_expression, should_skip};
use crate::time_util::now_secs;

#[test]
fn directory_field_domains_compare_glob_atoms_with_actual_names() {
    let atoms = [
        "", "*", "?", "[!/]", "[!*]", "[!z-*]", "[!z-]", "[-A]", "[!z-a]", "[!/-/]", "[!]]",
        "[*/]", "[!a-z]", "a", "**/",
    ];
    let names = [
        "a", "A", "0", "z", "*", "-", "]", ".", "猫", "ab", "xyz", r"\",
    ];
    for left in atoms {
        for right in atoms {
            for suffix in ["", "*"] {
                let pattern = format!("{left}{right}{suffix}");
                let Ok(glob) = glob::Pattern::new(&pattern) else {
                    continue;
                };
                for may_be_empty in [false, true] {
                    let all = names
                        .into_iter()
                        .chain(may_be_empty.then_some(""))
                        .all(|s| glob.matches_with(s, crate::filter::GLOB_MATCH_OPTIONS));
                    assert_eq!(
                        super::covers_every_name(&pattern, may_be_empty, std::path::is_separator),
                        all,
                        "{pattern:?}, empty={may_be_empty}"
                    );
                }
            }
        }
    }
}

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
fn directory_field_domains_do_not_restrict_raw_filter_inputs() {
    for (pattern, path) in [("[!\0]*", "\0x"), ("*[!\0]", "x\0")] {
        for suffix in ["", " or path == other"] {
            let include = format!("path == '{pattern}'{suffix}");
            for exclude in [None, Some("type == dir")] {
                assert_eq!(
                    decision(&include, exclude, path, "dir", None),
                    (true, false, false),
                    "{include:?} {exclude:?}"
                );
            }
        }
    }
}

#[test]
fn hidden_directory_keeps_the_full_include_decision_for_descendants() {
    for exclude in [
        "name == drop",
        "path == drop and type == dir",
        "path == 'drop/*'",
    ] {
        for (include, descend) in [
            ("path == keep or path == logs", false),
            ("path == keep or path == 'drop/*'", true),
            ("path == keep or name == pick", true),
            ("path == keep or modified > 7d", true),
            ("path == drop", true),
            ("path == keep or path == 'logs/**/archive'", false),
            ("path == 'drop/**/archive' or path == keep", true),
        ] {
            assert_eq!(
                decision(include, Some(exclude), "drop", "dir", None),
                (true, descend, descend),
                "{include}, {exclude}"
            );
        }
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

#[test]
fn long_modified_numbers_cannot_fall_back_to_relative_days() {
    for value in [
        "202401010",
        "000000000",
        "20240101000000000000",
        "20230229",
        "00000007",
    ] {
        for quoted in [value.to_owned(), format!("'{value}'")] {
            assert!(
                matches!(
                    parse_filter_expression(&format!("modified > {quoted}")),
                    Err(crate::error::StorageError::InvalidFilterExpression(_))
                ),
                "{quoted}"
            );
        }
    }
    for (value, relative) in [
        ("20240229", false),
        ("00010101", false),
        ("0000007", true),
        ("7d", true),
        ("20240101d", true),
        ("0.5", true),
    ] {
        let rule = parse_filter_expression(&format!("modified > {value}")).assert_value("modified");
        assert_eq!(rule.has_relative_time_condition(), relative, "{value}");
    }
}

#[test]
fn prefix_checks_preserve_empty_object_key_segments() {
    // Empty segments occupy positions without supplying ancestor names.
    for (path, exclude, expected) in [
        ("/", "path == 'a/*'", (true, true, true)),
        (
            "//keep/b/20240101/20240501",
            "path == keep and dir_date == 20240101",
            (true, false, false),
        ),
        ("a//b/child", "path == 'a/b'", (false, true, true)),
        ("a//b/child", "path == 'a//b'", (true, false, false)),
        ("a//b", "path == 'a/*/**/c'", (false, true, true)),
        ("a//b", "path == 'a/*/*/c'", (false, true, true)),
        (
            "a//b/20240101/20240501",
            "path == 'a//b' and dir_date <= 20240301",
            (true, false, false),
        ),
        (
            "a//b/20240101/20240501",
            "path != '*/a' and dir_date <= 20240301",
            (false, true, true),
        ),
        (
            "//20240101/20240501",
            "path != '*/a' and dir_date <= 20240301",
            (false, true, true),
        ),
    ] {
        assert_eq!(
            decision("type == dir", Some(exclude), path, "dir", None),
            expected,
            "{path} {exclude}"
        );
    }
}

#[test]
fn date_proofs_must_hold_at_one_ancestor_without_borrowing_metadata() {
    for (rule, path, prune) in [
        (
            "path != 'a//b' and dir_date <= 20240301",
            "a/b/20240101/20240601",
            true,
        ),
        (
            "path != '/a' and dir_date <= 20240301",
            "a/20240101/20240601",
            true,
        ),
        (
            "path != '名/*/ok' and dir_date <= 20240301",
            "名/20240101/no/20240601",
            false,
        ),
        (
            "path != '名/*/ok' and dir_date <= 20240301",
            "名/20240101/no/20240229/20240601",
            true,
        ),
        (
            "path != '名/*/ok' and dir_date <= 20240301",
            "名/20240101/ok/20240229/20240601",
            false,
        ),
        (
            "dir_date >= 20240301 and dir_date <= 20240331",
            "20240101/20240501/20240601",
            false,
        ),
        (
            "dir_date >= 20240301 and dir_date <= 20240331",
            "20240101/20240310/20240601",
            true,
        ),
        (
            "dir_date <= 20240301 and path == '*/mid'",
            "20240101/mid/20240601",
            false,
        ),
        (
            "path == '**/mid' and dir_date <= 20240301",
            "a/mid/20240101/20240601",
            true,
        ),
        (
            "path != 'a/**/mid' and dir_date <= 20240301",
            "a/20240101/mid/20240601",
            false,
        ),
        (
            "path != 'a/**/mid' and dir_date <= 20240301",
            "b/20240101/20240601",
            true,
        ),
        (
            "(dir_date <= 20240301 and size == 0) or name == x",
            "20240101/20240601",
            false,
        ),
        (
            "dir_date <= 20240301 and modified < 7d",
            "20240101/20240601",
            false,
        ),
    ] {
        let actual = decision("type == dir", Some(rule), path, "dir", Some(now_secs()));
        assert_eq!(actual, (prune, !prune, !prune), "{rule} {path}");
    }
}

#[test]
fn concurrent_date_ranges_keep_interior_dates_local_to_each_candidate() {
    let rule = parse_filter_expression(
        "(dir_date >= 20240101 and dir_date != 20240301 and dir_date <= 20240601) or name == pick",
    )
    .assert_value("date range");
    std::thread::scope(|scope| {
        for worker in 0..4 {
            let rule = &rule;
            scope.spawn(move || {
                let cases = [
                    ("20240101/20240301/20240601/plain", true),
                    ("20240101/20240229/20240601/plain", false),
                    ("20240101/20240301/20240601/pick", false),
                    ("20240101/20240701/20240601/plain", true),
                ];
                for i in 0..256 {
                    let (path, skip) = cases[(worker + i) % cases.len()];
                    let input = FilterInput {
                        file_path: Some(path),
                        file_name: path.rsplit('/').next(),
                        file_type: Some("file"),
                        ..FilterInput::default()
                    };
                    assert_eq!(
                        should_skip(Some(rule), None, input, Some(1_800_000_010)).0,
                        skip,
                        "{path}"
                    );
                }
            });
        }
    });
}

#[test]
fn directory_field_domains_check_class_complements_and_unicode_ranges() {
    for (pattern, possible) in [
        ("[!\u{1}-\u{10ffff}]", false),
        ("[!0-\u{10ffff}\u{1}-.]", false),
        ("[!b-\u{10ffff}\u{1}-ZQ-\u{60}]", true),
        ("[!\u{1}-\u{d7ff}\u{e000}-\u{10ffff}]", false),
        ("[!\u{1}-\u{10fffe}]", true),
        ("[!z-a]", true),
    ] {
        for extension in [false, true] {
            assert_eq!(
                super::possible_component(pattern, extension, extension),
                possible,
                "{pattern:?}"
            );
        }
    }
    for (class, covers) in [
        ("[\u{1}-\u{10ffff}]", true),
        ("[\u{e000}-\u{10ffff}\u{1}-\u{d7ff}z-a]", true),
        ("[b-\u{10ffff}\u{1}-b\u{1}-Z]", true),
        ("[0-\u{10ffff}\u{1}-.]", true),
        ("[b-\u{10ffff}\u{1}-\u{60}]", false),
        ("[\u{1}-\u{10fffe}]", false),
        ("[!z-*]", true),
        ("[!*/]", false),
    ] {
        for pat in [format!("{class}*"), format!("*{class}")] {
            assert_eq!(
                super::covers_every_name(&pat, false, super::unavailable_in_class),
                covers && !cfg!(windows),
                "{pat:?}"
            );
            assert!(!super::covers_every_name(
                &pat,
                true,
                super::unavailable_in_class
            ));
        }
    }
}

#[test]
fn unpaired_date_quotes_return_a_filter_error() {
    for field in ["dir_date", "modified"] {
        for value in [
            "7'd",
            "7\"d",
            "'7\"d'",
            "'7'd'",
            "20240231'd",
            "'",
            "\"",
            "'20240229",
            "20240229\"",
            "'20240229\"",
        ] {
            let rule = format!("{field} > {value}");
            assert!(
                matches!(
                    parse_filter_expression(&rule),
                    Err(crate::error::StorageError::InvalidFilterExpression(_))
                ),
                "{rule}"
            );
        }
    }
}

#[test]
fn directory_field_domains_keep_date_evidence_after_a_type_miss() {
    let rule = "type == file and dir_date <= 20240301";
    for (path, descend) in [("20240501", false), ("20240101", true), ("drop", true)] {
        assert_eq!(
            decision(rule, None, path, "dir", None),
            (true, descend, descend),
            "{path}"
        );
    }
    assert_eq!(
        decision(
            "type == file and (path == keep and dir_date <= 20240301)",
            None,
            "drop",
            "dir",
            None
        ),
        (true, false, false)
    );
    assert_eq!(
        decision("type == file and path == keep", None, "drop", "dir", None),
        (true, true, true)
    );
}
