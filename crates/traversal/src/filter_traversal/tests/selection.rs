use super::*;

#[test]
fn universal_paths_cannot_change_pruning_behind_a_hidden_directory() {
    for pattern in ["/", "**", "**/**", "**/*", "**/**/*"] {
        let positive = format!("path == '{pattern}'");
        let negative = format!("path != '{pattern}'");
        let mixed = format!("{negative} and type == dir");
        for (include, exclude, version) in [
            (positive.as_str(), "type == dir", 2),
            ("path == keep", mixed.as_str(), 4),
            (negative.as_str(), "type == dir", 7),
        ] {
            let f = filter(Some(include), Some(exclude));
            assert_eq!(
                f.selection_key(),
                &key_for_version(&f, version),
                "{include} {exclude}"
            );
        }
    }
}

#[test]
fn name_coverage_preserves_only_compatible_progress() {
    for (pat, base, recursive) in [
        ("*", 2, false),
        ("?*", 2, false),
        ("*?", 2, false),
        ("*?*", 2, false),
        ("[!/]*", 6, false),
        ("*[!/]*", 6, false),
        ("**/?*", 2, true),
        ("**/*?", 2, true),
    ] {
        let positive = format!("path == '{pat}'");
        let negative = format!("path != '{pat}'");
        let hidden = if cfg!(windows) && !recursive { 7 } else { base };
        let mixed = if cfg!(windows) { 7 } else { base.max(4) };
        for (include, exclude, version) in [
            (positive.as_str(), "type == dir", hidden),
            (
                &format!("{positive} or path == logs"),
                "type == dir",
                hidden.max(5),
            ),
            (
                "path == keep",
                &format!("{negative} and type == dir"),
                mixed,
            ),
            (
                "path == keep",
                &format!("type == dir and {negative}"),
                mixed,
            ),
            (&format!("{positive} and path == keep"), "type == dir", 7),
            ("path == keep", &format!("{negative} or type == dir"), 7),
            (negative.as_str(), "type == dir", 7),
        ] {
            let f = filter(Some(include), Some(exclude));
            assert_eq!(
                f.selection_key(),
                &key_for_version(&f, version),
                "{include} {exclude}"
            );
        }
    }
}

#[test]
fn directory_field_domains_apply_to_visible_paths_in_both_lists() {
    for (pattern, version) in [
        (".", 2),
        ("[.][.]", 2),
        ("[.-/].", 6),
        ("**/.", if cfg!(windows) { 7 } else { 2 }),
        ("**/[.][.]", if cfg!(windows) { 7 } else { 2 }),
        ("...", 7),
        (".*", 7),
        ("[.a]", 7),
        (".data-mover-*", 2),
        ("[z-a]", 2),
        ("**/[z-a]", 2),
        ("**/[/-/]", 6),
        ("**/[z-a].data-mover-*", 2),
        ("[/-/]", 6),
        ("**/.data-mover-*", if cfg!(windows) { 7 } else { 2 }),
        ("*.data-mover-*", 7),
    ] {
        let include = format!("path != '{pattern}'");
        let exclude = format!("path == '{pattern}' and type == dir");
        let f = filter(Some(&include), Some("type == dir"));
        assert_eq!(
            f.selection_key(),
            &key_for_version(&f, version),
            "{include}"
        );
        let f = filter(Some("path == keep"), Some(&exclude));
        assert_eq!(
            f.selection_key(),
            &key_for_version(&f, version.max(4)),
            "{exclude}"
        );
    }
    if !cfg!(windows) {
        let include = filter(Some("path == '[!\0]*'"), Some("type == dir"));
        assert_eq!(include.selection_key(), &key_for_version(&include, 2));
        let exclude = filter(
            Some("path == keep"),
            Some("path != '[!\0]*' and type == dir"),
        );
        assert_eq!(exclude.selection_key(), &key_for_version(&exclude, 4));
    }
    for (include, exclude, version) in [
        (
            "path == keep",
            "path == '.data-mover-*' and dir_date == 20240101",
            6,
        ),
        ("path == keep", "path != '.data-mover-*' or type == dir", 5),
        (
            "path == keep",
            "path == '**/**/.data-mover-*' and type == dir",
            7,
        ),
        ("path != '/'", "path == '.data-mover-*' and type == dir", 7),
        ("path != '.data-mover-*' and path == keep", "type == dir", 7),
        ("path != '.data-mover-*' or path == keep", "type == dir", 5),
    ] {
        let f = filter(Some(include), Some(exclude));
        assert_eq!(
            f.selection_key(),
            &key_for_version(&f, version),
            "{include} / {exclude}"
        );
    }
    // Direct callers can still ask about a raw path hidden from listings.
    let raw = filter(Some("path != '.data-mover-*'"), Some("type == dir"));
    assert_eq!(
        decide(&raw, ".data-mover-x", EntryKind::Directory, None, None),
        (false, false, false)
    );
}

#[test]
fn directory_field_domains_follow_relative_days_and_missing_timestamps() {
    for rule in ["modified != 7d", "modified > 1e30", "modified < -1e30"] {
        let f = filter(Some("path == keep"), Some(rule));
        assert_eq!(f.selection_key(), &key_for_version(&f, 3), "{rule}");
        for time in [None, Some(0)] {
            assert_eq!(
                decide(&f, "drop", EntryKind::Directory, None, time),
                (false, false, false)
            );
        }
        let live = filter(
            Some("path == keep"),
            Some(&format!("{rule} or type == dir")),
        );
        assert_eq!(live.selection_key(), &key_for_version(&live, 7));
    }
}

#[test]
fn directory_field_domains_preserve_compatible_progress() {
    let mut impossible = vec![
        "name == ''",
        "name == '[/-/]'",
        "name == '.'",
        "name == '..'",
        "name == '[.]'",
        "name == '[.][.]'",
        "name == '[.-/].'",
        "name == 'a\0*'",
        "name == '[\0]'",
        "extension == '[\0]'",
        "extension == 'a\0'",
        "name > x",
        "name >= x",
        "extension < zip",
        "extension <= zip",
        "name == '.data-mover-stage'",
        "name == '.data-mover-*'",
        "name == '[.]data-mover-*'",
        "name == '.data-mover[-]*'",
        "extension == '[.-/]'",
        "extension == '[z-a]'",
        "size < 0",
        "size > 18446744073709551615",
        "name != '**'",
        "extension != '**'",
        "name != '**/*'",
        "extension != '**/*'",
        "extension != '**/**'",
        "name != '**/**/*'",
        "extension == '*.zip'",
        "extension == 'a.b'",
        "extension == '*[.]zip'",
        "name == '[/]'",
        "extension == '**/[./]'",
    ];
    if !cfg!(windows) {
        impossible.extend([
            "name != '*'",
            "name != '?*'",
            "extension != '*'",
            "name == 'a/b'",
            "extension == 'a/b'",
            "name != '**/?*'",
            "name != '*[!//]'",
            "name != '*[!\0]'",
            "name == '**/.'",
            "name == '**/[.][.]'",
        ]);
    }
    for leaf in impossible {
        for rule in [
            leaf.to_owned(),
            format!("type == file or {leaf}"),
            format!("{leaf} or type == file"),
            format!("type == dir and {leaf}"),
            format!("({leaf} or type == file) and name == drop"),
        ] {
            let f = filter(Some("path == keep"), Some(&rule));
            assert_eq!(f.selection_key(), &key_for_version(&f, 2), "{rule}");
            assert_eq!(
                decide(&f, "drop", EntryKind::Directory, None, None),
                (false, false, false)
            );
        }
        let live = format!("{leaf} or type == dir");
        let f = filter(Some("path == keep"), Some(&live));
        assert_eq!(f.selection_key(), &key_for_version(&f, 7), "{live}");
    }
}

#[test]
fn possible_directory_matches_still_require_isolation() {
    let nested = filter(Some("path == keep"), Some("name == '**/.data-mover-*'"));
    let version = if cfg!(windows) { 7 } else { 2 };
    assert_eq!(nested.selection_key(), &key_for_version(&nested, version));
    for rule in [
        "name == '[.a]'",
        "name == '...'",
        "name == '.*'",
        "name == '..?'",
        "name == '[.][.]*'",
        "name == '[\0a]'",
        "name == 'x.data-mover-*'",
        "name == '*.data-mover-*'",
        "name == '.data-mover'",
        "name == '[.x]data-mover-*'",
        "name != '.data-mover-*'",
        "extension == ''",
        "name == '**/'",
        "extension == '[.-0]'",
        "name == '[!/-/]'",
        "size <= 0",
        "size > 0",
        "size < 1",
        "size >= 18446744073709551615",
        "size == 42",
        "name != 'a*'",
        "extension != '?*'",
        "extension == zip",
        "extension == '[.z]ip'",
        "name == '[a/]*'",
        "name == '**/drop'",
        "extension == '**/zip'",
        "extension != '**/zip'",
        "extension != '**/?*'",
        "name != '**/a*'",
        "name == '**/a'",
        "extension == '*'",
        "type == dir",
        "name == '*'",
    ] {
        let f = filter(Some("path == keep"), Some(rule));
        assert_eq!(f.selection_key(), &key_for_version(&f, 7), "{rule}");
    }
    for leaf in ["name != '?*'", "name == ''"] {
        let root = filter(Some("path != '/'"), Some(leaf));
        assert_eq!(root.selection_key(), &key_for_version(&root, 7));
    }
}

#[test]
fn directory_field_domains_distinguish_single_characters_from_wildcards() {
    for pat in ["[!z-*]", "[!z-a]", "[!z-][-A]*", "[!*]", "[!*/]", "[!z-*]?"] {
        let negative = format!("name != '{pat}'");
        let positive = format!("path == '{pat}'");
        for f in [
            filter(Some("path == keep"), Some(&negative)),
            filter(Some(&positive), Some("type == dir")),
        ] {
            assert_eq!(f.selection_key(), &key_for_version(&f, 7), "{pat}");
            assert_eq!(
                decide(&f, "drop", EntryKind::Directory, None, None),
                (false, false, false),
                "{pat}"
            );
        }
    }
    for pat in ["[!z-*]*", "*[!z-*]", "**/[!z-a]*"] {
        let f = filter(Some("path == keep"), Some(&format!("name != '{pat}'")));
        let version = if cfg!(windows) { 7 } else { 2 };
        assert_eq!(f.selection_key(), &key_for_version(&f, version), "{pat}");
    }
}

#[test]
fn partial_name_filters_still_isolate_changed_counts() {
    for pattern in ["?", "*??", "?*?", "*a*", "[!x]*", "a*", "*.txt"] {
        for (include, exclude) in [
            (format!("path == '{pattern}'"), "type == dir".to_owned()),
            (
                "path == keep".to_owned(),
                format!("path != '{pattern}' and type == dir"),
            ),
        ] {
            let f = filter(Some(&include), Some(&exclude));
            assert_eq!(
                f.selection_key(),
                &key_for_version(&f, 7),
                "{include} {exclude}"
            );
        }
    }
}

const FIXED: u8 = if cfg!(windows) { 13 } else { 8 };
const NEGATED_FIXED: u8 = if cfg!(windows) { 13 } else { 9 };

#[test]
fn recursive_directory_effects_preserve_unaffected_checkpoints() {
    for (include, exclude, version) in [
        ("path == '**/keep'", "type == dir", 2),
        ("path == '**/keep' or path == logs", "type == dir", 5),
        ("path == keep", "path == '**/drop'", 2),
        ("path == keep", "path == '**/drop' or type == symlink", 5),
        ("path == keep", "path == '**/drop' and type == dir", 7),
        ("path == keep", "path == '**/drop' or type == dir", 7),
        ("path == keep", "path != '**/drop'", 7),
        ("path != '*'", "path == '**/drop'", 7),
        ("path == keep", "path == 'drop/**/other'", FIXED),
    ] {
        let f = filter(Some(include), Some(exclude));
        assert_eq!(
            f.selection_key(),
            &key_for_version(&f, version),
            "{include} {exclude}"
        );
    }
}

#[test]
fn prefix_versions_require_a_live_directory_branch() {
    for (include, exclude, version) in [
        ("name != skip", "type == file and path != 'keep/5'", FIXED),
        ("name != skip", "path != 'keep/5' and type == file", FIXED),
        (
            "name != skip",
            "type == file and path == keep and dir_date == 20240101",
            6,
        ),
        (
            "name != skip",
            "dir_date == 20240101 and path == keep and type != dir",
            6,
        ),
        (
            "name != skip",
            "(path != 'keep/5' and type == file) or name == a",
            FIXED,
        ),
        (
            "name != skip",
            "(type == file or type == symlink) and path != 'keep/5'",
            FIXED,
        ),
        (
            "name != skip",
            "type == dir and path != 'keep/5'",
            NEGATED_FIXED,
        ),
        (
            "name != skip",
            "type == file or path != 'keep/5'",
            NEGATED_FIXED,
        ),
        (
            "path == '/'",
            "path == '/' and dir_date == 20240101 and type == file",
            9,
        ),
    ] {
        let f = filter(Some(include), Some(exclude));
        assert_eq!(
            f.selection_key(),
            &key_for_version(&f, version),
            "{include} {exclude}"
        );
    }
}

#[test]
fn directory_effects_bind_only_progress_with_different_semantics() {
    for (include, exclude, version) in [
        ("path == keep", "path != keep", 2),
        ("path == keep", "path == drop", 2),
        (
            "path == keep or path == logs",
            "path != keep or type == symlink",
            5,
        ),
        ("path == keep", "type == file or path != keep", 5),
        ("path == keep", "path != keep and type == file", 4),
        ("path == keep", "path != keep and type == dir", 7),
        ("path == keep", "type == dir and path != keep", 7),
        ("path == keep", "path != keep or type == dir", 7),
        ("path == keep", "path != '**/keep'", 7),
        ("path == keep", "type == dir or path == '/'", 5),
        ("path == keep", "path != '/' and name == drop", 4),
        ("path == '/'", "type == dir", 2),
        ("path != '*'", "path == drop", 7),
        (
            "path == '/'",
            "path == '/' and dir_date == 20240101 and name == never",
            9,
        ),
        ("path == keep", "path == keep and dir_date == 20240101", 9),
        (
            "type == dir",
            "path != 'a/x/*' and dir_date == 20240101",
            NEGATED_FIXED,
        ),
        ("type == dir", "path != '*/a'", NEGATED_FIXED),
        (
            "type == dir",
            "path == 'a/x/*' and dir_date == 20240101",
            FIXED,
        ),
        ("type == dir", "path != keep and dir_date == 20240101", 6),
        (
            "type == dir",
            "path != 'keep/**/c' and dir_date == 20240101",
            NEGATED_FIXED,
        ),
        (
            "type == dir",
            "path != '**/keep' and dir_date == 20240101",
            6,
        ),
    ] {
        let f = filter(Some(include), Some(exclude));
        assert_eq!(
            f.selection_key(),
            &key_for_version(&f, version),
            "{include} {exclude}"
        );
    }
}

#[test]
fn selection_keys_follow_the_affected_expression_shapes() {
    for (include, exclude, version) in [
        (None, None, 2),
        (
            Some("path == keep"),
            Some("type == file and name == '*.tmp'"),
            2,
        ),
        (
            Some("path == keep"),
            Some("name == '*.tmp' and type == file"),
            2,
        ),
        (Some("path == keep"), Some("type != dir"), 2),
        (
            Some("path == keep or path == logs"),
            Some("type == symlink or type == file"),
            5,
        ),
        (Some("path == keep"), Some("type == dir or name == tmp"), 7),
        (
            Some("path == keep"),
            Some("type == file or path == 'keep/tmp'"),
            FIXED,
        ),
        (
            Some("path == keep"),
            Some("type == file and modified == 19700101"),
            7,
        ),
        (Some("path == '**/c'"), None, 2),
        (None, Some("path != '**/c'"), 4),
        (Some("path == 'a/b'"), None, FIXED),
        (Some("path == 'a/*/*/c' or path == x"), None, FIXED),
        (
            Some("path == 'a//b/c' or path == x"),
            Some("name == b"),
            FIXED,
        ),
        (Some("modified > 7d"), None, 2),
        (None, Some("size > 10"), 2),
        (Some("name == a or type == file"), Some("path == tmp"), 2),
        (Some("path == k and name == a"), None, 2),
        (None, Some("modified > 7d and name == '*.tmp'"), 3),
        (Some("name == k"), Some("modified > 7d"), 3),
        (Some("path == k"), Some("modified > 7d"), 7),
        (Some("modified == 00010101"), None, 7),
        (None, Some("modified != 19700101"), 7),
        (Some("modified >= 19691231"), None, 2),
        (Some("modified == 19700102"), None, 2),
        (None, Some("modified == 20240101"), 3),
        (Some("path == k"), Some("name == tmp"), 7),
        (
            Some("path == k and dir_date >= 20200101"),
            Some("name == tmp"),
            5,
        ),
        (Some("type == file"), Some("dir_date == 20240101"), 6),
        (Some("name == a and path == k"), None, 2),
        (Some("path == other or name == a"), None, 5),
        (Some("name == a or dir_date <= 20240301"), None, 5),
        (Some("dir_date <= 20240301"), None, 5),
        (None, Some("dir_date == 20240301"), 6),
        (Some("path == '[!/]*/*.rs'"), None, FIXED),
        (None, Some("path != '[!/]*/*.rs'"), NEGATED_FIXED),
        (Some("(name == a and path == k) or path == logs"), None, 6),
        (
            Some("name == a or (type == dir and (path == k or path == logs))"),
            None,
            6,
        ),
        (Some("path == k or (name == a and type == dir)"), None, 5),
        (None, Some("name == k or path == k"), 5),
        (None, Some("path != 'keep/**/c'"), FIXED),
        (None, Some("type == dir and path == keep"), 4),
        (Some("name == a or path == other"), Some("modified > 7d"), 5),
        (None, Some("modified > 7d or (name == k and path == k)"), 5),
    ] {
        let f = filter(include, exclude);
        assert_eq!(
            f.selection_key(),
            &key_for_version(&f, version),
            "{include:?} {exclude:?}"
        );
    }
}

/// The resume key: the same expressions parsed twice give the same key, any other expression
/// (or the same one as the other kind) another; a relative time stays relative, so parsing it
/// later gives the same key.
#[test]
fn the_resume_key_is_the_parsed_expressions() {
    let key = |filter: &DslTraversalFilter| filter.resume_key().unwrap_or_default();
    let logs = key(&filter(Some("name == \"*.log\""), None));
    assert_eq!(logs, key(&filter(Some("name == \"*.log\""), None)));
    assert_ne!(logs, key(&filter(Some("name == \"*.txt\""), None)));
    assert_ne!(logs, key(&filter(None, Some("name == \"*.log\""))));
    assert_ne!(logs, key(&filter(None, None)));
    let recent = key(&filter(Some("modified < 7d"), None));
    assert_eq!(recent, key(&filter(Some("modified < 7d"), None)));
    assert_ne!(recent, key(&filter(Some("modified < 8d"), None)));
}

#[test]
fn glob_separator_mixed_progress_cannot_cross_platforms() {
    for (include, exclude, version) in [
        ("(name == c or path == other) and path == 'a/b/c'", None, 14),
        (
            "(name == c or path == other) and path != drop",
            Some("path == 'x/y'"),
            14,
        ),
        (
            "(name == c or path == other) and path != drop",
            Some("extension == '?'"),
            14,
        ),
        ("path == '**/c' or path == other", None, 5),
        ("path == keep", Some("name == 'a*'"), 7),
        ("name == '*'", Some("modified > 7d"), 3),
    ] {
        let f = filter(Some(include), exclude);
        let expected = fixture_key(&f, version, Some(cfg!(windows)));
        assert_eq!(f.selection_key(), &expected, "{include} {exclude:?}");
        assert_ne!(
            f.selection_key(),
            &fixture_key(&f, version, Some(!cfg!(windows)))
        );
        assert_ne!(f.selection_key(), &fixture_key(&f, version, None));
    }
    for (rule, version) in [
        ("(name == c or path == other) and path != drop", 14),
        ("path == 'a/b/c'", FIXED),
        ("name == '*'", 2),
    ] {
        let plain = filter(Some(rule), None);
        assert_eq!(plain.selection_key(), &fixture_key(&plain, version, None));
    }
}

#[test]
fn directory_field_domains_complement_ranges_must_leave_a_visible_character() {
    for (pat, live) in [
        ("[!\u{1}-\u{10ffff}]", false),
        ("[!0-\u{10ffff}\u{1}-.]", false),   // only NUL and slash
        ("[!b-\u{10ffff}\u{1}-ZQ-`]", true), // leaves 'a'
        ("[!\u{1}-\u{d7ff}\u{e000}-\u{10ffff}]", false),
        ("[!\u{1}-\u{10fffe}]", true),
        ("[!z-a]", true),
    ] {
        for field in ["name", "extension"] {
            let exclude = format!("{field} == '{pat}'");
            let f = filter(Some("path == keep"), Some(&exclude));
            let version = FilterExpression::selection_version(
                f.match_expressions.as_ref(),
                f.exclude_expressions.as_ref(),
            );
            assert_eq!(version, if live { 7 } else { 2 }, "{exclude:?}");
            if !live {
                assert_eq!(f.selection_key(), &fixture_key(&f, 2, None));
            }
        }
        let rule = format!("path != '{pat}'");
        let f = filter(Some(&rule), Some("type == dir"));
        assert_eq!(
            f.selection_key(),
            &key_for_version(&f, if live { 7 } else { 2 })
        );
    }
}

#[test]
fn directory_field_domains_require_coverage_of_every_listed_character() {
    for (class, covers) in [
        ("[\u{1}-\u{10ffff}]", true),
        ("[\u{e000}-\u{10ffff}\u{1}-\u{d7ff}z-a]", true),
        ("[b-\u{10ffff}\u{1}-b\u{1}-Z]", true),
        ("[0-\u{10ffff}\u{1}-.]", true),
        ("[b-\u{10ffff}\u{1}-`]", false),
        ("[\u{1}-\u{10fffe}]", false),
    ] {
        for pattern in [format!("{class}*"), format!("*{class}")] {
            let version = if covers && !cfg!(windows) { 2 } else { 7 };
            let name = format!("name != '{pattern}'");
            let path = format!("path == '{pattern}'");
            for f in [
                filter(Some("path == keep"), Some(&name)),
                filter(Some(&path), Some("type == dir")),
            ] {
                assert_eq!(
                    f.selection_key(),
                    &key_for_version(&f, version),
                    "{pattern:?}"
                );
            }
            // Even a universal character class needs a nonempty extension.
            let ext = format!("extension != '{pattern}'");
            let f = filter(Some("path == keep"), Some(&ext));
            assert_eq!(f.selection_key(), &key_for_version(&f, 7), "{ext:?}");
        }
    }
}

#[test]
fn mixed_progress_distinguishes_a_missing_timestamp_from_a_local_miss() {
    for time in [
        "modified < 1e30",
        "(modified < 1e30 and modified > -1e30)",
        "(modified < 1e30 or modified > -1e30)",
    ] {
        for clause in [
            format!("({time} or path == keep)"),
            format!("(path == keep or {time})"),
        ] {
            for (rule, version) in [
                (format!("{clause} and path != drop"), 14),
                (format!("path != drop and {clause}"), 5),
            ] {
                let f = filter(Some(&rule), None);
                assert_eq!(f.selection_key(), &key_for_version(&f, version), "{rule}");
                for stamp in [None, Some(0)] {
                    assert_eq!(
                        decide(&f, "drop", EntryKind::Directory, None, stamp),
                        (false, false, false),
                        "{rule}"
                    );
                }
            }
        }
        let rule = format!("{time} and (path == keep or path == logs)");
        let f = filter(Some(&rule), None);
        assert_eq!(f.selection_key(), &key_for_version(&f, 5), "{rule}");
    }
    for (path, version) in [
        ("path == '**/?*'", if cfg!(windows) { 14 } else { 5 }),
        ("path != '**/keep'", 5),
        ("path == '**/keep'", 14),
    ] {
        let rule = format!("{path} and (path == keep or path == logs)");
        let f = filter(Some(&rule), None);
        assert_eq!(f.selection_key(), &key_for_version(&f, version), "{rule}");
    }
}
