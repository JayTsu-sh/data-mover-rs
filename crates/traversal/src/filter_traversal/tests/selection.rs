use super::*;

type Expected = SelectionBinding;
const MAINLINE: Expected = Expected::Unchanged;
const CURRENT: Expected = Expected::Current;
const TAGGED: Expected = Expected::Separator;

// These tables check classification only. The public keys and checkpoint
// round trips below and in local_tests use independent, recorded values.
fn binding(filter: &DslTraversalFilter) -> Expected {
    FilterExpression::selection_binding(
        filter.match_expressions.as_ref(),
        filter.exclude_expressions.as_ref(),
    )
}

fn assert_binding(f: &DslTraversalFilter, expected: Expected) {
    assert_eq!(binding(f), expected, "{f:?}");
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
fn mainline_glob_separator_progress_cannot_cross_platforms() {
    let f = filter(Some("name == '*.log'"), None);
    assert_eq!(
        decide(&f, r"a\b.log", EntryKind::File, None, None).0,
        !cfg!(windows)
    );
    // Recorded from d59faa76, independent of the current expression formatter.
    assert_ne!(
        blake3::Hash::from(*f.selection_key()).to_hex().as_str(),
        recorded::LOG_NAMES
    );
}

#[test]
fn mainline_selection_keys_follow_directory_short_circuit_order() {
    for (rule, descends, original) in [
        (
            "type == file and path == keep",
            true,
            recorded::INCLUDE_FILE_THEN_KEEP,
        ),
        (
            "path == keep and type == file",
            false,
            recorded::INCLUDE_KEEP_THEN_FILE,
        ),
    ] {
        let f = filter(Some(rule), Some("type == dir"));
        assert_eq!(
            decide(&f, "drop", EntryKind::Directory, None, None),
            (false, descends, descends)
        );
        assert_eq!(
            blake3::Hash::from(*f.selection_key()).to_hex().as_str() == original,
            descends,
            "{rule}"
        );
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
            for rule in [
                format!("{clause} and path != drop"),
                format!("path != drop and {clause}"),
            ] {
                let f = filter(Some(&rule), None);
                assert_binding(&f, CURRENT);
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
        assert_binding(&f, CURRENT);
    }
}

#[test]
fn directory_field_domains_exclude_impossible_directories() {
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
            assert_eq!(
                decide(&f, "drop", EntryKind::Directory, None, None),
                (false, false, false),
                "{rule}"
            );
            // Plain literals and classes that exclude a backslash are portable.
            if !leaf.contains(['*', '?', '!', '/']) {
                assert_binding(&f, MAINLINE);
            }
        }
        let live = format!("{leaf} or type == dir");
        let f = filter(Some("path == keep"), Some(&live));
        assert_ne!(binding(&f), MAINLINE, "{live}");
    }
}

#[test]
fn directory_field_domains_isolate_possible_directory_matches() {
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
        assert_ne!(binding(&f), MAINLINE, "{rule}");
    }
}

#[test]
fn selection_keys_follow_the_affected_expression_shapes() {
    for (include, exclude, expected) in [
        (None, None, MAINLINE),
        (Some("modified > 7d"), None, MAINLINE),
        (Some("modified == 19700102"), None, MAINLINE),
        (Some("modified >= 19691231"), None, MAINLINE),
        (None, Some("size > 10"), MAINLINE),
        (
            Some("name == a or type == file"),
            Some("path == tmp"),
            MAINLINE,
        ),
        (Some("path == k and name == a"), None, MAINLINE),
        (Some("name == a and path == k"), None, MAINLINE),
        (Some("path == keep"), Some("type != dir"), MAINLINE),
        (Some("path == keep"), Some("path != keep"), MAINLINE),
        (Some("path == keep"), Some("path == drop"), MAINLINE),
        (
            Some("path == keep"),
            Some("type == file and name == tmp"),
            MAINLINE,
        ),
        (
            Some("path == keep"),
            Some("name == tmp and type == file"),
            MAINLINE,
        ),
        (
            Some("path == keep"),
            Some("type == file and name == '*.tmp'"),
            TAGGED,
        ),
        (
            Some("path == keep"),
            Some("name == '*.tmp' and type == file"),
            TAGGED,
        ),
        (Some("modified == 00010101"), None, CURRENT),
        (Some("modified != 19700101"), None, CURRENT),
        (None, Some("modified == 20240101"), MAINLINE),
        (Some("path == k"), Some("modified > 7d"), CURRENT),
        (Some("type == file"), Some("dir_date == 20240101"), CURRENT),
        (Some("dir_date <= 20240301"), None, CURRENT),
        (Some("path == k"), Some("name == tmp"), CURRENT),
        (
            Some("path == keep"),
            Some("path != keep and type == file"),
            MAINLINE,
        ),
        (
            Some("path == keep"),
            Some("type == dir or name == tmp"),
            CURRENT,
        ),
        (Some("path == k or name == a"), None, CURRENT),
        (
            Some("path == k or (name == a and type == dir)"),
            None,
            CURRENT,
        ),
        (
            Some("(name == a and path == k) or path == logs"),
            None,
            CURRENT,
        ),
        (Some("path != '/'"), Some("name == ''"), CURRENT),
        (Some("path != '/'"), Some("path == drop"), CURRENT),
        (
            Some("path == '/'"),
            Some("path == '/' and dir_date == 20240101 and type == file"),
            CURRENT,
        ),
        (
            Some("type == file and (path == keep or path == logs)"),
            None,
            CURRENT,
        ),
        (
            Some("(name == c or path == other) and path != drop"),
            None,
            CURRENT,
        ),
        (Some("path == '[a/]'"), None, CURRENT),
    ] {
        assert_binding(&filter(include, exclude), expected);
    }
}

#[test]
fn glob_separator_mixed_progress_cannot_cross_platforms() {
    for (include, exclude) in [
        ("(name == c or path == other) and path == 'a/b/c'", None),
        (
            "(name == c or path == other) and path != drop",
            Some("path == 'x/y'"),
        ),
        (
            "(name == c or path == other) and path != drop",
            Some("extension == '?'"),
        ),
        ("path == '**/c' or path == other", None),
        ("path == keep", Some("name == 'a*'")),
        ("name == '*'", Some("modified > 7d")),
        ("type == file and path == 'k/*'", Some("type == dir")),
        ("path == 'a//b/c'", None),
        ("path != 'keep/**/c'", Some("dir_date == 20240101")),
        ("path == '[!/]*/*.rs'", None),
    ] {
        assert_binding(&filter(Some(include), exclude), TAGGED);
    }
}

#[test]
fn glob_separator_sensitive_atoms_in_either_list_cannot_share_progress() {
    for field in ["name", "extension", "path"] {
        for pattern in [
            "*.log", "*", "?", "?*", "*?", "*?*", "[!a]", "[A-z]", r"[\]", r"a\b", "a/b", "**/?*",
            "**/keep",
        ] {
            let rule = format!("{field} == '{pattern}'");
            for f in [filter(Some(&rule), None), filter(None, Some(&rule))] {
                assert_binding(&f, TAGGED);
            }
        }
        for pattern in [
            "plain", "[ab]", "[a-z]", r"[!\]", "[?]", "[*]", "**", "**/*", "**/**", "**/**/*",
        ] {
            let rule = format!("{field} == '{pattern}'");
            for f in [filter(Some(&rule), None), filter(None, Some(&rule))] {
                assert_binding(&f, MAINLINE);
            }
        }
    }
}

#[test]
fn directory_field_domains_only_skip_provably_unreachable_conjuncts() {
    for miss in [
        "type == file",
        "type != dir",
        "size < 0",
        "extension == 'a.b'",
        "(type == file and size > 0)",
    ] {
        for rule in [
            format!("{miss} and path == keep"),
            format!("{miss} and (name == ok and path == keep)"),
            format!("size >= 0 and {miss} and path == keep"),
        ] {
            let f = filter(Some(&rule), Some("type == dir"));
            assert_binding(&f, MAINLINE);
            assert_eq!(
                decide(&f, "drop", EntryKind::Directory, None, None),
                (false, true, true)
            );
        }
        let rule = format!("path == keep and {miss}");
        let f = filter(Some(&rule), Some("type == dir"));
        assert_binding(&f, CURRENT);
        assert_eq!(
            decide(&f, "drop", EntryKind::Directory, None, None),
            (false, false, false)
        );
    }
    for left in ["type == dir", "name == drop", "size >= 0", "modified != 7d"] {
        let rule = format!("{left} and path == keep");
        let f = filter(Some(&rule), Some("type == dir"));
        assert_binding(&f, CURRENT);
        assert_eq!(
            decide(&f, "drop", EntryKind::Directory, None, None),
            (false, false, false)
        );
    }
}

// Keys captured from d59faa76, not from the current AST formatter.
#[test]
fn mainline_file_only_exclusions_keep_portable_path_progress() {
    for (rule, original) in [
        (
            "type == file and path == keep",
            recorded::EXCLUDE_FILES_UNDER_KEEP,
        ),
        (
            "type == file and path != keep",
            recorded::EXCLUDE_FILES_OUTSIDE_KEEP,
        ),
        (
            "path == keep and type == file",
            "94c7ce90ec89fd0608e25c892fad89185fa83c1725e84c6e0634d2e9a95f4f2b",
        ),
        (
            "path != keep and type == file",
            "d21418ffc023f8804daef65a74e91d6c00d8d75a9390a07b25dd1f35119d828e",
        ),
        (
            "type == file and path == keep or name == a",
            "0790b47d1d0ced09c9e00a31183a31f06599fbe3cf5a1687e11e6c286a1865df",
        ),
        (
            "type == file and (path == keep or path == logs)",
            "e3685675ab5d15138142fb07eb831220695f7f96c04e56beafea7f3ddbbfeb42",
        ),
    ] {
        let f = filter(None, Some(rule));
        assert_eq!(
            decide(&f, "keep", EntryKind::Directory, None, None),
            (true, true, true)
        );
        assert_eq!(
            blake3::Hash::from(*f.selection_key()).to_hex().as_str(),
            original,
            "{rule}"
        );
    }
    let sensitive = filter(None, Some("type == file and path == '*.log'"));
    assert_binding(&sensitive, TAGGED);
    assert_eq!(
        decide(&sensitive, r"a\b.log", EntryKind::File, None, None).0,
        cfg!(windows)
    );
}

#[test]
fn mainline_root_only_conjunct_cannot_enable_named_directory_pruning() {
    for (include, descends, original) in [
        (
            "name == '' and path == keep",
            true,
            recorded::INCLUDE_EMPTY_NAME_THEN_KEEP,
        ),
        (
            "name == '' and path != '/'",
            false,
            "4d37ca3da7fcb6385b80f7c94fc9cdd5f29751cbb4905e66b570c649d2301615",
        ),
    ] {
        let f = filter(Some(include), Some("type == dir"));
        assert_eq!(
            decide(&f, "", EntryKind::Directory, None, None),
            (false, descends, descends)
        );
        assert_eq!(
            decide(&f, "drop", EntryKind::Directory, None, None),
            (false, true, true)
        );
        assert_eq!(
            blake3::Hash::from(*f.selection_key()).to_hex().as_str() == original,
            descends,
            "{include}"
        );
    }
}

// d59faa76 exclusion keys and whether each rule can retain them.
const EXCLUSION_KEYS: &[(&str, bool, &str)] = &[
    (
        "path == keep or type == dir",
        true,
        "ff2fa381bf67a33661cc9c83285c4264e72d3eebd4726f19cd7282d640cc28f1",
    ),
    (
        "type == dir or path == keep",
        false,
        "a801b6013dc9caf14b65d49c4028614188f2a577de1e3ada1a5b8848a639167c",
    ),
    (
        "type == file or path == keep",
        true,
        "bcc9d0cc496146286335b8d8543d6ff5bbc82164ec218d303090fbf527dc14c8",
    ),
    (
        "path == keep or path == logs",
        true,
        "ed417166bdb1a5bc3ad53818ba4b8e6a79d6a47b8c517715bd6a7eb2670da3e6",
    ),
    (
        "path == keep and path == logs",
        true,
        "5595dd53326bc032cbb31a9e4ed57a49a7e8bd06548fe7ee38dc22ed0731fe4a",
    ),
    (
        "path == keep and type == dir",
        false,
        recorded::EXCLUDE_KEEP_THEN_DIR,
    ),
    (
        "type == dir and path == keep",
        false,
        "786b460381431be96f1f778e3e90c41dffad11d6a157b44f520978362a62a22a",
    ),
    (
        "name == '' and path == keep",
        true,
        "9bb9e0c9e42a23b5074af414a381509421abf605f2e595e668077e0181ecf1f6",
    ),
    (
        "path == keep or name == a",
        true,
        "c288827cbbac51c29139f1309a21f1c0e3f616c0ded0b15839e2c7dddf79ad22",
    ),
    (
        "path == keep or (type == file and path == keep)",
        true,
        "10e7b317fb50675cfedc3fbe5237f92905ebeb4eecf91e63188a38472ceaef7f",
    ),
    (
        "path != '/' and type == dir",
        true,
        "1ff9faa663d599b874d51c001a7735e5cf0ab4afbaab090851f75a83e9fe9816",
    ),
    (
        "type == dir and path != '**'",
        true,
        "704590f8e4903768268544954cd4b3b3f2f561ba0b5aec94a6802a52410954a5",
    ),
    (
        "modified > 7d",
        true,
        "bcacd485222e68fb95d172197a247d9862a9993fffb0f017c6cf4d8a69fe0931",
    ),
    (
        "modified > 7d or type == file",
        true,
        "785152be0d9329b008c5338e16df635d879383d740e03209db83d0d04f0c7cfe",
    ),
    (
        "modified == 20240101",
        true,
        "68bf5b059479a1e7e371491ee775128542feb556e17da17882a075b93912fd4d",
    ),
    (
        "modified > 7d and type == file",
        false,
        "405dcd25818536c27eb712606a02742b92ea582786ab7068f29f0b4df4d203ce",
    ),
    (
        "type == dir and path != keep",
        false,
        "a736773b13a4541a3c4b8bed3dcb442e5cec422aeec3c5296790693f0772cf33",
    ),
    (
        "modified > 7d or path == keep",
        false,
        "57b25b7fc0180e545a98cb9074dc52c3822cd5034d4af66834d474439ed2122b",
    ),
    (
        "path == keep or modified > 7d",
        true,
        "030f904bac39c554425d6bb001bb8bd91bc44fde5583ed97efc06f7e01974313",
    ),
];

// A directory hidden by the left operand may acquire a new pruning proof
// on the right. Reversing the operands can remove that change.
#[test]
fn mainline_exclusion_order_preserves_only_unchanged_subtree_decisions() {
    for &(exclude, compatible, original) in EXCLUSION_KEYS {
        let f = filter(None, Some(exclude));
        assert_eq!(
            blake3::Hash::from(*f.selection_key()).to_hex().as_str() == original,
            compatible,
            "{exclude}"
        );
    }
}

#[test]
fn mainline_universal_left_path_settles_the_whole_exclusion() {
    // The first operand covers every directory, even the unnamed root.
    for (include, exclude, original) in [
        (
            Some("path == keep"),
            "path == '/' or type == dir",
            "3020bf111fb36a8b57d663df1f6202009dc4b5099c4966aaf1d307d7cc6257f0",
        ),
        (
            None,
            "path == '/' or (type == dir and path == keep)",
            "7d786be352c906975fb33705a636533bae4b094746fbf4549b6aff12777efa65",
        ),
        (
            None,
            "path == '**' or type == dir or path == keep",
            "b77129bb51b312eca94b455e5d536b152f708907a5ddc3492f151b95b68fdfaf",
        ),
        (
            Some("path == keep"),
            "path == '**/*' or name == drop",
            "6bcbda55aaa0e546a0ee020c786b2e18f02334d714df9521a75639ebcd78cae0",
        ),
    ] {
        let f = filter(include, Some(exclude));
        assert_eq!(
            blake3::Hash::from(*f.selection_key()).to_hex().as_str(),
            original,
            "{exclude}"
        );
        for path in ["", "keep", "drop"] {
            assert_eq!(
                decide(&f, path, EntryKind::Directory, None, None),
                (false, false, false)
            );
        }
    }
    assert_binding(&filter(None, Some("type == dir or path == '/'")), CURRENT);
    assert_binding(&filter(None, Some("type == dir and path == '/'")), CURRENT);
    assert_binding(
        &filter(None, Some("path == '/' or name == '*.log'")),
        TAGGED,
    );
}

#[test]
fn mainline_excluded_paths_cannot_be_pruned_twice() {
    for (include, exclude, expected) in [
        ("path != keep", "path == keep or type == dir", MAINLINE),
        ("path == keep", "path != keep or type == dir", MAINLINE),
        (
            "path != keep",
            "path == keep or name == drop or type == dir",
            MAINLINE,
        ),
        (
            "path == keep and type == file",
            "path != keep or type == dir",
            MAINLINE,
        ),
        ("path != keep", "type == dir or path == keep", CURRENT),
        ("path == keep", "type == dir or path != keep", CURRENT),
        ("path != keep", "path == drop or type == dir", CURRENT),
        ("path == keep", "path != drop or type == dir", CURRENT),
        (
            "path != keep and path == keep",
            "path == keep or type == dir",
            CURRENT,
        ),
        (
            "path != keep",
            "path == keep and type == file or type == dir",
            CURRENT,
        ),
        ("path != keep", "path == keep or name == '*.log'", TAGGED),
    ] {
        assert_binding(&filter(Some(include), Some(exclude)), expected);
    }
}

#[test]
fn mainline_time_range_shares_one_missing_observation() {
    for (rule, original, emit_file) in [
        (
            "modified >= '2024-01-01' and modified < '2024-07-01'",
            "17094739aa1e579de81c563fa82f489cdae85f4db1f2e66a695d36626dfd5ff8",
            true,
        ),
        (
            "modified > 7d and modified < 30d",
            "7efc9f0b97f5cc76ef9e531fc16978d02b0ca857171836a93f17d605dceaf0c3",
            true,
        ),
        (
            "(modified > 7d and modified < 30d) or type == file",
            "630a62b46daea7bd86e476026098c712eeef7003348ab1b91ecdd475f6782a5d",
            false,
        ),
    ] {
        let f = filter(None, Some(rule));
        assert_eq!(
            blake3::Hash::from(*f.selection_key()).to_hex().as_str(),
            original,
            "{rule}"
        );
        assert_eq!(
            decide(&f, "keep", EntryKind::Directory, None, None),
            (true, true, true)
        );
        assert_eq!(decide(&f, "item", EntryKind::File, None, None).0, emit_file);
    }
    for rule in [
        "modified == 19700101 and modified < 20240201",
        "type == file and (modified > 7d and modified < 30d)",
        "(modified > 7d or type == file) and modified < 30d",
    ] {
        assert_binding(&filter(None, Some(rule)), CURRENT);
    }
}

#[test]
fn mainline_component_path_disjunction_has_no_local_misses_on_named_directories() {
    let rule = "path != '[a-z]' or path == a";
    let f = filter(Some(rule), None);
    assert_eq!(
        blake3::Hash::from(*f.selection_key()).to_hex().as_str(),
        "d5d466de23f842ffcff60386ec25de846fbf535d29f3eb04f723c14c649cb418"
    );
    for (path, expected) in [
        ("", (false, true, true)),
        ("a", (true, true, true)),
        ("b", (false, false, false)),
        ("keep", (true, true, true)),
    ] {
        assert_eq!(decide(&f, path, EntryKind::Directory, None, None), expected);
    }
    for other in [
        "path == a or path != '[a-z]'",
        "path != a or path != b",
        "(path == keep and path != drop) or path == a",
    ] {
        assert_binding(&filter(Some(other), None), MAINLINE);
    }
    for other in [
        "path != '[a-z]' or path != '/'",
        "path != '[a-z]' or name == a",
    ] {
        assert_binding(&filter(Some(other), None), CURRENT);
    }
    assert_binding(&filter(Some(rule), Some("type == dir")), CURRENT);
    assert_binding(
        &filter(Some("path != '[a-z]' or path == '*'"), None),
        TAGGED,
    );
}
