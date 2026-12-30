//! 固定时钟与有序策略指纹分别用于本轮评估和跨轮选择比较。
use super::DslTraversalFilter;
use crate::AssertTestValue;
use crate::filter::{FilterInput, parse_filter_expression, should_skip};
use crate::model::{EntryKind, MetadataObservations, StorageTimestamp, TimePrecision};
use crate::traversal::{TraversalCandidate, TraversalFilter};

fn emits(filter: &DslTraversalFilter, seconds: i64) -> bool {
    filter
        .decide(&TraversalCandidate {
            name: "file",
            path: "file",
            kind: EntryKind::File,
            size: Some(1),
            modified: Some(
                StorageTimestamp::new(i128::from(seconds) * 1_000_000_000, TimePrecision::Seconds)
                    .assert_value("timestamp"),
            ),
            metadata: &MetadataObservations::default(),
        })
        .emit
}

#[test]
fn an_anchor_controls_both_include_and_exclude_without_changing_the_selection_key() {
    for (include, exclude, early, late) in [
        (Some("modified < 7d"), None, true, false),
        (None, Some("modified < 7d"), false, true),
    ] {
        let first = DslTraversalFilter::parse(include, exclude)
            .assert_value("filter")
            .with_time_anchor(16 * 86_400);
        let next = DslTraversalFilter::parse(include, exclude)
            .assert_value("filter")
            .with_time_anchor(18 * 86_400);
        assert_eq!(emits(&first, 10 * 86_400), early);
        assert_eq!(emits(&first, 10 * 86_400), early);
        assert_eq!(emits(&next, 10 * 86_400), late);
        assert_eq!(first.selection_key(), next.selection_key());
        assert_ne!(first.resume_key(), next.resume_key());
    }
}

#[test]
fn selection_keys_normalize_spacing_but_preserve_traversal_expression_order() {
    let parse = |value| DslTraversalFilter::parse(Some(value), None).assert_value("filter");
    let first = parse("path == k and name == '*.log'");
    let same = parse("path   ==   k    and    name == '*.log'");
    let reordered = parse("name == '*.log' and path == k");
    assert_eq!(first.selection_key(), same.selection_key());
    assert_ne!(first.selection_key(), reordered.selection_key());
}

pub(super) fn key_at_version(
    include: Option<&str>,
    exclude: Option<&str>,
    version: u8,
) -> [u8; 32] {
    let parse = |text| parse_filter_expression(text).assert_value("filter");
    let mut expected =
        blake3::Hasher::new_derive_key(&format!("data-mover DSL traversal filter v{version}"));
    expected.update(format!("{:?}", include.map(parse)).as_bytes());
    expected.update(&[0]);
    expected.update(format!("{:?}", exclude.map(parse)).as_bytes());
    *expected.finalize().as_bytes()
}

#[test]
fn pruning_hints_do_not_change_the_selection_key() {
    // Captured before caching pruning capability on binary operators.
    let filter =
        DslTraversalFilter::parse(Some("type == file and (size < 2 or type == dir)"), None)
            .assert_value("filter");
    assert_eq!(
        filter.selection_key(),
        &[
            26, 26, 35, 201, 166, 106, 100, 164, 238, 5, 100, 85, 109, 113, 57, 19, 78, 72, 200,
            201, 120, 213, 105, 39, 240, 3, 17, 248, 235, 8, 51, 26
        ]
    );
}

#[test]
fn selection_key_changes_only_for_affected_filter_rules() {
    for (include, exclude, version) in [
        (Some("dir_date == '0000-01-01'"), None, 10),
        (None, Some("dir_date != '0000-02-29'"), 11),
        (Some("dir_date == '0001-01-01'"), None, 10),
        (Some("dir_date <= 20240301 or accessed < 7d"), None, 10),
        (Some("size > 0 and (name == pick or path == k)"), None, 6),
        (Some("path == k or accessed < 7d"), None, 5),
        (Some("dir_date == '1969-12-31T12:00:00'"), None, 10),
        (None, Some("dir_date != '1969-12-31T12:00:00'"), 11),
        (Some("dir_date == 19691231"), None, 10),
        (Some("dir_date < '1969-12-31T12:00:00'"), None, 10),
        (Some("path == k and accessed < 7d"), None, 4),
        (
            Some("(path == k or accessed < 7d) and dir_date <= 20240301"),
            None,
            10,
        ),
        (Some("accessed < 7d and dir_date <= 20240301"), None, 10),
        (Some("dir_date <= 20240301"), Some("name == hidden"), 10),
        (None, Some("name == pick or path == k"), 6),
        (
            None,
            Some("accessed < 7d or (path == 'logs/**' and modified < 30d)"),
            6,
        ),
        (None, Some("name == pick or accessed < 7d"), 4),
        (None, Some("accessed < 7d or path != 'k/**/keep'"), 7),
        (None, Some("path != 'k/**/keep' or accessed < 7d"), 7),
        (None, Some("path != '**/keep'"), 7),
        (Some("path != 'k/**/keep'"), None, 4),
        (None, Some("path != 'k/**'"), 4),
        (None, Some("path != 'k/keep'"), 4),
        (Some("path == k or (accessed < 7d and path == j)"), None, 5),
    ] {
        let filter = DslTraversalFilter::parse(include, exclude).assert_value("filter");
        assert_eq!(
            filter.selection_key(),
            &key_at_version(include, exclude, version),
            "{include:?} {exclude:?}"
        );
    }
}

/// 无过滤遍历沿用 v2 指纹，避免无关任务从头重扫。
#[test]
fn an_unfiltered_traversal_keeps_the_version_two_selection_key() {
    let unfiltered = DslTraversalFilter::parse(None, None).assert_value("filter");
    let mut hasher = blake3::Hasher::new_derive_key("data-mover DSL traversal filter v2");
    hasher.update(b"None");
    hasher.update(&[0]);
    hasher.update(b"None");
    assert_eq!(unfiltered.selection_key(), hasher.finalize().as_bytes());
    assert_ne!(
        unfiltered.selection_key(),
        DslTraversalFilter::parse(Some("size > 0"), None)
            .assert_value("filter")
            .selection_key()
    );
}

#[test]
fn extreme_explicit_clocks_do_not_overflow_relative_time_comparison() {
    let expression = parse_filter_expression("modified > 1d").assert_value("filter");
    let input = |modified_epoch| FilterInput {
        modified_epoch: Some(modified_epoch),
        file_type: Some("file"),
        ..FilterInput::default()
    };
    assert!(!should_skip(Some(&expression), None, input(i64::MIN), Some(i64::MAX)).0);
    assert!(should_skip(Some(&expression), None, input(i64::MAX), Some(i64::MIN)).0);
}

#[test]
fn only_directory_pruning_that_depends_on_atime_refuses_resume() {
    for text in [
        "path == b and accessed < 7d",
        "accessed == 20240501 and path != other",
        "dir_date <= 20240301 and (modified < 1d or accessed > 7d)",
        "type == dir or (path == b and accessed < 7d)",
        "(name == logs or path == b) and (accessed < 7d or type == file)",
        "(path == b and accessed < 7d) or path == c",
    ] {
        let exclude = DslTraversalFilter::parse(None, Some(text)).assert_value("exclude");
        assert!(exclude.resume_key().is_none(), "{text}");
        assert!(
            exclude.with_time_anchor(10).resume_key().is_none(),
            "{text}"
        );
        let include = DslTraversalFilter::parse(Some(text), None).assert_value("include");
        assert!(include.resume_key().is_some(), "{text}");
    }
    for text in [
        "accessed < 7d",
        "name == b and accessed < 7d",
        "path == b and modified < 7d",
        "path == b or accessed < 7d",
        "accessed < 7d or (path == b and modified < 7d)",
        "type == file and path == b and accessed < 7d",
        "(path == b and accessed < 7d) and type != dir",
        "path == b and (type == dir or accessed < 7d)",
        "(type == file and accessed < 7d) or path == b",
    ] {
        let filter =
            DslTraversalFilter::parse(Some("accessed > 2d"), Some(text)).assert_value("filter");
        assert!(filter.resume_key().is_some(), "{text}");
    }
}
