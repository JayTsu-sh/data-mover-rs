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

#[test]
fn mixed_or_rejects_the_version_three_selection_key() {
    let text = "path == k or accessed < 7d";
    let filter = DslTraversalFilter::parse(Some(text), None).assert_value("filter");
    let expr = parse_filter_expression(text).assert_value("filter");
    let mut old = blake3::Hasher::new_derive_key("data-mover DSL traversal filter v3");
    old.update(format!("{:?}", Some(&expr)).as_bytes());
    old.update(&[0]);
    old.update(b"None");
    assert_ne!(filter.selection_key(), old.finalize().as_bytes());
}

/// 无过滤遍历沿用 v2 指纹：v4 只改变带表达式的求值语义，不能让可续传的无过滤任务重扫。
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
