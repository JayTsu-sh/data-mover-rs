//! 访问时间（`accessed`）过滤的解析、求值与缺值语义回归用例。

use super::*;

fn accessed_input(accessed_epoch: Option<i64>) -> FilterInput<'static> {
    FilterInput {
        file_name: Some("a.txt"),
        file_path: Some("a.txt"),
        file_type: Some("file"),
        modified_epoch: Some(0),
        accessed_epoch,
        size: Some(10),
        extension: Some("txt"),
    }
}

#[test]
fn test_parse_accessed_absolute_and_relative() {
    for expr in [
        "accessed > \"2025-01-15\"",
        "accessed > 20250115",
        "accessed >= 00000101",
        "accessed < 3d",
        "accessed <= 30",
        "accessed < 0.5",
        "accessed == \"2025-01-15\"",
        "accessed != '2025-01-15'",
    ] {
        assert!(
            FilterExpression::parse(expr).is_ok_and(|e| e.referenced_fields().accessed),
            "{expr}"
        );
    }
    for expr in [
        "accessed == 3d",
        "accessed != 3",
        "accessed > 12h",
        "accessed > 3days",
        "accessed > -7d",
        "accessed > 20251345",
        "accessed > 020250101",
        "accessed > 1e3",
    ] {
        assert!(FilterExpression::parse(expr).is_err(), "{expr}");
    }
}

#[test]
fn accessed_equality_uses_utc_days_across_the_unix_epoch() {
    for (epoch, day) in [(-1, "19691231"), (0, "19700101")] {
        for date in ["19691231", "19700101"] {
            for (op, expected) in [("==", day == date), ("!=", day != date)] {
                let text = format!("accessed {op} {date}");
                let expr = FilterExpression::parse(&text).assert_value("absolute date");
                assert_eq!(
                    evaluate_filter(&expr, &accessed_input(Some(epoch)), 0, FilterMode::Include),
                    MatchResult::from_bool(expected),
                    "{text} at {epoch}"
                );
            }
        }
    }
}

#[test]
fn test_accessed_absolute_evaluation() {
    let expr = FilterExpression::parse("accessed >= \"2025-01-15\"")
        .assert_value("Failed to parse expression");
    let target_epoch = date_to_epoch(2025, 1, 15, 0, 0, 0);
    let now_epoch = now_secs();

    assert_eq!(
        evaluate_filter(
            &expr,
            &accessed_input(Some(target_epoch)),
            now_epoch,
            FilterMode::Include
        ),
        MatchResult::Match(MatchAddon::NonPath)
    );
    assert_eq!(
        evaluate_filter(
            &expr,
            &accessed_input(Some(target_epoch - 86_400)),
            now_epoch,
            FilterMode::Include
        ),
        MatchResult::MisMatch(MisMatchAddon::Other)
    );
    // 条目无 atime（如未观察 / 不支持的后端）→ LazyMatch，与 modified 缺失时一致
    assert_eq!(
        evaluate_filter(&expr, &accessed_input(None), now_epoch, FilterMode::Include),
        MatchResult::LazyMatch
    );
    // 绝对日期等值按 UTC 日比较
    let eq = FilterExpression::parse("accessed == 20250115").assert_value("parse");
    assert_eq!(
        evaluate_filter(
            &eq,
            &accessed_input(Some(target_epoch + 86_399)),
            now_epoch,
            FilterMode::Include
        ),
        MatchResult::Match(MatchAddon::NonPath)
    );
    assert_eq!(
        evaluate_filter(
            &eq,
            &accessed_input(Some(target_epoch + 86_400)),
            now_epoch,
            FilterMode::Include
        ),
        MatchResult::MisMatch(MisMatchAddon::Other)
    );
}

#[test]
fn test_accessed_relative_days_evaluation() {
    let now_epoch = 1_800_000_000;
    let expr = FilterExpression::parse("accessed < 1").assert_value("parse");
    assert_eq!(
        evaluate_filter(
            &expr,
            &accessed_input(Some(now_epoch - 3600)),
            now_epoch,
            FilterMode::Include
        ),
        MatchResult::Match(MatchAddon::NonPath)
    );
    assert_eq!(
        evaluate_filter(
            &expr,
            &accessed_input(Some(now_epoch - 2 * 86_400)),
            now_epoch,
            FilterMode::Include
        ),
        MatchResult::MisMatch(MisMatchAddon::Other)
    );
    let expr_d = FilterExpression::parse("accessed > 7d").assert_value("parse");
    assert_eq!(
        evaluate_filter(
            &expr_d,
            &accessed_input(Some(now_epoch - 8 * 86_400)),
            now_epoch,
            FilterMode::Include
        ),
        MatchResult::Match(MatchAddon::NonPath)
    );
    assert_eq!(
        evaluate_filter(
            &expr_d,
            &accessed_input(None),
            now_epoch,
            FilterMode::Include
        ),
        MatchResult::LazyMatch
    );
    // 补零天数保持相对天数语义
    let leading_zero = FilterExpression::parse("accessed < 00000101").assert_value("parse");
    assert_eq!(
        evaluate_filter(
            &leading_zero,
            &accessed_input(Some(now_epoch - 86_400)),
            now_epoch,
            FilterMode::Include
        ),
        MatchResult::Match(MatchAddon::NonPath)
    );
    assert!(leading_zero.has_relative_time_condition());
}

#[test]
fn test_accessed_missing_atime_never_proves_exclusion() {
    let now_epoch = 1_800_000_000;
    let exclude = FilterExpression::parse("accessed > 1d").assert_value("parse");
    // 黑名单缺少 atime 时该叶不命中，不能证明排除
    assert_eq!(
        evaluate_filter(
            &exclude,
            &accessed_input(None),
            now_epoch,
            FilterMode::Exclude
        ),
        MatchResult::MisMatch(MisMatchAddon::Other)
    );
    assert_eq!(
        should_skip(None, Some(&exclude), accessed_input(None), Some(now_epoch)),
        (false, false, true)
    );
    // AND 不吞掉缺值叶子的不命中
    let and_exclude =
        FilterExpression::parse("accessed > 1d and name == \"*.txt\"").assert_value("parse");
    assert_eq!(
        should_skip(
            None,
            Some(&and_exclude),
            accessed_input(None),
            Some(now_epoch)
        ),
        (false, false, true)
    );
    // OR 的独立分支仍可正常命中
    let or_exclude =
        FilterExpression::parse("accessed > 1d or name == \"*.txt\"").assert_value("parse");
    assert_eq!(
        should_skip(
            None,
            Some(&or_exclude),
            accessed_input(None),
            Some(now_epoch)
        ),
        (true, false, true)
    );
    // 有 atime 且命中时正常排除
    assert_eq!(
        should_skip(
            None,
            Some(&exclude),
            accessed_input(Some(now_epoch - 2 * 86_400)),
            Some(now_epoch)
        ),
        (true, false, true)
    );
}

#[test]
fn test_accessed_has_condition_and_referenced_fields() {
    let expr = FilterExpression::parse("accessed < 3d and name == \"*.txt\"").assert_value("parse");
    assert!(expr.referenced_fields().accessed);
    assert!(expr.has_relative_time_condition());
    assert!(!expr.referenced_fields().modified);

    let absolute = FilterExpression::parse("accessed >= '2025-01-15'").assert_value("parse");
    assert!(absolute.referenced_fields().accessed);
    assert!(!absolute.has_relative_time_condition());

    let modified = FilterExpression::parse("modified < 3d").assert_value("parse");
    assert!(!modified.referenced_fields().accessed);
    assert!(modified.referenced_fields().modified);

    let combined = FilterExpression::parse("modified < 3d or accessed >= 20250115")
        .assert_value("parse")
        .referenced_fields();
    assert!(combined.modified && combined.accessed);
}

#[test]
fn test_accessed_combined_with_modified_and_path() {
    let now_epoch = 1_800_000_000;
    let match_expr =
        FilterExpression::parse("path == \"dirA\" and accessed < 7d and modified >= 1")
            .assert_value("parse");
    let mut input = accessed_input(Some(now_epoch - 3600));
    input.file_path = Some("dirA/a.txt");
    assert_eq!(
        evaluate_filter(&match_expr, &input, now_epoch, FilterMode::Include),
        MatchResult::Match(MatchAddon::Mixed)
    );
    input.accessed_epoch = Some(now_epoch - 8 * 86_400);
    assert_eq!(
        evaluate_filter(&match_expr, &input, now_epoch, FilterMode::Include),
        MatchResult::MisMatch(MisMatchAddon::Other)
    );
}

#[test]
fn directory_pruning_requires_the_excluded_paths_own_time_evidence() {
    let now = 1_800_000_000;
    for text in [
        "accessed < 7d or (path == 'logs/**' and modified < 30d)",
        "(path == 'logs/**' and modified < 30d) or accessed < 7d",
    ] {
        let exclude = FilterExpression::parse(text).assert_value("parse");
        let decide = |modified_epoch| {
            let input = FilterInput {
                file_name: Some("2024"),
                file_path: Some("logs/2024"),
                file_type: Some("dir"),
                accessed_epoch: Some(now - 86_400),
                modified_epoch,
                ..FilterInput::default()
            };
            should_skip(None, Some(&exclude), input, Some(now))
        };
        assert_eq!(decide(None), (true, true, true), "{text}");
        assert_eq!(decide(Some(now)), (true, false, false), "{text}");
    }
}

#[test]
fn time_fields_advertise_all_comparisons_and_restrict_relative_days() {
    let fields = get_filter_field_definitions();
    for name in ["accessed", "modified"] {
        let field = fields
            .iter()
            .find(|field| field.name == name)
            .assert_value("time field");
        assert_eq!(field.value_type, "duration_or_date");
        let operators: Vec<_> = field.operators.iter().map(|op| op.value).collect();
        assert_eq!(operators, ["==", "!=", ">", "<", ">=", "<="]);
        for op in operators {
            assert!(FilterExpression::parse(&format!("{name} {op} 20240301")).is_ok());
            assert_eq!(
                FilterExpression::parse(&format!("{name} {op} 7d")).is_ok(),
                !matches!(op, "==" | "!=")
            );
        }
    }
}

#[test]
fn date_exclusion_needs_proof_on_one_directory() {
    let input = FilterInput {
        file_path: Some("20240501/20240401/x/a.txt"),
        ..accessed_input(Some(5))
    };
    for (exclude, skip) in [
        ("dir_date == 20240501 and type == dir", true),
        ("dir_date == 20240501 and name == 20240501", true),
        ("dir_date == 20240501 and name == 20240401", false),
        ("dir_date == 20240501 and type == file", false),
        ("dir_date == 20240501 and size > 0", false),
        ("dir_date == 20240501 and accessed < 7d", false),
        (
            "dir_date == 20240501 and (modified < 7d or name == 20240501)",
            true,
        ),
        ("dir_date == 20240501 and dir_date == 20240401", false),
    ] {
        let expr = FilterExpression::parse(exclude).assert_value("parse");
        assert_eq!(
            should_skip(None, Some(&expr), input, Some(10)).0,
            skip,
            "{exclude}"
        );
    }
}
