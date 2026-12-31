//! 给定同一时刻的包含、排除与下钻决策；不在子表达式中重复读取时钟。
use tracing::trace;

use super::{
    Evaluation, FilterExpression, FilterInput, FilterMode, excluded_entry_decision,
    included_entry_decision, pruning,
};

pub(super) fn trace_input(
    match_expressions: Option<&FilterExpression>,
    exclude_expressions: Option<&FilterExpression>,
    input: FilterInput<'_>,
) {
    trace!(
        "[filter::should_skip:FILTER-ENTRY] 开始检查: 匹配表达式= {:?}, 排除表达式={:?}, name={:?}, path={:?}, type={:?}, modified_epoch={:?}, size={:?}, extension={:?}",
        match_expressions,
        exclude_expressions,
        input.file_name,
        input.file_path,
        input.file_type,
        input.modified_epoch,
        input.size,
        input.extension
    );
}

pub(super) fn decide(
    match_expressions: Option<&FilterExpression>,
    exclude_expressions: Option<&FilterExpression>,
    input: FilterInput<'_>,
    now_epoch: i64,
) -> (bool, bool, bool) {
    let is_dir = input.file_type == Some("dir");
    let mut ctx = Evaluation::new(input, now_epoch, match_expressions);
    if let Some(decision) = exclude(exclude_expressions, &mut ctx, is_dir) {
        // A hidden directory can still be pruned by a date constraint. Only the
        // full include can prove that no other branch admits descendants.
        if decision.1
            && let Some(expr) = match_expressions
            && expr.root.has_directory_date()
            && matches!(
                expr.evaluate(&mut ctx, FilterMode::Include),
                super::MatchResult::MisMatch(super::MisMatchAddon::FullPathNotMatch)
            )
        {
            return (true, false, false);
        }
        return decision;
    }
    if let Some(decision) = include(match_expressions, exclude_expressions, &mut ctx, is_dir) {
        return decision;
    }
    trace!(
        "[filter::should_skip:FILTER-DEFAULT] 无匹配表达式，默认处理: name={:?}, path={:?}, is_dir={}, 保留条目，继续递归",
        input.file_name, input.file_path, is_dir
    );
    (false, is_dir, true)
}

fn exclude<'a>(
    expression: Option<&'a FilterExpression>,
    ctx: &mut Evaluation<'a>,
    is_dir: bool,
) -> Option<(bool, bool, bool)> {
    let expr = expression?;
    // Files already treat every date leaf as true. Only a directory can
    // contradict a date proof made at an ancestor skipped after a failure.
    if is_dir && expr.root.has_directory_date() && ctx.excluded_by_ancestor(&expr.root) {
        return Some((true, false, false));
    }
    let match_result = expr.evaluate(ctx, FilterMode::Exclude);
    trace!(
        "[filter::should_skip:FILTER-EXCLUDE] 黑名单匹配结果: expr={:?}, result={:?}",
        expr, match_result
    );
    excluded_entry_decision(&match_result, is_dir)
}

fn include(
    expression: Option<&FilterExpression>,
    exclude: Option<&FilterExpression>,
    ctx: &mut Evaluation<'_>,
    is_dir: bool,
) -> Option<(bool, bool, bool)> {
    let expr = expression?;
    let match_result = expr.evaluate(ctx, FilterMode::Include);
    trace!(
        "[filter::should_skip:FILTER-MATCH] 白名单匹配结果: expr={:?}, result={:?}, is_dir={}",
        expr, match_result, is_dir
    );
    let (skip_entry, continue_scan, check_children) =
        included_entry_decision(&match_result, is_dir)?;
    let check_children = check_children
        || (is_dir
            && !skip_entry
            && (exclude.is_some() || !pruning::allows_unfiltered_descendants(&expr.root)));
    Some((skip_entry, continue_scan, check_children))
}
