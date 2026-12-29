// 标准库
use std::fmt;
use std::ops::{BitAnd, BitOr};

// 外部crate
use chrono::{NaiveDate, NaiveTime};
use glob::{MatchOptions, Pattern};
use num_traits::ToPrimitive;
use tracing::trace;

// 内部模块
use crate::time_util::now_secs;
use crate::{Result, error::StorageError};

mod equivalence;
mod pruning;
mod relative_time;
mod resume;
mod selection;

/// glob 匹配选项：`require_literal_separator = true` 确保 `*` 不匹配路径分隔符 `/`，
/// 只有 `**` 才能跨越目录边界。
const GLOB_MATCH_OPTIONS: MatchOptions = MatchOptions {
    case_sensitive: true,
    require_literal_separator: true,
    require_literal_leading_dot: false,
};

/// 比较操作符枚举，替代原来的字符串 operator
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum CompareOp {
    Eq, // "=="
    Ne, // "!="
    Lt, // "<"
    Gt, // ">"
    Le, // "<="
    Ge, // ">="
}

impl CompareOp {
    fn matches_type(self, actual: &str, expected: &str) -> bool {
        match self {
            Self::Eq => actual == expected,
            Self::Ne => actual != expected,
            _ => false,
        }
    }
}

/// 时间条件（`modified` / `accessed`）的值类型
#[derive(Debug, Clone)]
enum TimeValue {
    /// 相对天数（如 3d, 30, 0.5）
    RelativeDays(f64),
    /// 绝对时间点（Unix epoch seconds）
    AbsoluteEpoch(i64),
}

#[derive(Debug, Clone, Copy, Default)]
pub struct FilterInput<'a> {
    pub file_name: Option<&'a str>,
    pub file_path: Option<&'a str>,
    pub file_type: Option<&'a str>,
    /// 条目修改时间（epoch 秒）：白名单缺失按 LazyMatch，黑名单该叶不命中
    pub modified_epoch: Option<i64>,
    /// 条目访问时间（epoch 秒）：白名单缺失按 LazyMatch，黑名单该叶不命中
    pub accessed_epoch: Option<i64>,
    pub size: Option<u64>,
    pub extension: Option<&'a str>,
}

fn excluded_entry_decision(result: &MatchResult, is_dir: bool) -> Option<(bool, bool, bool)> {
    match result {
        MatchResult::Match(MatchAddon::Path | MatchAddon::Mixed) => Some((true, false, false)),
        MatchResult::Match(_) => Some((true, is_dir, true)),
        MatchResult::PartialMatch => Some((true, true, true)),
        MatchResult::MisMatch(_) | MatchResult::LazyMatch => None,
    }
}

fn included_entry_decision(result: &MatchResult, is_dir: bool) -> Option<(bool, bool, bool)> {
    match result {
        MatchResult::Match(MatchAddon::Path) => Some((false, is_dir, false)),
        MatchResult::Match(_) => Some((false, is_dir, true)),
        MatchResult::PartialMatch
        | MatchResult::MisMatch(MisMatchAddon::Other | MisMatchAddon::DisjointPrefix) => {
            Some((true, is_dir, true))
        }
        MatchResult::MisMatch(MisMatchAddon::FullPathNotMatch) => Some((true, false, false)),
        MatchResult::LazyMatch => None,
    }
}

/// 检查文件/目录是否应该被跳过的核心过滤函数
///
/// # 参数说明
/// - `match_expressions`: 匹配表达式，用于白名单过滤
/// - `exclude_expressions`: 排除表达式，用于黑名单过滤
/// - `input`: 当前条目的名称、路径、类型、修改时间、大小和扩展名等过滤事实
/// - `now_epoch`: 固定的 Unix 秒时间；None 时读取一次当前时间，所有过滤共用该基准
///
/// # 返回值
/// 返回一个三元组 (`should_skip`, `continue_scan`, `check_children`)，其中：
/// 1. `should_skip`: 当前条目是否应该被跳过，true表示跳过，不构建为StorageEntry
/// 2. `continue_scan`: 是否需要继续扫描子目录（仅对目录有效），true表示继续扫描
/// 3. `check_children`: 子目录或文件是否需要执行`should_skip`匹配，true表示需要进一步匹配
///
/// # 执行逻辑
/// 1. 优先检查排除表达式（黑名单），匹配则跳过
/// 2. 再检查匹配表达式（白名单），根据匹配结果决定是否跳过
/// 3. 最后处理无匹配表达式的情况
#[must_use]
pub fn should_skip(
    match_expressions: Option<&FilterExpression>,
    exclude_expressions: Option<&FilterExpression>,
    input: FilterInput<'_>,
    now_epoch: Option<i64>,
) -> (bool, bool, bool) {
    selection::trace_input(match_expressions, exclude_expressions, input);
    selection::decide(
        match_expressions,
        exclude_expressions,
        input,
        now_epoch.unwrap_or_else(now_secs),
    )
}

/// 解析过滤表达式的辅助函数
///
/// # Errors
///
/// Returns an error when the requested storage operation cannot be completed.
pub fn parse_filter_expression(expr: &str) -> Result<FilterExpression> {
    FilterExpression::parse(expr)
}

// ========== 过滤条件元数据（供 Web API 暴露给前端） ==========

/// 操作符定义
#[derive(Debug, Clone)]
pub struct FilterOperatorDef {
    /// 操作符符号，如 "==", ">", "<"
    pub value: &'static str,
    /// 操作符中文标签
    pub label: &'static str,
}

/// 过滤字段定义
#[derive(Debug, Clone)]
pub struct FilterFieldDef {
    /// 字段名（与表达式语法中的字段名一致）
    pub name: &'static str,
    /// 中文标签
    pub label: &'static str,
    /// 值类型：glob, bytes, `duration_or_date`, enum, date
    pub value_type: &'static str,
    /// 该字段支持的操作符列表
    pub operators: Vec<FilterOperatorDef>,
    /// 枚举类型字段的可选值
    pub enum_values: Option<Vec<&'static str>>,
}

const GLOB_OPS: &[(&str, &str)] = &[("==", "匹配"), ("!=", "不匹配")];
const CMP_OPS: &[(&str, &str)] = &[
    (">", "大于"),
    ("<", "小于"),
    (">=", "大于等于"),
    ("<=", "小于等于"),
];
const ALL_OPS: &[(&str, &str)] = &[
    ("==", "等于"),
    ("!=", "不等于"),
    (">", "大于"),
    ("<", "小于"),
    (">=", "大于等于"),
    ("<=", "小于等于"),
];
const EQ_NE_OPS: &[(&str, &str)] = &[("==", "等于"), ("!=", "不等于")];

fn ops_from(defs: &[(&'static str, &'static str)]) -> Vec<FilterOperatorDef> {
    defs.iter()
        .map(|&(value, label)| FilterOperatorDef { value, label })
        .collect()
}

/// 返回各字段支持的操作符。`duration_or_date` 的 `==` 和 `!=` 仅用于绝对日期。
#[must_use]
pub fn get_filter_field_definitions() -> Vec<FilterFieldDef> {
    vec![
        FilterFieldDef {
            name: "name",
            label: "文件名称",
            value_type: "glob",
            operators: ops_from(GLOB_OPS),
            enum_values: None,
        },
        FilterFieldDef {
            name: "size",
            label: "文件大小",
            value_type: "bytes",
            operators: ops_from(CMP_OPS),
            enum_values: None,
        },
        FilterFieldDef {
            name: "modified",
            label: "修改时间",
            value_type: "duration_or_date",
            operators: ops_from(ALL_OPS),
            enum_values: None,
        },
        FilterFieldDef {
            name: "accessed",
            label: "访问时间",
            value_type: "duration_or_date",
            operators: ops_from(ALL_OPS),
            enum_values: None,
        },
        FilterFieldDef {
            name: "extension",
            label: "扩展名",
            value_type: "glob",
            operators: ops_from(GLOB_OPS),
            enum_values: None,
        },
        FilterFieldDef {
            name: "path",
            label: "路径",
            value_type: "glob",
            operators: ops_from(GLOB_OPS),
            enum_values: None,
        },
        FilterFieldDef {
            name: "type",
            label: "类型",
            value_type: "enum",
            operators: ops_from(EQ_NE_OPS),
            enum_values: Some(vec!["file", "dir", "symlink", "special"]),
        },
        FilterFieldDef {
            name: "dir_date",
            label: "目录日期",
            value_type: "date",
            operators: ops_from(ALL_OPS),
            enum_values: None,
        },
    ]
}

/// 求值方向：黑名单里缺少时间的 `modified` / `accessed` 叶子按不命中处理。
#[derive(Clone, Copy, PartialEq, Eq)]
enum FilterMode {
    Include,
    /// A sibling may keep this subtree open even when this branch rules it out.
    IncludeOrBranch,
    Exclude,
}

/// 评估过滤表达式的辅助函数
fn evaluate_filter(
    expr: &FilterExpression,
    input: &FilterInput<'_>,
    now_epoch: i64,
    mode: FilterMode,
) -> MatchResult {
    expr.evaluate(input, now_epoch, mode)
}

/// Individual filter condition
#[derive(Debug, Clone)]
enum FilterCondition {
    /// Name matching with precompiled glob pattern
    Name {
        operator: CompareOp,
        pattern: Pattern,
    },

    /// Path matching with precompiled pattern and metadata
    Path {
        operator: CompareOp,
        raw_value: String,
        pattern: Pattern,
        pattern_parts: Vec<String>,
        pattern_depth: usize,
        has_double_wildcard: bool,
        pattern_after_wildcard: Vec<String>,
    },

    /// File type matching
    Type {
        operator: CompareOp,
        value: String, // "file", "dir", "symlink"
    },

    /// Modification time
    Modified {
        operator: CompareOp,
        value: TimeValue,
    },

    /// Access time（语义与 `Modified` 一致，取值来自条目 atime）
    Accessed {
        operator: CompareOp,
        value: TimeValue,
    },

    /// File size (bytes)
    Size { operator: CompareOp, value: u64 },

    /// Extension matching with precompiled glob pattern
    Extension {
        operator: CompareOp,
        pattern: Pattern,
    },

    /// Directory date matching: extracts date from directory name and compares
    DirDate { operator: CompareOp, epoch: i64 },
}

// Token定义
#[derive(Debug, Clone)]
enum Token {
    Condition(FilterCondition),
    And,
    Or,
    LParen,
    RParen,
}

struct Lexer<'a> {
    input: &'a str,
    position: usize,
}

impl<'a> Lexer<'a> {
    fn new(input: &'a str) -> Self {
        Lexer { input, position: 0 }
    }

    fn tokenize(&mut self) -> Result<Vec<Token>> {
        let mut tokens = Vec::new();

        while self.position < self.input.len() {
            // 跳过空白字符
            if self.peek().is_whitespace() {
                self.consume();
                continue;
            }

            // 处理括号
            if self.peek() == '(' {
                tokens.push(Token::LParen);
                self.consume();
                continue;
            }

            if self.peek() == ')' {
                tokens.push(Token::RParen);
                self.consume();
                continue;
            }

            // 处理逻辑运算符
            if (self.starts_with("and ")
                || self.peek_rest().starts_with("and)")
                || self.peek_rest() == "and")
                && self.position + 3 <= self.input.len()
            {
                // 检查前面是否有条件或右括号
                if tokens
                    .last()
                    .is_some_and(|t| matches!(t, Token::Condition(_) | Token::RParen))
                {
                    tokens.push(Token::And);
                    self.consume_n(3);
                    continue;
                }
            }

            if (self.starts_with("or ")
                || self.peek_rest().starts_with("or)")
                || self.peek_rest() == "or")
                && self.position + 2 <= self.input.len()
            {
                // 检查前面是否有条件或右括号
                if tokens
                    .last()
                    .is_some_and(|t| matches!(t, Token::Condition(_) | Token::RParen))
                {
                    tokens.push(Token::Or);
                    self.consume_n(2);
                    continue;
                }
            }

            // 处理条件表达式
            let start_pos = self.position;
            let condition = self.read_condition();
            if let Some(cond) = Self::parse_condition(&condition)? {
                tokens.push(Token::Condition(cond));
            } else if start_pos == self.position {
                // 如果位置没有移动，说明无法解析，跳过当前字符
                self.consume();
            }
        }

        Ok(tokens)
    }

    fn read_condition(&mut self) -> String {
        let start = self.position;
        let mut paren_count = 0;
        let mut in_quotes = false;

        while self.position < self.input.len() {
            let ch = self.peek();

            // 处理引号
            if ch == '"' {
                in_quotes = !in_quotes;
                self.consume();
                continue;
            }

            // 在引号内，继续读取
            if in_quotes {
                self.consume();
                continue;
            }

            // 处理括号
            if ch == '(' {
                paren_count += 1;
                self.consume();
                continue;
            }

            if ch == ')' {
                if paren_count > 0 {
                    paren_count -= 1;
                    self.consume();
                    continue;
                }
                // 遇到右括号，条件结束
                break;
            }

            // 检查是否遇到逻辑运算符（不在引号内且没有未匹配的括号）
            if paren_count == 0 {
                if self.starts_with(" and ") || self.starts_with(" or ") {
                    break;
                }

                // 检查是否到达字符串末尾
                if self.peek_rest().starts_with("and") {
                    let next_char = self.peek_rest()[3..].chars().next();
                    if next_char.is_none_or(|c| c.is_whitespace() || c == ')') {
                        break;
                    }
                }

                if self.peek_rest().starts_with("or") {
                    let next_char = self.peek_rest()[2..].chars().next();
                    if next_char.is_none_or(|c| c.is_whitespace() || c == ')') {
                        break;
                    }
                }
            }

            self.consume();
        }

        // 提取条件并去除首尾空格
        let condition = &self.input[start..self.position].trim();
        condition.to_string()
    }

    fn peek(&self) -> char {
        self.input[self.position..].chars().next().unwrap_or('\0')
    }

    fn peek_rest(&self) -> &str {
        &self.input[self.position..]
    }

    fn starts_with(&self, pattern: &str) -> bool {
        self.input[self.position..].starts_with(pattern)
    }

    fn consume(&mut self) {
        self.position += self.peek().len_utf8();
    }

    fn consume_n(&mut self, n: usize) {
        self.position += n;
    }

    /// 解析操作符字符串为 `CompareOp` 枚举
    fn parse_operator(op: &str) -> Option<CompareOp> {
        match op {
            "==" => Some(CompareOp::Eq),
            "!=" => Some(CompareOp::Ne),
            "<" => Some(CompareOp::Lt),
            ">" => Some(CompareOp::Gt),
            "<=" => Some(CompareOp::Le),
            ">=" => Some(CompareOp::Ge),
            _ => None,
        }
    }

    fn parse_path_condition(value: &str, operator: CompareOp) -> Result<FilterCondition> {
        let raw_value = Self::extract_quoted_value(value, "")
            .trim_end_matches('/')
            .to_string();
        let pattern = Pattern::new(&raw_value).map_err(|error| {
            StorageError::InvalidFilterExpression(format!(
                "Invalid glob pattern '{raw_value}': {error}"
            ))
        })?;
        let pattern_parts: Vec<String> = raw_value
            .split('/')
            .filter(|part| !part.is_empty())
            .map(std::string::ToString::to_string)
            .collect();
        let pattern_depth = pattern_parts.len();
        let has_double_wildcard = pattern_parts.iter().any(|part| part == "**");
        let pattern_after_wildcard = pattern_parts
            .iter()
            .skip_while(|part| part.as_str() != "**")
            .skip(1)
            .cloned()
            .collect();
        Ok(FilterCondition::Path {
            operator,
            raw_value,
            pattern,
            pattern_parts,
            pattern_depth,
            has_double_wildcard,
            pattern_after_wildcard,
        })
    }

    /// Parse a single filter condition
    fn parse_condition(expr: &str) -> Result<Option<FilterCondition>> {
        let expr = expr.trim();

        // Handle comparison operators
        let operators = ["==", "!=", "<=", ">=", "<", ">"];
        for op in &operators {
            if let Some(pos) = expr.find(op) {
                let field = expr[..pos].trim();
                let value = expr[pos + op.len()..].trim();

                let compare_op = Self::parse_operator(op).ok_or_else(|| {
                    StorageError::InvalidFilterExpression(format!("Unknown operator: {op}"))
                })?;

                match field {
                    "name" => {
                        let value = Self::extract_quoted_value(value, "");
                        let pattern = Pattern::new(&value).map_err(|e| {
                            StorageError::InvalidFilterExpression(format!(
                                "Invalid glob pattern '{value}': {e}"
                            ))
                        })?;
                        return Ok(Some(FilterCondition::Name {
                            operator: compare_op,
                            pattern,
                        }));
                    }
                    "path" => {
                        return Self::parse_path_condition(value, compare_op).map(Some);
                    }
                    "type" => {
                        let value = Self::extract_quoted_value(value, "");
                        // 验证类型值是否有效
                        if value != "file" && value != "dir" && value != "symlink" {
                            return Err(StorageError::InvalidFilterExpression(format!(
                                "Invalid file type: {value}"
                            )));
                        }
                        return Ok(Some(FilterCondition::Type {
                            operator: compare_op,
                            value,
                        }));
                    }
                    "modified" => {
                        let time_value = Self::parse_time_value("modified", value, compare_op)?;
                        return Ok(Some(FilterCondition::Modified {
                            operator: compare_op,
                            value: time_value,
                        }));
                    }
                    "accessed" => {
                        let time_value = Self::parse_time_value("accessed", value, compare_op)?;
                        return Ok(Some(FilterCondition::Accessed {
                            operator: compare_op,
                            value: time_value,
                        }));
                    }
                    "size" => {
                        let value = value.parse::<u64>().map_err(|e| {
                            StorageError::InvalidPath(format!("Failed to parse size value: {e}"))
                        })?;
                        return Ok(Some(FilterCondition::Size {
                            operator: compare_op,
                            value,
                        }));
                    }
                    "extension" => {
                        let value = Self::extract_quoted_value(value, "");
                        let pattern = Pattern::new(&value).map_err(|e| {
                            StorageError::InvalidFilterExpression(format!(
                                "Invalid glob pattern '{value}': {e}"
                            ))
                        })?;
                        return Ok(Some(FilterCondition::Extension {
                            operator: compare_op,
                            pattern,
                        }));
                    }
                    "dir_date" => {
                        let epoch = parse_dir_date_value(value)?;
                        return Ok(Some(FilterCondition::DirDate {
                            operator: compare_op,
                            epoch,
                        }));
                    }
                    _ => {}
                }
            }
        }

        Ok(None)
    }

    /// 解析时间条件（`modified` / `accessed`）的值
    fn parse_time_value(field: &str, value: &str, op: CompareOp) -> Result<TimeValue> {
        let trimmed = value.trim();

        let unquoted = unquote(trimmed);

        // 带引号且含 '-' → ISO 8601 日期 "YYYY-MM-DD" 或 "YYYY-MM-DDTHH:MM:SS"
        if unquoted != trimmed && unquoted.contains('-') {
            let epoch = parse_date_to_epoch(unquoted)?;
            return Ok(TimeValue::AbsoluteEpoch(epoch));
        }

        // 带引号且含 'T' → ISO 8601 日期时间
        if unquoted != trimmed && unquoted.contains('T') {
            let epoch = parse_date_to_epoch(unquoted)?;
            return Ok(TimeValue::AbsoluteEpoch(epoch));
        }

        // 只有去掉前导零后仍有 8 位数字才按紧凑日期解析，因此 00000101 这类前导零值
        // 仍按相对天数（101 天）处理；日期校验用原文，宽度不足即报错。
        if unquoted.trim_start_matches('0').len() >= 8
            && unquoted.bytes().all(|b| b.is_ascii_digit())
        {
            let epoch = parse_compact_date_to_epoch(unquoted)?;
            return Ok(TimeValue::AbsoluteEpoch(epoch));
        }

        // 相对天数必须完整消费，不能把 12h、3days 等截成数字前缀。
        let number = unquoted.strip_suffix('d').unwrap_or(unquoted);
        let days = number
            .parse::<f64>()
            .ok()
            .filter(|days| {
                days.is_finite() && number.bytes().all(|b| b.is_ascii_digit() || b == b'.')
            })
            .ok_or_else(|| {
                StorageError::InvalidFilterExpression(format!(
                    "Failed to parse {field} value: expected days (e.g. 7d or 0.5)"
                ))
            })?;

        if matches!(op, CompareOp::Eq | CompareOp::Ne) {
            let symbol = if op == CompareOp::Eq { "==" } else { "!=" };
            return Err(StorageError::InvalidFilterExpression(format!(
                "Relative days {field} condition does not support '{symbol}' operator"
            )));
        }

        Ok(TimeValue::RelativeDays(days))
    }

    /// Extract quoted string value from expression
    fn extract_quoted_value(expr: &str, prefix: &str) -> String {
        if !prefix.is_empty()
            && let Some(start) = expr.find(prefix)
        {
            let rest = &expr[start + prefix.len()..];
            return Self::extract_quoted_value(rest, "");
        }

        let rest = expr.trim_start();

        // Handle both single and double quotes
        for quote_char in &['\"', '\''] {
            if let Some(quote_start) = rest.find(*quote_char) {
                let after_quote = &rest[quote_start + 1..];
                if let Some(quote_end) = after_quote.find(*quote_char) {
                    return after_quote[..quote_end].to_string();
                }
            }
        }

        // 如果没有引号，尝试提取下一个token
        rest.split_whitespace().next().unwrap_or("").to_string()
    }
}

/// 去掉一对成对的引号；孤立的一个引号不是一对，原样保留，避免切片区间倒置。
fn unquote(value: &str) -> &str {
    for quote in ['"', '\''] {
        if let Some(inner) = value
            .strip_prefix(quote)
            .and_then(|rest| rest.strip_suffix(quote))
        {
            return inner;
        }
    }
    value
}

/// 解析 "YYYY-MM-DD" 或 "YYYY-MM-DDTHH:MM:SS" 格式日期为 epoch seconds（UTC）
fn parse_date_to_epoch(s: &str) -> Result<i64> {
    let invalid = || StorageError::InvalidFilterExpression(format!("Invalid date or time '{s}'"));
    let (date, time) = s.split_once('T').unwrap_or((s, "00:00:00"));
    if !matches_date_shape(date, b"dddd-dd-dd") || !matches_date_shape(time, b"dd:dd:dd") {
        return Err(invalid());
    }
    let date = NaiveDate::parse_from_str(date, "%Y-%m-%d").map_err(|_| invalid())?;
    // chrono 允许闰秒，过滤 DSL 的秒数限定为 00..59。
    if time.ends_with(":60") {
        return Err(invalid());
    }
    let time = NaiveTime::parse_from_str(time, "%H:%M:%S").map_err(|_| invalid())?;
    Ok(date.and_time(time).and_utc().timestamp())
}

/// chrono 允许省略前导零，DSL 仅接受固定宽度的 ASCII 数字。
fn matches_date_shape(s: &str, shape: &[u8]) -> bool {
    s.len() == shape.len()
        && s.bytes().zip(shape).all(|(b, &expected)| match expected {
            b'd' => b.is_ascii_digit(),
            _ => b == expected,
        })
}

/// 解析 "YYYYMMDD" 格式紧凑日期为 epoch seconds
fn parse_compact_date_to_epoch(s: &str) -> Result<i64> {
    let invalid = || StorageError::InvalidFilterExpression(format!("Invalid compact date '{s}'"));
    if !matches_date_shape(s, b"dddddddd") {
        return Err(invalid());
    }
    let date = NaiveDate::parse_from_str(s, "%Y%m%d").map_err(|_| invalid())?;
    Ok(date.and_time(NaiveTime::MIN).and_utc().timestamp())
}

#[cfg(test)]
fn date_to_epoch(year: i32, month: u32, day: u32, hour: u32, minute: u32, second: u32) -> i64 {
    NaiveDate::from_ymd_opt(year, month, day)
        .and_then(|date| date.and_hms_opt(hour, minute, second))
        .unwrap_or_else(|| panic!("invalid fixture date"))
        .and_utc()
        .timestamp()
}

fn directory_day(year: i32, month: &str, day: &str) -> Option<i64> {
    let date = NaiveDate::from_ymd_opt(year, month.parse().ok()?, day.parse().ok()?)?;
    Some(date.and_time(NaiveTime::MIN).and_utc().timestamp())
}

/// Prefer a real YYYY-MM-DD anywhere in the name, then the first valid
/// compact run. Never reinterpret a rejected eight-digit run as YYMMDD.
fn extract_date_from_dir_name(name: &str) -> Option<i64> {
    for (start, bytes) in name.as_bytes().windows(10).enumerate() {
        if bytes[4] == b'-'
            && bytes[7] == b'-'
            && let Some(raw) = name.get(start..start + 10)
            && matches_date_shape(raw, b"dddd-dd-dd")
            && let Some(date) = directory_day(raw[..4].parse().ok()?, &raw[5..7], &raw[8..])
        {
            return Some(date);
        }
    }
    name.split(|c: char| !c.is_ascii_digit())
        .find_map(|digits| match digits.len() {
            6 => directory_day(
                2000 + digits[..2].parse::<i32>().ok()?,
                &digits[2..4],
                &digits[4..],
            ),
            8.. => {
                let year = digits[..4].parse().ok()?;
                if year < 1900 {
                    return None;
                }
                directory_day(year, &digits[4..6], &digits[6..8])
            }
            _ => None,
        })
}

/// 解析 `dir_date` 条件值为 epoch seconds
///
/// 支持格式：
/// - "2024-03-01" 或 '2024-03-01'（带引号 ISO 日期）
/// - 20240301（8 位 YYYYMMDD）
/// - 240301（6 位 YYMMDD，year = 2000+YY）
fn parse_dir_date_value(value: &str) -> Result<i64> {
    let raw = unquote(value.trim());
    if raw.contains('T') {
        return parse_date_to_epoch(raw);
    }
    if raw.contains('-') {
        // dir_date 历史上允许月、日不补零，时间字段仍要求严格的 ISO 宽度。
        let shapes: [&[u8]; 4] = [b"dddd-dd-dd", b"dddd-d-dd", b"dddd-dd-d", b"dddd-d-d"];
        if shapes.iter().any(|shape| matches_date_shape(raw, shape))
            && let Ok(date) = NaiveDate::parse_from_str(raw, "%Y-%m-%d")
        {
            return Ok(date.and_time(NaiveTime::MIN).and_utc().timestamp());
        }
        return Err(StorageError::InvalidFilterExpression(format!(
            "Invalid dir_date value '{raw}', expected YYYY-MM-DD"
        )));
    }
    if raw.len() == 6 {
        return parse_compact_date_to_epoch(&format!("20{raw}"));
    }
    parse_compact_date_to_epoch(raw)
}

/// Extension exactly as `Path::extension` reports it, which is what the NFS, Local, and S3
/// walkers feed the DSL: text after the last `.`, but only when something precedes that dot, so
/// a dotfile has no extension. `""` when there is none; directories are included.
///
/// Never `None`: an absent `extension` makes an `extension` condition return `LazyMatch`, which
/// is a permissive keep rather than "unknown".
pub(crate) fn extension(name: &str) -> &str {
    match name.rsplit_once('.') {
        Some((stem, extension)) if !stem.is_empty() => extension,
        _ => "",
    }
}

// 表达式节点
#[derive(Clone)]
enum FilterASTNode {
    Condition(FilterCondition),
    And(Box<Operands>),
    Or(Box<Operands>),
}

#[derive(Clone)]
struct Operands {
    left: FilterASTNode,
    right: FilterASTNode,
    can_prune: bool,
    has_date: bool,
}

impl Operands {
    fn new(left: FilterASTNode, right: FilterASTNode) -> Self {
        let can_prune = left.can_prune() || right.can_prune();
        Self {
            has_date: left.has_date() || right.has_date(),
            left,
            right,
            can_prune,
        }
    }
}

impl FilterASTNode {
    fn has_date(&self) -> bool {
        match self {
            Self::Condition(leaf) => matches!(leaf, FilterCondition::DirDate { .. }),
            Self::And(pair) | Self::Or(pair) => pair.has_date,
        }
    }

    // Only paths and directory dates can turn an entry-only decision into a prune.
    fn can_prune(&self) -> bool {
        match self {
            Self::Condition(condition) => matches!(
                condition,
                FilterCondition::Path { .. } | FilterCondition::DirDate { .. }
            ),
            Self::And(pair) | Self::Or(pair) => pair.can_prune,
        }
    }
}

// The selection key hashes this representation. Keep derived pruning hints out of it.
impl fmt::Debug for FilterASTNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (name, operands) = match self {
            Self::Condition(leaf) => return f.debug_tuple("Condition").field(leaf).finish(),
            Self::And(pair) => ("And", pair),
            Self::Or(pair) => ("Or", pair),
        };
        f.debug_tuple(name)
            .field(&operands.left)
            .field(&operands.right)
            .finish()
    }
}

// ========== Parser（语法分析器） ==========
struct FilterParser {
    tokens: Vec<Token>,
    position: usize,
}

impl FilterParser {
    fn new(tokens: Vec<Token>) -> Self {
        FilterParser {
            tokens,
            position: 0,
        }
    }

    fn current_token(&self) -> Option<&Token> {
        if self.position < self.tokens.len() {
            Some(&self.tokens[self.position])
        } else {
            None
        }
    }

    fn consume(&mut self) -> Option<Token> {
        if self.position < self.tokens.len() {
            let token = self.tokens[self.position].clone();
            self.position += 1;
            Some(token)
        } else {
            None
        }
    }

    fn parse_expression(&mut self) -> Result<FilterASTNode> {
        let expr = self.parse_or_expr()?;

        // 检查是否还有剩余的token
        if self.current_token().is_some() {
            return Err(StorageError::InvalidFilterExpression(
                "Unexpected tokens after expression".to_string(),
            ));
        }

        Ok(expr)
    }

    // 解析 OR 表达式 (优先级最低)
    fn parse_or_expr(&mut self) -> Result<FilterASTNode> {
        let mut left = self.parse_and_expr()?;

        while let Some(Token::Or) = self.current_token() {
            self.consume(); // 消费 'or'
            let right = self.parse_and_expr()?;
            left = FilterASTNode::Or(Box::new(Operands::new(left, right)));
        }

        Ok(left)
    }

    // 解析 AND 表达式 (优先级较高)
    fn parse_and_expr(&mut self) -> Result<FilterASTNode> {
        let mut left = self.parse_primary()?;

        while let Some(Token::And) = self.current_token() {
            self.consume(); // 消费 'and'
            let right = self.parse_primary()?;
            left = FilterASTNode::And(Box::new(Operands::new(left, right)));
        }

        Ok(left)
    }

    // 解析基础表达式：变量和括号表达式
    fn parse_primary(&mut self) -> Result<FilterASTNode> {
        match self.current_token() {
            Some(Token::Condition(condition)) => {
                let condition_clone = condition.clone();
                self.consume();
                Ok(FilterASTNode::Condition(condition_clone))
            }
            Some(Token::LParen) => {
                self.consume(); // 消费 '('
                let expr = self.parse_or_expr()?;
                if let Some(Token::RParen) = self.current_token() {
                    self.consume(); // 消费 ')'
                    Ok(expr)
                } else {
                    Err(StorageError::MismatchedParentheses(
                        "Mismatched parentheses".to_string(),
                    ))
                }
            }
            Some(token) => Err(StorageError::InvalidToken(
                format!("{token:?}").chars().next().unwrap_or(' '),
            )),
            None => Err(StorageError::UnexpectedEndOfToken(
                "Unexpected end of filter token".to_string(),
            )),
        }
    }
}

// 主结构
#[derive(Debug, Clone)]
pub struct FilterExpression {
    root: FilterASTNode,
}

/// 表达式中出现过的、需要在评估前先取得的元数据字段。见 [`FilterExpression::referenced_fields`]。
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ReferencedFields {
    /// 出现了 `modified` 条件。
    pub modified: bool,
    /// 出现了 `accessed` 条件。
    pub accessed: bool,
    /// 出现了 `size` 条件。
    pub size: bool,
}

// ========== FilterExpression 实现 ==========
impl FilterExpression {
    /// 解析过滤表达式字符串，构建逻辑表达式树
    fn parse(expr: &str) -> Result<Self> {
        trace!(
            "[FilterExpression::parse] parsing filter expression: {}",
            expr
        );

        let mut lexer = Lexer::new(expr);
        let tokens = lexer.tokenize()?;

        let mut parser = FilterParser::new(tokens);
        let root = parser.parse_expression()?;

        trace!(
            "[FilterExpression::parse] parsed filter expression: {} => {:?}",
            expr, root
        );
        Ok(FilterExpression { root })
    }

    /// 评估过滤表达式对文件的匹配情况
    fn evaluate(&self, input: &FilterInput<'_>, now_epoch: i64, mode: FilterMode) -> MatchResult {
        trace!(
            "[FilterExpression::evaluate] evaluating filter expression: {:?}, file_name: {:?}, file_path: {:?}, file_type: {:?}, modified_epoch: {:?}, accessed_epoch: {:?}, size: {:?}, extension: {:?}",
            self.root,
            input.file_name,
            input.file_path,
            input.file_type,
            input.modified_epoch,
            input.accessed_epoch,
            input.size,
            input.extension
        );

        let result = Self::evaluate_recursive(&self.root, input, now_epoch, mode, None);

        trace!(
            "[FilterExpression::evaluate] evaluated filter expression result: {:?}",
            result
        );
        result
    }

    /// 递归评估过滤表达式树（含短路求值）
    fn evaluate_recursive<'a>(
        ast_node: &'a FilterASTNode,
        input: &FilterInput<'_>,
        now_epoch: i64,
        mode: FilterMode,
        mut ancestors: Option<&mut pruning::PrefixMatches<'a>>,
    ) -> MatchResult {
        match ast_node {
            // 时间字段缺值不能证明排除。在叶子处处理，避免 AND 吞掉 LazyMatch，
            // 同时允许 OR 的独立分支正常命中。
            FilterASTNode::Condition(condition)
                if mode == FilterMode::Exclude
                    && (Self::time_value_missing(condition, input)
                        || (ancestors
                            .as_ref()
                            .is_some_and(|p| p.ancestor_depth.is_some())
                            && matches!(condition, FilterCondition::Size { .. }))) =>
            {
                MatchResult::MisMatch(MisMatchAddon::Other)
            }
            FilterASTNode::Condition(condition) => {
                Self::evaluate_condition(condition, input, now_epoch, mode, ancestors)
            }
            FilterASTNode::And(pair) => {
                let Operands { left, right, .. } = pair.as_ref();
                let left_result = Self::evaluate_recursive(
                    left,
                    input,
                    now_epoch,
                    mode,
                    ancestors.as_deref_mut(),
                );

                // Rejecting the directory alone does not settle whether to descend.
                // A later path or date constraint may still prune its entire subtree.
                if let MatchResult::MisMatch(reason) = &left_result
                    && (mode == FilterMode::Exclude
                        || input.file_type != Some("dir")
                        || *reason == MisMatchAddon::FullPathNotMatch
                        || !right.can_prune())
                {
                    trace!(
                        "\n[FilterExpression::evaluate_recursive] and short-circuit: left={:?} => {:?}",
                        left, left_result
                    );
                    return left_result;
                }

                let right_result =
                    Self::evaluate_recursive(right, input, now_epoch, mode, ancestors);

                trace!(
                    "\n[FilterExpression::evaluate_recursive] and(left: {:?} => {:?}, right: {:?} => {:?}) => {:?}",
                    left,
                    left_result.clone(),
                    right,
                    right_result.clone(),
                    left_result.clone() & right_result.clone()
                );

                left_result & right_result
            }
            FilterASTNode::Or(pair) => {
                let Operands { left, right, .. } = pair.as_ref();
                let mode = match mode {
                    FilterMode::Exclude => FilterMode::Exclude,
                    FilterMode::Include | FilterMode::IncludeOrBranch => {
                        FilterMode::IncludeOrBranch
                    }
                };
                let left_result = Self::evaluate_recursive(
                    left,
                    input,
                    now_epoch,
                    mode,
                    ancestors.as_deref_mut(),
                );

                // An ordinary exclusion hides the directory but another branch may prune it.
                if let MatchResult::Match(kind) = &left_result
                    && (mode != FilterMode::Exclude
                        || input.file_type != Some("dir")
                        || *kind != MatchAddon::NonPath
                        || !right.can_prune())
                {
                    trace!(
                        "\n[FilterExpression::evaluate_recursive] or short-circuit: left={:?} => {:?}",
                        left, left_result
                    );
                    return left_result;
                }

                let right_result =
                    Self::evaluate_recursive(right, input, now_epoch, mode, ancestors);

                trace!(
                    "\n[FilterExpression::evaluate_recursive] or(left: {:?} => {:?}, right: {:?} => {:?}) => {:?}",
                    left,
                    left_result.clone(),
                    right,
                    right_result.clone(),
                    left_result.clone() | right_result.clone()
                );

                left_result | right_result
            }
        }
    }

    /// 时间条件缺少取值：黑名单不能据此证明排除，白名单仍按 `LazyMatch` 放行。
    fn time_value_missing(condition: &FilterCondition, input: &FilterInput<'_>) -> bool {
        match condition {
            FilterCondition::Modified { .. } => input.modified_epoch.is_none(),
            FilterCondition::Accessed { .. } => input.accessed_epoch.is_none(),
            _ => false,
        }
    }

    /// 评估单个过滤条件对文件的匹配情况
    fn evaluate_condition<'a>(
        condition: &'a FilterCondition,
        input: &FilterInput<'_>,
        now_epoch: i64,
        mode: FilterMode,
        mut ancestors: Option<&mut pruning::PrefixMatches<'a>>,
    ) -> MatchResult {
        #[cfg(test)]
        pruning::EVALUATED_LEAVES.with(|count| count.set(count.get() + 1));
        let FilterInput {
            file_name,
            file_path,
            file_type,
            modified_epoch,
            accessed_epoch,
            size,
            extension,
        } = *input;
        match condition {
            FilterCondition::Name { operator, pattern } => {
                file_name.map_or(MatchResult::LazyMatch, |file_name| {
                    let is_match = pattern.matches_with(file_name, GLOB_MATCH_OPTIONS);
                    MatchResult::from_bool(match operator {
                        CompareOp::Eq => is_match,
                        CompareOp::Ne => !is_match,
                        _ => false,
                    })
                })
            }
            FilterCondition::Path {
                operator,
                raw_value,
                pattern,
                pattern_parts,
                pattern_depth,
                has_double_wildcard,
                pattern_after_wildcard,
            } => file_path.map_or(MatchResult::LazyMatch, |file_path| {
                let file_path = file_path.trim_end_matches('/');
                let path_pattern = PathPatternMatch {
                    pattern,
                    raw_value,
                    pattern_parts,
                    pattern_depth: *pattern_depth,
                    has_double_wildcard: *has_double_wildcard,
                    pattern_after_wildcard,
                };
                let match_result = if let Some(prefixes) = ancestors.as_deref_mut()
                    && let Some(depth) = prefixes.ancestor_depth
                {
                    if prefixes.matches(&path_pattern, file_path, depth) {
                        MatchResult::Match(MatchAddon::Path)
                    } else if *operator == CompareOp::Eq {
                        // Partial positives cannot prove a subtree exclusion.
                        MatchResult::MisMatch(MisMatchAddon::Other)
                    } else {
                        match_directory_prefix(file_path, depth, &path_pattern)
                    }
                } else {
                    match_path_with_pattern(
                        file_path,
                        file_type,
                        &path_pattern,
                        ancestors.and_then(|p| p.inherited(raw_value)),
                    )
                };
                match operator {
                    CompareOp::Eq => match_result,
                    CompareOp::Ne => condition.negate_path_match(&match_result, mode),
                    _ => MatchResult::MisMatch(MisMatchAddon::Other),
                }
            }),
            FilterCondition::Type { operator, value } => file_type
                .map_or(MatchResult::LazyMatch, |file_type| {
                    MatchResult::from_bool(operator.matches_type(file_type, value))
                }),
            FilterCondition::Modified { operator, value } => {
                Self::evaluate_time_condition(*operator, value, modified_epoch, now_epoch)
            }
            FilterCondition::Accessed { operator, value } => {
                Self::evaluate_time_condition(*operator, value, accessed_epoch, now_epoch)
            }
            FilterCondition::Size { operator, value } => {
                size.map_or(MatchResult::LazyMatch, |size| {
                    MatchResult::from_bool(match operator {
                        CompareOp::Eq => size == *value,
                        CompareOp::Lt => size < *value,
                        CompareOp::Gt => size > *value,
                        CompareOp::Le => size <= *value,
                        CompareOp::Ge => size >= *value,
                        CompareOp::Ne => false,
                    })
                })
            }
            FilterCondition::Extension { operator, pattern } => {
                extension.map_or(MatchResult::LazyMatch, |extension| {
                    let is_match = pattern.matches_with(extension, GLOB_MATCH_OPTIONS);
                    MatchResult::from_bool(match operator {
                        CompareOp::Eq => is_match,
                        CompareOp::Ne => !is_match,
                        _ => false,
                    })
                })
            }
            FilterCondition::DirDate { operator, epoch } => {
                Self::evaluate_dir_date(*operator, *epoch, input, mode)
            }
        }
    }

    fn evaluate_time_condition(
        operator: CompareOp,
        value: &TimeValue,
        file_epoch: Option<i64>,
        now_epoch: i64,
    ) -> MatchResult {
        file_epoch.map_or(MatchResult::LazyMatch, |file_epoch| match value {
            TimeValue::RelativeDays(days) => {
                let fallback = if now_epoch >= file_epoch {
                    f64::MAX
                } else {
                    f64::MIN
                };
                let elapsed = i128::from(now_epoch) - i128::from(file_epoch);
                let file_days = elapsed.to_f64().unwrap_or(fallback) / 86_400.0;
                MatchResult::from_bool(match operator {
                    CompareOp::Lt => file_days < *days,
                    CompareOp::Gt => file_days > *days,
                    CompareOp::Le => file_days <= *days,
                    CompareOp::Ge => file_days >= *days,
                    CompareOp::Eq | CompareOp::Ne => false,
                })
            }
            TimeValue::AbsoluteEpoch(timestamp) => MatchResult::from_bool(
                Self::matches_absolute_time(operator, file_epoch, *timestamp),
            ),
        })
    }

    fn matches_absolute_time(operator: CompareOp, actual: i64, target: i64) -> bool {
        match operator {
            CompareOp::Eq => actual.div_euclid(86_400) == target.div_euclid(86_400),
            CompareOp::Ne => actual.div_euclid(86_400) != target.div_euclid(86_400),
            CompareOp::Lt => actual < target,
            CompareOp::Gt => actual > target,
            CompareOp::Le => actual <= target,
            CompareOp::Ge => actual >= target,
        }
    }

    fn evaluate_dir_date(
        operator: CompareOp,
        epoch: i64,
        input: &FilterInput<'_>,
        mode: FilterMode,
    ) -> MatchResult {
        let matches = |day| Self::matches_absolute_time(operator, day, epoch);
        // A sibling can admit the parent, or a failed observation can leave it
        // undecided. In both cases the include must still enforce ancestor dates.
        if mode != FilterMode::Exclude
            && let Some((parent, _)) = input
                .file_path
                .and_then(|p| p.trim_end_matches('/').rsplit_once('/'))
            && !parent
                .split('/')
                .filter_map(extract_date_from_dir_name)
                .all(matches)
        {
            return MatchResult::MisMatch(MisMatchAddon::FullPathNotMatch);
        }
        let day = input
            .file_name
            .filter(|_| input.file_type == Some("dir"))
            .and_then(extract_date_from_dir_name);
        match day {
            // An undated entry passes an include but cannot prove exclusion.
            None => MatchResult::from_bool(mode != FilterMode::Exclude),
            Some(day) if matches(day) => MatchResult::Match(MatchAddon::Path),
            Some(_) => MatchResult::MisMatch(MisMatchAddon::FullPathNotMatch),
        }
    }

    /// 报告表达式引用了哪些需要额外元数据的字段。
    ///
    /// 缺失的 `modified` 或 `accessed` 在排除条件中不命中，在匹配条件中与缺失的 `size` 一样
    /// 产生 `LazyMatch`。后者
    /// 会被 `AND` / `OR` 吸收 (`Match & Lazy = Match`)，所以“字段缺失时先评估一次”得到的
    /// 三元组既不是上界也不是下界。调用方必须在拿到这些字段之前**完全不使用**评估结果。
    #[must_use]
    pub fn referenced_fields(&self) -> ReferencedFields {
        let mut fields = ReferencedFields::default();
        Self::collect_referenced_fields(&self.root, &mut fields);
        fields
    }

    fn collect_referenced_fields(node: &FilterASTNode, fields: &mut ReferencedFields) {
        match node {
            FilterASTNode::Condition(FilterCondition::Modified { .. }) => fields.modified = true,
            FilterASTNode::Condition(FilterCondition::Accessed { .. }) => fields.accessed = true,
            FilterASTNode::Condition(FilterCondition::Size { .. }) => fields.size = true,
            FilterASTNode::Condition(_) => {}
            FilterASTNode::And(pair) | FilterASTNode::Or(pair) => {
                Self::collect_referenced_fields(&pair.left, fields);
                Self::collect_referenced_fields(&pair.right, fields);
            }
        }
    }

    /// 计算逻辑表达式树中的节点数量
    #[cfg(test)]
    fn count_nodes(&self) -> usize {
        Self::count_nodes_in_expr(&self.root)
    }

    /// 递归计算表达式树中的节点数量
    #[cfg(test)]
    fn count_nodes_in_expr(expr: &FilterASTNode) -> usize {
        match expr {
            FilterASTNode::Condition(_) => 1,
            FilterASTNode::And(pair) | FilterASTNode::Or(pair) => {
                1 + Self::count_nodes_in_expr(&pair.left) + Self::count_nodes_in_expr(&pair.right)
            }
        }
    }
}

/// 匹配附加信息枚举，用于标识匹配的类型
#[derive(Debug, Clone, PartialEq)]
enum MatchAddon {
    /// 只有路径条件的匹配
    Path,
    /// 没有路径条件的匹配
    NonPath,
    /// 既有路径条件又有非路径条件的匹配
    Mixed,
}

/// 不匹配附加信息枚举，用于标识不匹配的原因
#[derive(Debug, Clone, PartialEq)]
enum MisMatchAddon {
    /// 路径或目录日期条件已排除整棵子树。
    FullPathNotMatch,
    /// 固定前缀不符。单独使用时保留原有下钻行为，OR 中不会抵消另一分支的剪枝。
    DisjointPrefix,
    /// 其他导致不匹配的原因
    Other,
}

/// 匹配结果枚举
#[derive(Debug, Clone, PartialEq)]
enum MatchResult {
    /// 完全匹配
    Match(MatchAddon),
    /// 部分匹配，仅在目录匹配Path时才可能有该类型
    PartialMatch,
    /// 不匹配
    MisMatch(MisMatchAddon),
    /// 匹配条件不充分，LazyMatch
    LazyMatch,
}

impl MatchResult {
    /// Convert a boolean to `MatchResult`, only applied to Path condition
    /// - When b is true: return `Match(MatchAddon::NonPath)`
    /// - When b is false: return `MisMatch(MisMatchAddon::Other)`
    fn from_bool(b: bool) -> Self {
        if b {
            MatchResult::Match(MatchAddon::NonPath)
        } else {
            MatchResult::MisMatch(MisMatchAddon::Other)
        }
    }
}

impl BitAnd for MatchResult {
    type Output = Self;

    /// 与操作符实现
    ///
    /// 优先级:  `MisMatch` > `PartialMatch` > `Match` > `LazyMatch`
    /// 使用 `&` 运算符调用
    fn bitand(self, other: Self) -> Self {
        match (self, other) {
            // 两个操作数均为 MisMatch 的情况
            (MatchResult::MisMatch(addon1), MatchResult::MisMatch(addon2)) => {
                // 优先保留 FullPathNotMatch 标记
                let result_addon = match (addon1, addon2) {
                    (MisMatchAddon::FullPathNotMatch, _) | (_, MisMatchAddon::FullPathNotMatch) => {
                        MisMatchAddon::FullPathNotMatch
                    }
                    (MisMatchAddon::DisjointPrefix, _) | (_, MisMatchAddon::DisjointPrefix) => {
                        MisMatchAddon::DisjointPrefix
                    }
                    _ => MisMatchAddon::Other,
                };
                MatchResult::MisMatch(result_addon)
            }
            // 任一操作数为 MisMatch 的情况
            (MatchResult::MisMatch(addon), _) | (_, MatchResult::MisMatch(addon)) => {
                MatchResult::MisMatch(addon)
            }
            // 任一操作数为 PartialMatch 的情况
            (MatchResult::PartialMatch, _) | (_, MatchResult::PartialMatch) => {
                MatchResult::PartialMatch
            }
            // 两个操作数均为 Match 的情况
            (MatchResult::Match(addon1), MatchResult::Match(addon2)) => {
                // 合并 MatchAddon 标记，优先级：Mixed > Path > NonPath
                let result_addon = match (addon1, addon2) {
                    (MatchAddon::Path, MatchAddon::Path) => MatchAddon::Path,
                    (MatchAddon::NonPath, MatchAddon::NonPath) => MatchAddon::NonPath,
                    _ => MatchAddon::Mixed,
                };
                MatchResult::Match(result_addon)
            }
            // 任一操作数为 Match 的情况
            (MatchResult::Match(addon), _) | (_, MatchResult::Match(addon)) => {
                MatchResult::Match(addon)
            }
            // 任一操作数为 LazyMatch 的情况
            (MatchResult::LazyMatch, MatchResult::LazyMatch) => MatchResult::LazyMatch,
        }
    }
}

impl BitOr for MatchResult {
    type Output = Self;

    /// 或操作符实现
    ///
    /// 优先级: `Match` > `PartialMatch` > `MisMatch` > `LazyMatch`
    /// 使用 `|` 运算符调用
    fn bitor(self, other: Self) -> Self {
        match (self, other) {
            // 两个操作数均为 Match 的情况
            (MatchResult::Match(addon1), MatchResult::Match(addon2)) => {
                // 合并 MatchAddon 标记，优先级：Mixed > Path > NonPath
                let result_addon = match (addon1, addon2) {
                    (MatchAddon::Path, MatchAddon::Path) => MatchAddon::Path,
                    (MatchAddon::NonPath, MatchAddon::NonPath) => MatchAddon::NonPath,
                    _ => MatchAddon::Mixed,
                };
                MatchResult::Match(result_addon)
            }
            // 任一操作数为 Match 的情况
            (MatchResult::Match(addon), _) | (_, MatchResult::Match(addon)) => {
                MatchResult::Match(addon)
            }

            // 任一操作数为 PartialMatch 的情况
            (MatchResult::PartialMatch, _) | (_, MatchResult::PartialMatch) => {
                MatchResult::PartialMatch
            }
            // OR 只有在两边都排除了整棵子树时才能剪枝。目录自身不满足时间条件
            // 或缺少该字段，都不能排除其后代。
            (MatchResult::MisMatch(left), MatchResult::MisMatch(right)) => {
                let result = match (left, right) {
                    (MisMatchAddon::Other, _) | (_, MisMatchAddon::Other) => MisMatchAddon::Other,
                    (MisMatchAddon::DisjointPrefix, MisMatchAddon::DisjointPrefix) => {
                        MisMatchAddon::DisjointPrefix
                    }
                    _ => MisMatchAddon::FullPathNotMatch,
                };
                MatchResult::MisMatch(result)
            }
            (MatchResult::MisMatch(_), _) | (_, MatchResult::MisMatch(_)) => {
                MatchResult::MisMatch(MisMatchAddon::Other)
            }
            // 两个操作数为 LazyMatch 的情况
            (MatchResult::LazyMatch, MatchResult::LazyMatch) => MatchResult::LazyMatch,
        }
    }
}

/// 匹配文件路径与模式，返回匹配结果
///
/// 该函数用于判断文件路径是否与给定的模式匹配，支持三种匹配结果：
/// - `MatchResult::Match`: 完全匹配，文件路径与模式完全匹配
/// - `MatchResult::PartialMatch`: 目录部分匹配，仅对目录有效，表示目录路径匹配模式的前缀
/// - `MatchResult::MisMatch`: 不匹配，文件路径与模式不匹配
///
/// # 参数
/// - `file_path`: 要匹配的文件路径
/// - `file_type`: 文件类型，可选值为"file"、"dir"或"symlink"
/// - `pattern`: 预编译的 glob Pattern
/// - `raw_value`: 原始 pattern 字符串（用于日志）
/// - `pattern_parts`: 按 '/' 分割后的各段
/// - `pattern_depth`: pattern 段数
/// - `has_double_wildcard`: 是否含 **
/// - `pattern_after_wildcard`: ** 之后的部分
struct PathPatternMatch<'a> {
    pattern: &'a Pattern,
    raw_value: &'a str,
    pattern_parts: &'a [String],
    pattern_depth: usize,
    has_double_wildcard: bool,
    pattern_after_wildcard: &'a [String],
}

/// Return the shallowest matching prefix. Prefixes are slices of the
/// candidate, not freshly joined strings. Preserve the legacy normalization
/// of empty components for inherited matches only.
fn first_matching_ancestor(path: &str, pattern: &PathPatternMatch<'_>) -> Option<usize> {
    let normalized;
    let path = if path.starts_with('/') || path.contains("//") {
        normalized = path
            .split('/')
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>()
            .join("/");
        normalized.as_str()
    } else {
        path
    };
    if path.is_empty() {
        return None;
    }
    // ** can match zero segments. A pattern made entirely of globstars
    // may even match the empty prefix.
    let min_depth = pattern
        .pattern_parts
        .iter()
        .filter(|part| part.as_str() != "**")
        .count();
    let count = if pattern.has_double_wildcard {
        usize::MAX
    } else {
        1
    };
    std::iter::once(0)
        .chain(path.match_indices('/').map(|(end, _)| end))
        .enumerate()
        .skip(min_depth)
        .take(count)
        .find_map(|(depth, end)| {
            #[cfg(test)]
            pruning::PREFIX_CHECKS.set(pruning::PREFIX_CHECKS.get() + 1);
            pattern
                .pattern
                .matches_with(&path[..end], GLOB_MATCH_OPTIONS)
                .then_some(depth)
        })
}

fn match_directory_prefix(
    file_path: &str,
    file_depth: usize,
    path_pattern: &PathPatternMatch<'_>,
) -> MatchResult {
    if !path_pattern.has_double_wildcard && file_depth >= path_pattern.pattern_depth {
        return MatchResult::MisMatch(MisMatchAddon::FullPathNotMatch);
    }
    let mut new_parts = Vec::new();
    let mut depth = 0;
    let mut hit_double_wildcard = false;
    for part in path_pattern.pattern_parts {
        if depth >= file_depth {
            break;
        }
        new_parts.push(part.as_str());
        if part == "**" {
            depth = file_depth;
            hit_double_wildcard = true;
        } else {
            depth += 1;
        }
    }
    let Ok(prefix) = Pattern::new(&new_parts.join("/")) else {
        return MatchResult::MisMatch(MisMatchAddon::Other);
    };
    if !prefix.matches_with(file_path, GLOB_MATCH_OPTIONS) {
        // The prefix stops at the first **. A mismatch here cannot be repaired by
        // appending components, unlike a nonmatching suffix after ** below.
        return MatchResult::MisMatch(MisMatchAddon::DisjointPrefix);
    }
    if hit_double_wildcard && !path_pattern.pattern_after_wildcard.is_empty() {
        let suffix_matches = path_pattern
            .pattern_after_wildcard
            .first()
            .is_some_and(|suffix| {
                Pattern::new(suffix).is_ok_and(|pattern| {
                    pattern.matches_with(
                        file_path.rsplit('/').next().unwrap_or(file_path),
                        GLOB_MATCH_OPTIONS,
                    )
                })
            });
        return if suffix_matches {
            MatchResult::PartialMatch
        } else {
            MatchResult::MisMatch(MisMatchAddon::Other)
        };
    }
    MatchResult::PartialMatch
}

fn match_path_with_pattern(
    file_path: &str,
    file_type: Option<&str>,
    path_pattern: &PathPatternMatch<'_>,
    inherited: Option<bool>,
) -> MatchResult {
    let PathPatternMatch {
        pattern, raw_value, ..
    } = *path_pattern;
    trace!(
        "[Filter:match_path_with_pattern] 开始匹配: pattern_value={}, file_path={}, file_type={:?}",
        raw_value, file_path, file_type
    );

    // 检查全路径匹配
    if pattern.matches_with(file_path, GLOB_MATCH_OPTIONS) {
        trace!(
            "[Filter:match_path_with_pattern] 全路径匹配成功: pattern_value={}, file_path={}",
            raw_value, file_path
        );
        return MatchResult::Match(MatchAddon::Path);
    }

    // 祖先路径匹配：当 file_depth > pattern_depth 时，截取祖先路径用原始 pattern 匹配
    // 因为 require_literal_separator=true，* 只匹配单段，** 匹配多段，
    // pattern.matches_with() 本身已正确处理两种情况，无需截断 pattern
    if inherited.unwrap_or_else(|| first_matching_ancestor(file_path, path_pattern).is_some()) {
        return MatchResult::Match(MatchAddon::Path);
    }

    // 如果不是目录，且祖先路径也没命中，直接返回 MisMatch
    if file_type != Some("dir") {
        trace!(
            "[Filter:match_path_with_pattern] 不是目录且祖先不匹配，返回NoMatch: file_path={}, file_type={:?}",
            file_path, file_type
        );
        return MatchResult::MisMatch(MisMatchAddon::FullPathNotMatch);
    }

    let depth = file_path.split('/').filter(|s| !s.is_empty()).count();
    match_directory_prefix(file_path, depth, path_pattern)
}

#[cfg(test)]
mod tests {
    #[path = "accessed_tests.rs"]
    mod accessed_tests;

    use super::*;
    use crate::AssertTestValue;

    // ==================== Helper Functions ====================

    /// Helper to parse a filter expression and evaluate it, returning `MatchResult`.
    fn eval(
        expr_str: &str,
        file_name: Option<&str>,
        file_path: Option<&str>,
        file_type: Option<&str>,
        modified_epoch: Option<i64>,
        size: Option<u64>,
        extension: Option<&str>,
    ) -> MatchResult {
        let expr = FilterExpression::parse(expr_str).assert_value("Failed to parse expression");
        let now_epoch = crate::time_util::now_secs();
        evaluate_filter(
            &expr,
            &FilterInput {
                file_name,
                file_path,
                file_type,
                modified_epoch,
                accessed_epoch: None,
                size,
                extension,
            },
            now_epoch,
            FilterMode::Include,
        )
    }

    macro_rules! eval_with_now {
        ($expr:expr, $name:expr, $path:expr, $kind:expr, $modified:expr, $size:expr, $extension:expr, $now:expr $(,)?) => {{
            let parsed = FilterExpression::parse($expr).assert_value("Failed to parse expression");
            evaluate_filter(
                &parsed,
                &FilterInput {
                    file_name: $name,
                    file_path: $path,
                    file_type: $kind,
                    modified_epoch: $modified,
                    accessed_epoch: None,
                    size: $size,
                    extension: $extension,
                },
                $now,
                FilterMode::Include,
            )
        }};
    }

    macro_rules! skip {
        ($match_expr:expr, $exclude_expr:expr, $name:expr, $path:expr, $kind:expr, $modified:expr, $size:expr, $extension:expr $(,)?) => {{
            let match_parsed = $match_expr.map(|value| {
                FilterExpression::parse(value).assert_value("Failed to parse match expr")
            });
            let exclude_parsed = $exclude_expr.map(|value| {
                FilterExpression::parse(value).assert_value("Failed to parse exclude expr")
            });
            should_skip(
                match_parsed.as_ref(),
                exclude_parsed.as_ref(),
                FilterInput {
                    file_name: $name,
                    file_path: $path,
                    file_type: $kind,
                    modified_epoch: $modified,
                    accessed_epoch: None,
                    size: $size,
                    extension: $extension,
                },
                None,
            )
        }};
    }

    // ==================== 7.0 Traversal integration contract (LazyMatch / referenced_fields) ====================

    #[test]
    fn test_referenced_fields_reports_modified_and_size_anywhere_in_the_tree() {
        let parse = |value: &str| FilterExpression::parse(value).assert_value("parse");
        assert_eq!(
            parse("name == \"*.log\"").referenced_fields(),
            ReferencedFields::default()
        );
        assert_eq!(
            parse("path == \"a/**\" and type == \"dir\" and extension == \"rs\" and dir_date <= 20240301")
                .referenced_fields(),
            ReferencedFields::default()
        );
        assert_eq!(
            parse("modified < 7d").referenced_fields(),
            ReferencedFields {
                modified: true,
                accessed: false,
                size: false
            }
        );
        assert_eq!(
            parse("size > 100").referenced_fields(),
            ReferencedFields {
                modified: false,
                accessed: false,
                size: true
            }
        );
        assert_eq!(
            parse("(name == \"*.rs\" or (size > 100 and modified < 7d))").referenced_fields(),
            ReferencedFields {
                modified: true,
                accessed: false,
                size: true
            }
        );
    }

    #[test]
    fn test_should_skip_lazy_modified_include_defaults_keep() {
        // 无 modified 时 include 表达式整体 LazyMatch → 默认保留，不是“跳过”。
        assert_eq!(
            skip!(
                Some("modified < 7d"),
                None::<&str>,
                Some("a.log"),
                Some("a.log"),
                Some("file"),
                None,
                None,
                Some("log")
            ),
            (false, false, true)
        );
    }

    #[test]
    fn test_should_skip_lazy_modified_exclude_falls_through() {
        assert_eq!(
            skip!(
                None::<&str>,
                Some("modified < 7d"),
                Some("d"),
                Some("d"),
                Some("dir"),
                None,
                None,
                Some("")
            ),
            (false, true, true)
        );
    }

    #[test]
    fn test_should_skip_missing_modified_never_proves_exclusion() {
        // 缺 modified 不构成排除证据：`Match(Path) & Lazy` 不再把目录判为排除；
        // 只有拿到 modified 且确实满足条件时才排除并剪枝。
        let exclude = "path == \"logs/**\" and modified < 30d";
        let now = crate::time_util::now_secs();
        let old = now - 60 * 86_400;
        let recent = now - 86_400;
        assert_eq!(
            skip!(
                None::<&str>,
                Some(exclude),
                Some("2024"),
                Some("logs/2024"),
                Some("dir"),
                None,
                None,
                Some("")
            ),
            (false, true, true)
        );
        assert_eq!(
            skip!(
                None::<&str>,
                Some(exclude),
                Some("2024"),
                Some("logs/2024"),
                Some("dir"),
                Some(old),
                None,
                Some("")
            ),
            (false, true, true)
        );
        assert_eq!(
            skip!(
                None::<&str>,
                Some(exclude),
                Some("2024"),
                Some("logs/2024"),
                Some("dir"),
                Some(recent),
                None,
                Some("")
            ),
            (true, false, false)
        );
    }

    #[test]
    fn test_should_skip_lazy_absorbed_prunes_include_or() {
        let now = crate::time_util::now_secs();
        // 缺 modified 时目录被隐藏 (true, ..)，有 modified 时被收集 (false, ..)。
        assert_eq!(
            skip!(
                Some("path == \"a/b\" or modified < 7d"),
                None::<&str>,
                Some("x"),
                Some("x"),
                Some("dir"),
                None,
                None,
                Some("")
            ),
            (true, true, true)
        );
        assert_eq!(
            skip!(
                Some("path == \"a/b\" or modified < 7d"),
                None::<&str>,
                Some("x"),
                Some("x"),
                Some("dir"),
                Some(now),
                None,
                Some("")
            ),
            (false, true, true)
        );
    }

    #[test]
    fn test_should_skip_size_none_vs_zero_dir() {
        assert_eq!(
            skip!(
                Some("size > 100"),
                None::<&str>,
                Some("d"),
                Some("d"),
                Some("dir"),
                None,
                None,
                Some("")
            ),
            (false, true, true)
        );
        assert_eq!(
            skip!(
                Some("size > 100"),
                None::<&str>,
                Some("d"),
                Some("d"),
                Some("dir"),
                None,
                Some(0),
                Some("")
            ),
            (true, true, true)
        );
    }

    #[test]
    fn test_should_skip_type_special_never_matches_file() {
        assert_eq!(
            skip!(
                Some("type == \"file\""),
                None::<&str>,
                Some("fifo"),
                Some("fifo"),
                Some("special"),
                None,
                Some(0),
                Some("")
            ),
            (true, false, true)
        );
        assert_eq!(
            skip!(
                Some("type != \"file\""),
                None::<&str>,
                Some("fifo"),
                Some("fifo"),
                Some("special"),
                None,
                Some(0),
                Some("")
            ),
            (false, false, true)
        );
    }

    // ==================== 7.1 Basic parsing / existing test updates ====================

    #[test]
    fn test_parse_basic_name_condition() {
        let expr = FilterExpression::parse("name == \"*.txt\"")
            .assert_value("test value should be present");
        assert_eq!(expr.count_nodes(), 1);
    }

    #[test]
    fn test_parse_basic_path_condition() {
        let expr = FilterExpression::parse("path == \"src/**\"")
            .assert_value("test value should be present");
        assert_eq!(expr.count_nodes(), 1);
    }

    #[test]
    fn test_parse_and_expression() {
        let expr = FilterExpression::parse("name == \"*.txt\" and size > 100")
            .assert_value("test value should be present");
        assert_eq!(expr.count_nodes(), 3); // And + 2 conditions
    }

    #[test]
    fn test_parse_or_expression() {
        let expr = FilterExpression::parse("name == \"*.txt\" or name == \"*.rs\"")
            .assert_value("test value should be present");
        assert_eq!(expr.count_nodes(), 3);
    }

    #[test]
    fn test_parse_parenthesized_expression() {
        let expr =
            FilterExpression::parse("(name == \"*.txt\" or name == \"*.rs\") and type == file")
                .assert_value("test value should be present");
        assert_eq!(expr.count_nodes(), 5);
    }

    #[test]
    fn test_basic_name_match() {
        let r = eval(
            "name == \"*.txt\"",
            Some("hello.txt"),
            None,
            None,
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));
    }

    #[test]
    fn test_basic_name_mismatch() {
        let r = eval(
            "name == \"*.txt\"",
            Some("hello.rs"),
            None,
            None,
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::MisMatch(MisMatchAddon::Other));
    }

    #[test]
    fn test_basic_type_match() {
        let r = eval("type == file", None, None, Some("file"), None, None, None);
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));
    }

    #[test]
    fn test_basic_size_match() {
        let r = eval("size > 100", None, None, None, None, Some(200), None);
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));
    }

    #[test]
    fn test_basic_extension_match() {
        let r = eval(
            "extension == \"rs\"",
            None,
            None,
            None,
            None,
            None,
            Some("rs"),
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));
    }

    // ==================== 7.2 glob * vs ** basic behavior ====================

    #[test]
    fn test_glob_star_does_not_match_slash() {
        // path=="a/*/c" should NOT match "a/x/y/c" (single star can't cross /)
        let r = eval(
            "path == \"a/*/c\"",
            None,
            Some("a/x/y/c"),
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::MisMatch(MisMatchAddon::FullPathNotMatch));
    }

    #[test]
    fn test_glob_star_matches_single_component() {
        // path=="a/*/c" should match "a/x/c"
        let r = eval(
            "path == \"a/*/c\"",
            None,
            Some("a/x/c"),
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::Path));
    }

    #[test]
    fn test_glob_doublestar_matches_multi_components() {
        // path=="a/**/c" should match "a/x/y/c"
        let r = eval(
            "path == \"a/**/c\"",
            None,
            Some("a/x/y/c"),
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::Path));
    }

    #[test]
    fn test_glob_doublestar_matches_zero_components() {
        // path=="a/**/c" should match "a/c"
        let r = eval(
            "path == \"a/**/c\"",
            None,
            Some("a/c"),
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::Path));
    }

    #[test]
    fn test_glob_name_star_matches() {
        // name == "test_*" matches "test_hello"
        let r = eval(
            "name == \"test_*\"",
            Some("test_hello"),
            None,
            None,
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));
    }

    #[test]
    fn test_glob_name_star_no_match() {
        let r = eval(
            "name == \"test_*\"",
            Some("other_hello"),
            None,
            None,
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::MisMatch(MisMatchAddon::Other));
    }

    #[test]
    fn test_glob_name_question_mark() {
        // ? matches single character
        let r = eval(
            "name == \"test_?\"",
            Some("test_a"),
            None,
            None,
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));

        let r2 = eval(
            "name == \"test_?\"",
            Some("test_ab"),
            None,
            None,
            None,
            None,
            None,
        );
        assert_eq!(r2, MatchResult::MisMatch(MisMatchAddon::Other));
    }

    #[test]
    fn test_glob_extension_star() {
        let r = eval(
            "extension == \"t*\"",
            None,
            None,
            None,
            None,
            None,
            Some("txt"),
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));

        let r2 = eval(
            "extension == \"t*\"",
            None,
            None,
            None,
            None,
            None,
            Some("rs"),
        );
        assert_eq!(r2, MatchResult::MisMatch(MisMatchAddon::Other));
    }

    #[test]
    fn test_glob_extension_question_mark() {
        let r = eval(
            "extension == \"r?\"",
            None,
            None,
            None,
            None,
            None,
            Some("rs"),
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));

        let r2 = eval(
            "extension == \"r?\"",
            None,
            None,
            None,
            None,
            None,
            Some("rust"),
        );
        assert_eq!(r2, MatchResult::MisMatch(MisMatchAddon::Other));
    }

    // ==================== 7.3 ** whitelist partial matching ====================

    // ** at beginning: path == "**/target"
    #[test]
    fn test_whitelist_doublestar_at_start_depth1_no_match() {
        // "src" (depth 1, dir) -> does not match "**/target", but could have descendants
        let (skip, cont, check) = skip!(
            Some("path == \"**/target\""),
            None,
            Some("src"),
            Some("src"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!((skip, cont, check), (true, true, true));
    }

    #[test]
    fn test_whitelist_doublestar_at_start_full_match() {
        // "src/app/target" (depth 3, dir) -> full path matches "**/target"
        let (skip, cont, check) = skip!(
            Some("path == \"**/target\""),
            None,
            Some("target"),
            Some("src/app/target"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!((skip, cont, check), (false, true, false));
    }

    // ** in middle: path == "src/**/test"
    #[test]
    fn test_whitelist_doublestar_in_middle_prefix_match() {
        // "src" (depth 1, dir) -> partial match prefix
        let (skip, cont, check) = skip!(
            Some("path == \"src/**/test\""),
            None,
            Some("src"),
            Some("src"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!((skip, cont, check), (true, true, true));
    }

    #[test]
    fn test_whitelist_doublestar_in_middle_consume() {
        // "src/app" (depth 2, dir) -> ** consumes
        let (skip, cont, check) = skip!(
            Some("path == \"src/**/test\""),
            None,
            Some("app"),
            Some("src/app"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!((skip, cont, check), (true, true, true));
    }

    #[test]
    fn test_whitelist_doublestar_in_middle_deep_match() {
        // "src/app/lib/test" (depth 4, dir) -> full path matches
        let (skip, cont, check) = skip!(
            Some("path == \"src/**/test\""),
            None,
            Some("test"),
            Some("src/app/lib/test"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!((skip, cont, check), (false, true, false));
    }

    #[test]
    fn test_whitelist_doublestar_in_middle_prefix_no_match() {
        // "other" (depth 1, dir) -> prefix doesn't match "src"
        // MisMatch(Other) in whitelist -> skip entry, but continue scan for dirs (is_dir=true)
        // because MisMatch(Other) doesn't definitively exclude all descendants
        let (skip, cont, check) = skip!(
            Some("path == \"src/**/test\""),
            None,
            Some("other"),
            Some("other"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!((skip, cont, check), (true, true, true));
    }

    #[test]
    fn test_whitelist_doublestar_in_middle_zero_match() {
        // "src/test" (depth 2, dir) -> ** matches zero layers
        let (skip, cont, check) = skip!(
            Some("path == \"src/**/test\""),
            None,
            Some("test"),
            Some("src/test"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!((skip, cont, check), (false, true, false));
    }

    // ** at end: path == "src/**"
    #[test]
    fn test_whitelist_doublestar_at_end_prefix() {
        // "src" (depth 1, dir) -> partial match
        let (skip, cont, check) = skip!(
            Some("path == \"src/**\""),
            None,
            Some("src"),
            Some("src"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!((skip, cont, check), (true, true, true));
    }

    #[test]
    fn test_whitelist_doublestar_at_end_match() {
        // "src/anything" (depth 2, file) -> full path matches
        let (skip, cont, check) = skip!(
            Some("path == \"src/**\""),
            None,
            Some("anything"),
            Some("src/anything"),
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!((skip, cont, check), (false, false, false));
    }

    #[test]
    fn test_whitelist_doublestar_at_end_deep_match() {
        // "src/a/b/c" (depth 4, dir) -> full path matches
        let (skip, cont, check) = skip!(
            Some("path == \"src/**\""),
            None,
            Some("c"),
            Some("src/a/b/c"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!((skip, cont, check), (false, true, false));
    }

    #[test]
    fn test_whitelist_doublestar_at_end_no_match() {
        // "other" (depth 1, dir) -> doesn't match "src/**"
        // MisMatch(Other) in whitelist -> skip entry, but continue scan for dirs
        let (skip, cont, check) = skip!(
            Some("path == \"src/**\""),
            None,
            Some("other"),
            Some("other"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!((skip, cont, check), (true, true, true));
    }

    // ==================== 7.4 ** blacklist partial matching ====================

    // ** at beginning (exclude): exclude == "**/temp*"
    #[test]
    fn test_blacklist_doublestar_at_start_no_match() {
        // "data" (depth 1, dir) -> doesn't match temp*, should NOT be skipped by blacklist
        let (skip, cont, check) = skip!(
            None,
            Some("path == \"**/temp*\""),
            Some("data"),
            Some("data"),
            Some("dir"),
            None,
            None,
            None,
        );
        // Blacklist doesn't match, no whitelist -> default behavior
        assert_eq!((skip, cont, check), (false, true, true));
    }

    #[test]
    fn test_blacklist_doublestar_at_start_nested_no_match() {
        // "data/logs" (depth 2, dir) -> doesn't match temp*
        let (skip, cont, check) = skip!(
            None,
            Some("path == \"**/temp*\""),
            Some("logs"),
            Some("data/logs"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!((skip, cont, check), (false, true, true));
    }

    #[test]
    fn test_blacklist_doublestar_at_start_full_match() {
        // "data/temp_cache" (depth 2, dir) -> full path matches "**/temp*"
        let (skip, cont, check) = skip!(
            None,
            Some("path == \"**/temp*\""),
            Some("temp_cache"),
            Some("data/temp_cache"),
            Some("dir"),
            None,
            None,
            None,
        );
        // Path blacklist => skip, no continue, no check
        assert_eq!((skip, cont, check), (true, false, false));
    }

    #[test]
    fn test_blacklist_doublestar_at_start_root_match() {
        // "temp_dir" (depth 1, dir) -> matches "**/temp*"
        let (skip, cont, check) = skip!(
            None,
            Some("path == \"**/temp*\""),
            Some("temp_dir"),
            Some("temp_dir"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!((skip, cont, check), (true, false, false));
    }

    #[test]
    fn test_blacklist_doublestar_at_start_deep_match() {
        // "a/b/c/temp_x" (depth 4, dir) -> matches "**/temp*"
        let (skip, cont, check) = skip!(
            None,
            Some("path == \"**/temp*\""),
            Some("temp_x"),
            Some("a/b/c/temp_x"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!((skip, cont, check), (true, false, false));
    }

    // ** in middle (exclude): exclude == "logs/**/debug"
    #[test]
    fn test_blacklist_doublestar_in_middle_prefix() {
        // "logs" (depth 1, dir) -> prefix matches blacklist
        let (skip, cont, check) = skip!(
            None,
            Some("path == \"logs/**/debug\""),
            Some("logs"),
            Some("logs"),
            Some("dir"),
            None,
            None,
            None,
        );
        // PartialMatch on blacklist -> skip entry, continue scan, check children
        assert_eq!((skip, cont, check), (true, true, true));
    }

    #[test]
    fn test_blacklist_doublestar_in_middle_consume() {
        // "logs/app" (depth 2, dir) -> truncated pattern "logs/**" matches "logs/app",
        // but pattern_after_wildcard=["debug"], file_last="app" doesn't match "debug"
        // -> MisMatch(Other) -> blacklist doesn't match -> flows to default (no whitelist)
        let (skip, cont, check) = skip!(
            None,
            Some("path == \"logs/**/debug\""),
            Some("app"),
            Some("logs/app"),
            Some("dir"),
            None,
            None,
            None,
        );
        // Not matched by blacklist -> default: no skip, continue scan
        assert_eq!((skip, cont, check), (false, true, true));
    }

    #[test]
    fn test_blacklist_doublestar_in_middle_full_match() {
        // "logs/app/debug" (depth 3, dir) -> full path matches
        let (skip, cont, check) = skip!(
            None,
            Some("path == \"logs/**/debug\""),
            Some("debug"),
            Some("logs/app/debug"),
            Some("dir"),
            None,
            None,
            None,
        );
        // Full match blacklist with Path -> skip, no continue
        assert_eq!((skip, cont, check), (true, false, false));
    }

    #[test]
    fn test_blacklist_doublestar_in_middle_prefix_no_match() {
        // "src" (depth 1, dir) -> prefix doesn't match "logs"
        let (skip, cont, check) = skip!(
            None,
            Some("path == \"logs/**/debug\""),
            Some("src"),
            Some("src"),
            Some("dir"),
            None,
            None,
            None,
        );
        // Not matched by blacklist -> default
        assert_eq!((skip, cont, check), (false, true, true));
    }

    #[test]
    fn test_blacklist_doublestar_in_middle_not_match_suffix() {
        // "logs/app/info" (depth 3, dir) -> doesn't match "debug"
        let (skip, cont, check) = skip!(
            None,
            Some("path == \"logs/**/debug\""),
            Some("info"),
            Some("logs/app/info"),
            Some("dir"),
            None,
            None,
            None,
        );
        // Doesn't fully match -> not skipped by blacklist
        assert_eq!((skip, cont, check), (false, true, true));
    }

    // ** at end (exclude): exclude == "tmp/**"
    #[test]
    fn test_blacklist_doublestar_at_end_prefix() {
        // "tmp" (depth 1, dir) -> partial match
        let (skip, cont, check) = skip!(
            None,
            Some("path == \"tmp/**\""),
            Some("tmp"),
            Some("tmp"),
            Some("dir"),
            None,
            None,
            None,
        );
        // PartialMatch blacklist -> skip entry, continue scan
        assert_eq!((skip, cont, check), (true, true, true));
    }

    #[test]
    fn test_blacklist_doublestar_at_end_full_match() {
        // "tmp/anything" (depth 2, dir) -> full path matches
        let (skip, cont, check) = skip!(
            None,
            Some("path == \"tmp/**\""),
            Some("anything"),
            Some("tmp/anything"),
            Some("dir"),
            None,
            None,
            None,
        );
        // Path blacklist -> skip, no continue
        assert_eq!((skip, cont, check), (true, false, false));
    }

    #[test]
    fn test_blacklist_doublestar_at_end_deep_match() {
        // "tmp/a/b/c" (depth 4, dir) -> full path matches
        let (skip, cont, check) = skip!(
            None,
            Some("path == \"tmp/**\""),
            Some("c"),
            Some("tmp/a/b/c"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!((skip, cont, check), (true, false, false));
    }

    #[test]
    fn test_blacklist_doublestar_at_end_no_match() {
        // "src" (depth 1, dir) -> doesn't match "tmp/**"
        let (skip, cont, check) = skip!(
            None,
            Some("path == \"tmp/**\""),
            Some("src"),
            Some("src"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!((skip, cont, check), (false, true, true));
    }

    // ==================== 7.5 Whitelist + Blacklist combination ====================

    #[test]
    fn test_blacklist_priority_over_whitelist() {
        // match: path == "src/**", exclude: name == "*.tmp"
        // File "src/data.tmp" matches whitelist but also blacklist -> blacklist wins
        let (skip, _cont, _check) = skip!(
            Some("path == \"src/**\""),
            Some("name == \"*.tmp\""),
            Some("data.tmp"),
            Some("src/data.tmp"),
            Some("file"),
            None,
            None,
            None,
        );
        assert!(
            skip,
            "Blacklist should take priority, entry should be skipped"
        );
    }

    #[test]
    fn test_whitelist_match_blacklist_no_match() {
        // match: path == "src/**", exclude: name == "*.tmp"
        // File "src/data.rs" matches whitelist, not blacklist -> keep
        let (skip, cont, check) = skip!(
            Some("path == \"src/**\""),
            Some("name == \"*.tmp\""),
            Some("data.rs"),
            Some("src/data.rs"),
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!((skip, cont, check), (false, false, false));
    }

    // ==================== 7.6 Modified absolute time tests ====================

    // Parsing tests
    #[test]
    fn test_parse_modified_iso_date() {
        let expr = FilterExpression::parse("modified > \"2025-01-15\"");
        assert!(expr.is_ok(), "Should parse ISO 8601 date");
    }

    #[test]
    fn test_parse_modified_compact_date() {
        let expr = FilterExpression::parse("modified > 20250115");
        assert!(expr.is_ok(), "Should parse compact date YYYYMMDD");
    }

    #[test]
    fn test_parse_modified_rejects_truncated_units_and_loose_dates() {
        // 单位必须完整消费，日期必须固定宽度，紧凑日期必须正好 8 位；这些曾在旧实现里被截断接受。
        for expression in [
            "modified > 12h",
            "modified > 3days",
            "modified > 1e3",
            "modified > \"2024-1-1\"",
            "modified > \"2024-01-01T8:00:00\"",
            "modified > 202401011",
            "modified > 020250101",
        ] {
            assert!(
                FilterExpression::parse(expression).is_err(),
                "Should reject {expression}"
            );
        }
        // 前导零数值仍是相对天数，不是被截断的日期。
        let leading_zero = FilterExpression::parse("modified > 00000101").assert_value("parse");
        assert!(leading_zero.has_relative_time_condition());
    }

    #[test]
    fn test_parse_modified_relative_days_with_suffix() {
        let expr = FilterExpression::parse("modified < 3d");
        assert!(expr.is_ok(), "Should parse relative days with d suffix");
    }

    #[test]
    fn test_parse_modified_relative_days_numeric() {
        let expr = FilterExpression::parse("modified < 30");
        assert!(
            expr.is_ok(),
            "Should parse relative days as plain number (<30 days)"
        );
    }

    #[test]
    fn test_parse_modified_relative_days_fractional() {
        let expr = FilterExpression::parse("modified < 0.5");
        assert!(expr.is_ok(), "Should parse fractional relative days");
    }

    #[test]
    fn test_parse_modified_eq_relative_days_error() {
        let expr = FilterExpression::parse("modified == 3d");
        assert!(
            expr.is_err(),
            "Relative days should not support == operator"
        );
    }

    #[test]
    fn test_parse_modified_eq_plain_number_relative_error() {
        // modified == 30 -> 30 < 10000000, so it's relative days, and == is invalid
        let expr = FilterExpression::parse("modified == 30");
        assert!(
            expr.is_err(),
            "Relative days (plain number <10000000) should not support =="
        );
    }

    // Absolute time == day granularity tests
    #[test]
    fn test_modified_eq_absolute_same_day_start() {
        // modified == "2025-01-15", file mtime = 2025-01-15 00:00:00 -> match
        let target_epoch = date_to_epoch(2025, 1, 15, 0, 0, 0);
        let file_epoch = date_to_epoch(2025, 1, 15, 0, 0, 0);
        let r = eval_with_now!(
            "modified == \"2025-01-15\"",
            None,
            None,
            None,
            Some(file_epoch),
            None,
            None,
            target_epoch + 86400, // now doesn't matter for absolute ==
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));
    }

    #[test]
    fn test_modified_eq_absolute_same_day_end() {
        // modified == "2025-01-15", file mtime = 2025-01-15 23:59:59 -> match (same day)
        let file_epoch = date_to_epoch(2025, 1, 15, 23, 59, 59);
        let r = eval_with_now!(
            "modified == \"2025-01-15\"",
            None,
            None,
            None,
            Some(file_epoch),
            None,
            None,
            file_epoch + 86400,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));
    }

    #[test]
    fn test_modified_eq_absolute_next_day() {
        // modified == "2025-01-15", file mtime = 2025-01-16 00:00:00 -> no match
        let file_epoch = date_to_epoch(2025, 1, 16, 0, 0, 0);
        let r = eval_with_now!(
            "modified == \"2025-01-15\"",
            None,
            None,
            None,
            Some(file_epoch),
            None,
            None,
            file_epoch + 86400,
        );
        assert_eq!(r, MatchResult::MisMatch(MisMatchAddon::Other));
    }

    #[test]
    fn test_modified_eq_absolute_prev_day() {
        // modified == "2025-01-15", file mtime = 2025-01-14 23:59:59 -> no match
        let file_epoch = date_to_epoch(2025, 1, 14, 23, 59, 59);
        let r = eval_with_now!(
            "modified == \"2025-01-15\"",
            None,
            None,
            None,
            Some(file_epoch),
            None,
            None,
            file_epoch + 86400 * 2,
        );
        assert_eq!(r, MatchResult::MisMatch(MisMatchAddon::Other));
    }

    #[test]
    fn test_modified_eq_compact_format() {
        // modified == 20250115, same behavior as quoted
        let file_epoch = date_to_epoch(2025, 1, 15, 12, 0, 0);
        let r = eval_with_now!(
            "modified == 20250115",
            None,
            None,
            None,
            Some(file_epoch),
            None,
            None,
            file_epoch + 86400,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));
    }

    // Absolute time comparison operators
    #[test]
    fn test_modified_gt_absolute() {
        // modified > "2025-01-15", file mtime = 2025-01-16 -> match
        let file_epoch = date_to_epoch(2025, 1, 16, 0, 0, 0);
        let r = eval_with_now!(
            "modified > \"2025-01-15\"",
            None,
            None,
            None,
            Some(file_epoch),
            None,
            None,
            file_epoch + 86400,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));
    }

    #[test]
    fn test_modified_gt_absolute_same_day() {
        // modified > "2025-01-15", file mtime = 2025-01-15 00:00:00 -> no match (not strictly greater)
        let target_epoch = date_to_epoch(2025, 1, 15, 0, 0, 0);
        let file_epoch = date_to_epoch(2025, 1, 15, 0, 0, 0);
        let r = eval_with_now!(
            "modified > \"2025-01-15\"",
            None,
            None,
            None,
            Some(file_epoch),
            None,
            None,
            target_epoch + 86400 * 10,
        );
        assert_eq!(r, MatchResult::MisMatch(MisMatchAddon::Other));
    }

    #[test]
    fn test_modified_lt_absolute() {
        // modified < "2025-01-15", file mtime = 2025-01-14 -> match
        let file_epoch = date_to_epoch(2025, 1, 14, 0, 0, 0);
        let r = eval_with_now!(
            "modified < \"2025-01-15\"",
            None,
            None,
            None,
            Some(file_epoch),
            None,
            None,
            file_epoch + 86400 * 10,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));
    }

    #[test]
    fn test_modified_ge_absolute() {
        // modified >= "2025-01-15", file mtime = 2025-01-15 00:00:00 -> match
        let file_epoch = date_to_epoch(2025, 1, 15, 0, 0, 0);
        let r = eval_with_now!(
            "modified >= \"2025-01-15\"",
            None,
            None,
            None,
            Some(file_epoch),
            None,
            None,
            file_epoch + 86400 * 10,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));
    }

    #[test]
    fn test_modified_le_absolute() {
        // modified <= "2025-01-15", file mtime = 2025-01-15 23:59:59 -> match
        let file_epoch = date_to_epoch(2025, 1, 15, 23, 59, 59);
        let target_epoch = date_to_epoch(2025, 1, 15, 0, 0, 0);
        let r = eval_with_now!(
            "modified <= \"2025-01-15\"",
            None,
            None,
            None,
            Some(file_epoch),
            None,
            None,
            target_epoch + 86400 * 10,
        );
        // file_epoch (Jan 15 23:59:59) <= target_epoch (Jan 15 00:00:00)? No, file_epoch > target_epoch
        assert_eq!(r, MatchResult::MisMatch(MisMatchAddon::Other));
    }

    #[test]
    fn test_modified_le_absolute_before() {
        // modified <= "2025-01-15", file mtime = 2025-01-14 -> match
        let file_epoch = date_to_epoch(2025, 1, 14, 23, 59, 59);
        let r = eval_with_now!(
            "modified <= \"2025-01-15\"",
            None,
            None,
            None,
            Some(file_epoch),
            None,
            None,
            file_epoch + 86400 * 10,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));
    }

    // Modified combination tests
    #[test]
    fn test_modified_absolute_and_size() {
        let file_epoch = date_to_epoch(2025, 1, 16, 0, 0, 0);
        let r = eval_with_now!(
            "modified > \"2025-01-15\" and size > 1000",
            None,
            None,
            None,
            Some(file_epoch),
            Some(2000),
            None,
            file_epoch + 86400,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));
    }

    #[test]
    fn test_modified_absolute_time_range() {
        // modified < "2025-03-01" and modified > "2025-01-01"
        let file_epoch = date_to_epoch(2025, 2, 15, 0, 0, 0);
        let r = eval_with_now!(
            "modified < \"2025-03-01\" and modified > \"2025-01-01\"",
            None,
            None,
            None,
            Some(file_epoch),
            None,
            None,
            file_epoch + 86400 * 30,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));
    }

    #[test]
    fn test_modified_absolute_time_range_outside() {
        // modified < "2025-03-01" and modified > "2025-01-01" but file is from 2024
        let file_epoch = date_to_epoch(2024, 6, 15, 0, 0, 0);
        let r = eval_with_now!(
            "modified < \"2025-03-01\" and modified > \"2025-01-01\"",
            None,
            None,
            None,
            Some(file_epoch),
            None,
            None,
            file_epoch + 86400 * 365,
        );
        assert_eq!(r, MatchResult::MisMatch(MisMatchAddon::Other));
    }

    // Relative days tests (ensure backward compatibility)
    #[test]
    fn test_modified_relative_days_less_than() {
        // modified < 3d, file modified 1 day ago -> match
        let now = 1_000_000;
        let file_epoch = now - 86400; // 1 day ago
        let r = eval_with_now!(
            "modified < 3d",
            None,
            None,
            None,
            Some(file_epoch),
            None,
            None,
            now,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));
    }

    #[test]
    fn test_modified_relative_days_greater_than() {
        // modified > 3d, file modified 5 days ago -> match (file_days=5 > 3)
        let now = 1_000_000;
        let file_epoch = now - 86400 * 5;
        let r = eval_with_now!(
            "modified > 3d",
            None,
            None,
            None,
            Some(file_epoch),
            None,
            None,
            now,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));
    }

    #[test]
    fn test_modified_relative_days_no_match() {
        // modified < 3d, file modified 5 days ago -> no match (file_days=5 >= 3)
        let now = 1_000_000;
        let file_epoch = now - 86400 * 5;
        let r = eval_with_now!(
            "modified < 3d",
            None,
            None,
            None,
            Some(file_epoch),
            None,
            None,
            now,
        );
        assert_eq!(r, MatchResult::MisMatch(MisMatchAddon::Other));
    }

    // ==================== 7.7 Short-circuit evaluation ====================

    #[test]
    fn test_and_short_circuit_left_mismatch() {
        // name == "*.txt" and size > 100
        // name doesn't match -> And short-circuits, result is MisMatch
        let r = eval(
            "name == \"*.txt\" and size > 100",
            Some("hello.rs"),
            None,
            None,
            None,
            Some(200),
            None,
        );
        assert_eq!(r, MatchResult::MisMatch(MisMatchAddon::Other));
    }

    #[test]
    fn test_or_short_circuit_left_match() {
        // name == "*.txt" or size > 100
        // name matches -> Or short-circuits, result is Match(NonPath)
        let r = eval(
            "name == \"*.txt\" or size > 100",
            Some("hello.txt"),
            None,
            None,
            None,
            Some(50),
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));
    }

    #[test]
    fn test_and_short_circuit_left_not_support() {
        // name == "*.txt" and modified < 3d  (no modified_epoch provided -> LazyMatch)
        let now = 1_000_000_i64;
        let r = eval_with_now!(
            "name == \"*.txt\" and modified < 3d",
            Some("hello.txt"),
            None,
            None,
            None, // no modified_epoch -> LazyMatch
            None,
            None,
            now,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));
    }

    // ==================== 7.8 CompareOp / precompiled Pattern ====================

    #[test]
    fn test_compare_op_parsing() {
        assert_eq!(Lexer::parse_operator("=="), Some(CompareOp::Eq));
        assert_eq!(Lexer::parse_operator("!="), Some(CompareOp::Ne));
        assert_eq!(Lexer::parse_operator("<"), Some(CompareOp::Lt));
        assert_eq!(Lexer::parse_operator(">"), Some(CompareOp::Gt));
        assert_eq!(Lexer::parse_operator("<="), Some(CompareOp::Le));
        assert_eq!(Lexer::parse_operator(">="), Some(CompareOp::Ge));
        assert_eq!(Lexer::parse_operator("~"), None);
    }

    #[test]
    fn test_compare_op_size_all_operators() {
        // Eq
        let r = eval("size == 100", None, None, None, None, Some(100), None);
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));

        // Lt
        let r = eval("size < 100", None, None, None, None, Some(50), None);
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));

        // Gt
        let r = eval("size > 100", None, None, None, None, Some(200), None);
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));

        // Le
        let r = eval("size <= 100", None, None, None, None, Some(100), None);
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));

        // Ge
        let r = eval("size >= 100", None, None, None, None, Some(100), None);
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));

        // Ne (size doesn't support != in current implementation, returns MisMatch)
        let r = eval("size != 100", None, None, None, None, Some(200), None);
        // Size only supports ==, <, >, <=, >= — != falls through to false
        assert_eq!(r, MatchResult::MisMatch(MisMatchAddon::Other));
    }

    #[test]
    fn test_precompiled_pattern_name() {
        // Verify precompiled pattern works correctly
        let r1 = eval(
            "name == \"hello_*\"",
            Some("hello_world"),
            None,
            None,
            None,
            None,
            None,
        );
        assert_eq!(r1, MatchResult::Match(MatchAddon::NonPath));

        let r2 = eval(
            "name == \"hello_*\"",
            Some("goodbye"),
            None,
            None,
            None,
            None,
            None,
        );
        assert_eq!(r2, MatchResult::MisMatch(MisMatchAddon::Other));
    }

    #[test]
    fn test_precompiled_pattern_extension() {
        let r1 = eval(
            "extension == \"t?t\"",
            None,
            None,
            None,
            None,
            None,
            Some("txt"),
        );
        assert_eq!(r1, MatchResult::Match(MatchAddon::NonPath));

        let r2 = eval(
            "extension == \"t?t\"",
            None,
            None,
            None,
            None,
            None,
            Some("ts"),
        );
        assert_eq!(r2, MatchResult::MisMatch(MisMatchAddon::Other));
    }

    #[test]
    fn test_precompiled_pattern_path() {
        let r = eval(
            "path == \"src/main.rs\"",
            None,
            Some("src/main.rs"),
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::Path));
    }

    #[test]
    fn test_name_ne_operator() {
        let r = eval(
            "name != \"*.tmp\"",
            Some("hello.rs"),
            None,
            None,
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));

        let r2 = eval(
            "name != \"*.tmp\"",
            Some("data.tmp"),
            None,
            None,
            None,
            None,
            None,
        );
        assert_eq!(r2, MatchResult::MisMatch(MisMatchAddon::Other));
    }

    // ==================== 7.9 Compound filter conditions ====================

    // Path + file attribute combinations
    #[test]
    fn test_compound_path_and_type_file() {
        // path == "src/**" and type == file
        // directory "src" -> path partial match, type = dir != file -> And(PartialMatch, MisMatch) -> MisMatch
        // But short-circuit: PartialMatch is not MisMatch, so right side is evaluated
        let r = eval(
            "path == \"src/**\" and type == file",
            Some("src"),
            Some("src"),
            Some("dir"),
            None,
            None,
            None,
        );
        // PartialMatch & MisMatch(Other) => MisMatch(Other)
        assert_eq!(r, MatchResult::MisMatch(MisMatchAddon::Other));
    }

    #[test]
    fn test_compound_path_and_name_dir() {
        // path == "src/**" and name == "*.rs"
        // directory "src/app" -> path partial match, name "app" != "*.rs" -> MisMatch
        let r = eval(
            "path == \"src/**\" and name == \"*.rs\"",
            Some("app"),
            Some("src/app"),
            Some("dir"),
            None,
            None,
            None,
        );
        // PartialMatch & MisMatch(Other) => MisMatch(Other)
        assert_eq!(r, MatchResult::MisMatch(MisMatchAddon::Other));
    }

    #[test]
    fn test_compound_path_and_name_file_match() {
        // path == "src/**" and name == "*.rs"
        // file "src/main.rs" -> path matches, name matches
        let r = eval(
            "path == \"src/**\" and name == \"*.rs\"",
            Some("main.rs"),
            Some("src/main.rs"),
            Some("file"),
            None,
            None,
            None,
        );
        // Match(Path) & Match(NonPath) => Match(Mixed)
        assert_eq!(r, MatchResult::Match(MatchAddon::Mixed));
    }

    #[test]
    fn test_compound_path_and_size_dir() {
        // path == "src/**" and size > 1000
        // directory "src" -> path partial match, size not provided -> PartialMatch
        let r = eval(
            "path == \"src/**\" and size > 1000",
            Some("src"),
            Some("src"),
            Some("dir"),
            None,
            None,
            None,
        );
        // PartialMatch & LazyMatch => PartialMatch
        assert_eq!(r, MatchResult::PartialMatch);
    }

    // Or combination paths
    #[test]
    fn test_compound_or_paths_first_match() {
        // path == "src/**" or path == "lib/**"
        // dir "src" -> partial match on first
        let r = eval(
            "path == \"src/**\" or path == \"lib/**\"",
            Some("src"),
            Some("src"),
            Some("dir"),
            None,
            None,
            None,
        );
        // PartialMatch | ... => at least PartialMatch
        assert_eq!(r, MatchResult::PartialMatch);
    }

    #[test]
    fn test_compound_or_paths_second_match() {
        // path == "src/**" or path == "lib/**"
        // dir "lib" -> no match first, partial match second
        let r = eval(
            "path == \"src/**\" or path == \"lib/**\"",
            Some("lib"),
            Some("lib"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::PartialMatch);
    }

    #[test]
    fn test_compound_or_paths_neither() {
        // path == "src/**" or path == "lib/**"
        // dir "other" -> no match either
        let r = eval(
            "path == \"src/**\" or path == \"lib/**\"",
            Some("other"),
            Some("other"),
            Some("dir"),
            None,
            None,
            None,
        );
        // MisMatch | MisMatch => MisMatch
        assert!(matches!(r, MatchResult::MisMatch(_)));
    }

    #[test]
    fn test_compound_or_path_and_name() {
        // path == "**/test" or name == "*.log"
        // dir "src" -> path PartialMatch (** at start), name MisMatch
        let r = eval(
            "path == \"**/test\" or name == \"*.log\"",
            Some("src"),
            Some("src"),
            Some("dir"),
            None,
            None,
            None,
        );
        // MisMatch(Other) | MisMatch(Other) => MisMatch; but ** at start -> needs partial check
        // The path "src" doesn't match "**/test" fully; it's a dir, partial match check:
        // truncated pattern for depth 1 = "**", matches "src" -> but pattern_after_wildcard = ["test"],
        // file_last = "src", "src" doesn't match "test" -> MisMatch(Other)
        // So: MisMatch(Other) | MisMatch(Other) => MisMatch(Other)
        assert!(matches!(r, MatchResult::MisMatch(_)));
    }

    // And + Or + parentheses
    #[test]
    fn test_compound_parenthesized_or_and_type() {
        // (path == "a/**" or path == "b/**") and type == file
        // dir "a" -> partial match path, type dir != file -> MisMatch
        let r = eval(
            "(path == \"a/**\" or path == \"b/**\") and type == file",
            Some("a"),
            Some("a"),
            Some("dir"),
            None,
            None,
            None,
        );
        // PartialMatch & MisMatch(Other) => MisMatch(Other)
        assert_eq!(r, MatchResult::MisMatch(MisMatchAddon::Other));
    }

    #[test]
    fn test_compound_parenthesized_or_and_type_file_match() {
        // (path == "a/**" or path == "b/**") and type == file
        // file "a/x" -> path matches, type file -> Match
        let r = eval(
            "(path == \"a/**\" or path == \"b/**\") and type == file",
            Some("x"),
            Some("a/x"),
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::Mixed));
    }

    #[test]
    fn test_compound_path_and_or_names() {
        // path == "src/**" and (name == "*.rs" or name == "*.toml")
        // file "src/Cargo.toml" -> path match, name match (second or)
        let r = eval(
            "path == \"src/**\" and (name == \"*.rs\" or name == \"*.toml\")",
            Some("Cargo.toml"),
            Some("src/Cargo.toml"),
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::Mixed));
    }

    #[test]
    fn test_compound_path_and_or_names_no_name_match() {
        // path == "src/**" and (name == "*.rs" or name == "*.toml")
        // file "src/data.txt" -> path match, neither name matches
        let r = eval(
            "path == \"src/**\" and (name == \"*.rs\" or name == \"*.toml\")",
            Some("data.txt"),
            Some("src/data.txt"),
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::MisMatch(MisMatchAddon::Other));
    }

    #[test]
    fn test_compound_type_or_and_size_no_match() {
        // type == dir or type == file and size >= 15
        // type == file and size >= 15 -> nonpath match
        let r = eval(
            "type == \"dir\" or type == \"file\" and size >= 15",
            Some("data.txt"),
            Some("src/data.txt"),
            Some("file"),
            None,
            Some(15),
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));
    }

    // Blacklist + whitelist + compound conditions
    #[test]
    fn test_compound_whitelist_blacklist_dir() {
        // match: path == "data/**" and type == file
        // exclude: name == "*.tmp" or name == "*.log"
        // dir "data" -> whitelist partial match (path) & MisMatch (type!=file) -> MisMatch
        // blacklist: name "data" != "*.tmp" nor "*.log" -> MisMatch -> flows to whitelist
        let (skip, cont, check) = skip!(
            Some("path == \"data/**\" and type == file"),
            Some("name == \"*.tmp\" or name == \"*.log\""),
            Some("data"),
            Some("data"),
            Some("dir"),
            None,
            None,
            None,
        );
        // Blacklist doesn't match, whitelist evaluates:
        // PartialMatch & MisMatch -> MisMatch(Other) -> should_skip handles MisMatch(Other) for whitelist
        assert!(skip);
        assert!(cont); // is_dir
        assert!(check);
    }

    #[test]
    fn test_compound_whitelist_blacklist_file_blacklisted() {
        // match: path == "data/**" and type == file
        // exclude: name == "*.tmp" or name == "*.log"
        // file "data/report.tmp" -> blacklist matches "*.tmp" -> skip
        let (skip, cont, _check) = skip!(
            Some("path == \"data/**\" and type == file"),
            Some("name == \"*.tmp\" or name == \"*.log\""),
            Some("report.tmp"),
            Some("data/report.tmp"),
            Some("file"),
            None,
            None,
            None,
        );
        assert!(skip, "File matching blacklist should be skipped");
        assert!(!cont, "File should not continue scan (not a dir)");
    }

    #[test]
    fn test_compound_whitelist_blacklist_file_kept() {
        // match: path == "data/**" and type == file
        // exclude: name == "*.tmp" or name == "*.log"
        // file "data/report.csv" -> blacklist doesn't match, whitelist matches -> keep
        let (skip, cont, check) = skip!(
            Some("path == \"data/**\" and type == file"),
            Some("name == \"*.tmp\" or name == \"*.log\""),
            Some("report.csv"),
            Some("data/report.csv"),
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!((skip, cont, check), (false, false, true));
    }

    // MatchAddon merge verification
    #[test]
    fn test_match_addon_and_path_nonpath_mix() {
        // path == "a/b" and name == "*.rs"
        // file at path "a/b" with name "test.rs" -> Match(Path) & Match(NonPath) -> Match(Mixed)
        let r = eval(
            "path == \"a/b\" and name == \"*.rs\"",
            Some("test.rs"),
            Some("a/b"),
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::Mixed));
    }

    #[test]
    fn test_match_addon_or_path_nonpath_mix() {
        // path == "a/b" or name == "*.rs"
        // file at path "a/b" with name "test.rs" -> both match
        // Or short-circuits: left is Match(Path) -> returns Match(Path)
        let r = eval(
            "path == \"a/b\" or name == \"*.rs\"",
            Some("test.rs"),
            Some("a/b"),
            Some("file"),
            None,
            None,
            None,
        );
        // Due to Or short-circuit, left Match(Path) is returned directly
        assert_eq!(r, MatchResult::Match(MatchAddon::Path));
    }

    #[test]
    fn test_match_addon_or_right_only() {
        // path == "x/y" or name == "*.rs"
        // file at path "a/b" with name "test.rs"
        // path doesn't match (MisMatch), name matches (Match(NonPath))
        let r = eval(
            "path == \"x/y\" or name == \"*.rs\"",
            Some("test.rs"),
            Some("a/b"),
            Some("file"),
            None,
            None,
            None,
        );
        // MisMatch | Match(NonPath) => Match(NonPath)
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));
    }

    // ==================== MatchResult BitAnd / BitOr tests ====================

    #[test]
    fn test_match_result_and_combinations() {
        // Match & Match
        assert_eq!(
            MatchResult::Match(MatchAddon::Path) & MatchResult::Match(MatchAddon::Path),
            MatchResult::Match(MatchAddon::Path)
        );
        assert_eq!(
            MatchResult::Match(MatchAddon::Path) & MatchResult::Match(MatchAddon::NonPath),
            MatchResult::Match(MatchAddon::Mixed)
        );
        assert_eq!(
            MatchResult::Match(MatchAddon::NonPath) & MatchResult::Match(MatchAddon::NonPath),
            MatchResult::Match(MatchAddon::NonPath)
        );

        // Match & PartialMatch
        assert_eq!(
            MatchResult::Match(MatchAddon::Path) & MatchResult::PartialMatch,
            MatchResult::PartialMatch
        );

        // Match & MisMatch
        assert_eq!(
            MatchResult::Match(MatchAddon::Path) & MatchResult::MisMatch(MisMatchAddon::Other),
            MatchResult::MisMatch(MisMatchAddon::Other)
        );

        // Match & LazyMatch
        assert_eq!(
            MatchResult::Match(MatchAddon::Path) & MatchResult::LazyMatch,
            MatchResult::Match(MatchAddon::Path)
        );

        // PartialMatch & PartialMatch
        assert_eq!(
            MatchResult::PartialMatch & MatchResult::PartialMatch,
            MatchResult::PartialMatch
        );

        // MisMatch & MisMatch (FullPathNotMatch priority)
        assert_eq!(
            MatchResult::MisMatch(MisMatchAddon::Other)
                & MatchResult::MisMatch(MisMatchAddon::FullPathNotMatch),
            MatchResult::MisMatch(MisMatchAddon::FullPathNotMatch)
        );
    }

    #[test]
    fn test_match_result_or_combinations() {
        // Match | Match
        assert_eq!(
            MatchResult::Match(MatchAddon::Path) | MatchResult::Match(MatchAddon::NonPath),
            MatchResult::Match(MatchAddon::Mixed)
        );

        // Match | MisMatch
        assert_eq!(
            MatchResult::Match(MatchAddon::Path) | MatchResult::MisMatch(MisMatchAddon::Other),
            MatchResult::Match(MatchAddon::Path)
        );

        // PartialMatch | MisMatch
        assert_eq!(
            MatchResult::PartialMatch | MatchResult::MisMatch(MisMatchAddon::Other),
            MatchResult::PartialMatch
        );

        let full = MatchResult::MisMatch(MisMatchAddon::FullPathNotMatch);
        let other = MatchResult::MisMatch(MisMatchAddon::Other);
        assert_eq!(full.clone() | full.clone(), full);
        for result in [other.clone(), MatchResult::LazyMatch] {
            assert_eq!(full.clone() | result.clone(), other);
            assert_eq!(result | full.clone(), other);
        }

        // LazyMatch | LazyMatch
        assert_eq!(
            MatchResult::LazyMatch | MatchResult::LazyMatch,
            MatchResult::LazyMatch
        );

        // MisMatch | LazyMatch
        assert_eq!(
            MatchResult::MisMatch(MisMatchAddon::Other) | MatchResult::LazyMatch,
            MatchResult::MisMatch(MisMatchAddon::Other)
        );
    }

    // ==================== date_to_epoch utility tests ====================

    #[test]
    fn test_date_to_epoch_unix_epoch() {
        // 1970-01-01 00:00:00 UTC = 0
        assert_eq!(date_to_epoch(1970, 1, 1, 0, 0, 0), 0);
    }

    #[test]
    fn test_date_to_epoch_known_date() {
        // 2025-01-15 00:00:00 UTC
        let epoch = date_to_epoch(2025, 1, 15, 0, 0, 0);
        // Verify it's a reasonable value (~55 years * 365.25 * 86400 ≈ 1736899200)
        assert!(epoch > 1_700_000_000, "Epoch should be after ~2023");
        assert!(epoch < 1_800_000_000, "Epoch should be before ~2027");
    }

    #[test]
    fn test_date_to_epoch_with_time() {
        let base = date_to_epoch(2025, 1, 15, 0, 0, 0);
        let with_time = date_to_epoch(2025, 1, 15, 12, 30, 45);
        assert_eq!(with_time - base, 12 * 3600 + 30 * 60 + 45);
    }

    #[test]
    fn test_parse_date_to_epoch_iso() {
        let epoch = parse_date_to_epoch("2025-01-15").assert_value("test value should be present");
        assert_eq!(epoch, date_to_epoch(2025, 1, 15, 0, 0, 0));
    }

    #[test]
    fn test_parse_date_to_epoch_iso_with_time() {
        let epoch =
            parse_date_to_epoch("2025-01-15T08:30:00").assert_value("test value should be present");
        assert_eq!(epoch, date_to_epoch(2025, 1, 15, 8, 30, 0));
    }

    #[test]
    fn test_parse_compact_date_to_epoch() {
        let epoch =
            parse_compact_date_to_epoch("20250115").assert_value("test value should be present");
        assert_eq!(epoch, date_to_epoch(2025, 1, 15, 0, 0, 0));
    }

    // ==================== Edge cases ====================

    #[test]
    fn test_no_expressions_default() {
        let (skip, cont, check) = skip!(
            None,
            None,
            Some("file.txt"),
            Some("a/file.txt"),
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!((skip, cont, check), (false, false, true));
    }

    #[test]
    fn test_no_expressions_dir_default() {
        let (skip, cont, check) = skip!(
            None,
            None,
            Some("dir"),
            Some("a/dir"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!((skip, cont, check), (false, true, true));
    }

    #[test]
    fn test_path_trailing_slash_trimmed() {
        // Paths with trailing slashes should be handled
        let r = eval(
            "path == \"src/main.rs\"",
            None,
            Some("src/main.rs/"),
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::Path));
    }

    #[test]
    fn test_not_support_when_field_missing() {
        // size condition with no size provided -> LazyMatch
        let r = eval("size > 100", None, None, None, None, None, None);
        assert_eq!(r, MatchResult::LazyMatch);

        // modified condition with no modified_epoch -> LazyMatch
        let now = 1_000_000_i64;
        let r = eval_with_now!("modified < 3d", None, None, None, None, None, None, now);
        assert_eq!(r, MatchResult::LazyMatch);
    }

    #[test]
    fn test_invalid_filter_expression() {
        let r = FilterExpression::parse("invalid_field == \"test\"");
        // Should fail because "invalid_field" is not a recognized field
        // Actually the parser skips unknown fields and may produce UnexpectedEndOfToken
        assert!(r.is_err());
    }

    #[test]
    fn test_type_ne_operator() {
        let r = eval("type != file", None, None, Some("dir"), None, None, None);
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));

        let r2 = eval("type != file", None, None, Some("file"), None, None, None);
        assert_eq!(r2, MatchResult::MisMatch(MisMatchAddon::Other));
    }

    #[test]
    fn test_path_ne_operator() {
        let r = eval(
            "path != \"src/**\"",
            None,
            Some("lib/test.rs"),
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::Path));

        let r2 = eval(
            "path != \"src/**\"",
            None,
            Some("src/test.rs"),
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!(r2, MatchResult::MisMatch(MisMatchAddon::FullPathNotMatch));
    }

    // ==================== should_skip integration with whitelist PartialMatch ====================

    #[test]
    fn test_should_skip_whitelist_partial_match_for_dir() {
        // Whitelist: path == "a/b/c", dir "a" -> partial match -> skip entry, continue scan
        let (skip, cont, check) = skip!(
            Some("path == \"a/b/c\""),
            None,
            Some("a"),
            Some("a"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!((skip, cont, check), (true, true, true));
    }

    #[test]
    fn test_should_skip_whitelist_full_path_not_match() {
        // Whitelist: path == "a/b", file "x/y" -> FullPathNotMatch -> skip, no continue
        let (skip, cont, check) = skip!(
            Some("path == \"a/b\""),
            None,
            Some("y"),
            Some("x/y"),
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!((skip, cont, check), (true, false, false));
    }

    #[test]
    fn test_should_skip_whitelist_match_path_only() {
        // Whitelist: path == "src/**", file "src/test.rs" -> Match(Path) -> no skip, check_children=false
        let (skip, cont, check) = skip!(
            Some("path == \"src/**\""),
            None,
            Some("test.rs"),
            Some("src/test.rs"),
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!((skip, cont, check), (false, false, false));
    }

    #[test]
    fn test_should_skip_whitelist_match_non_path() {
        // Whitelist: name == "*.rs", file "test.rs" -> Match(NonPath) -> no skip, check_children=true
        let (skip, cont, check) = skip!(
            Some("name == \"*.rs\""),
            None,
            Some("test.rs"),
            None,
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!((skip, cont, check), (false, false, true));
    }

    // ==================== 7.3 Additional ** whitelist partial matching ====================

    #[test]
    fn test_whitelist_doublestar_at_start_depth2_no_match() {
        // "src/app" (depth 2, dir) -> doesn't match "**/target", but could have descendants
        let (skip, cont, check) = skip!(
            Some("path == \"**/target\""),
            None,
            Some("app"),
            Some("src/app"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!((skip, cont, check), (true, true, true));
    }

    #[test]
    fn test_whitelist_doublestar_at_start_depth3_other() {
        // "src/app/other" (depth 3, dir) -> doesn't match "**/target", but ** means descendants could still match
        let (skip, cont, check) = skip!(
            Some("path == \"**/target\""),
            None,
            Some("other"),
            Some("src/app/other"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!((skip, cont, check), (true, true, true));
    }

    #[test]
    fn test_whitelist_doublestar_in_middle_depth3_consume() {
        // "src/app/lib" (depth 3, dir) for pattern "src/**/test" -> ** continues consuming
        let (skip, cont, check) = skip!(
            Some("path == \"src/**/test\""),
            None,
            Some("lib"),
            Some("src/app/lib"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!((skip, cont, check), (true, true, true));
    }

    // ==================== 7.6 Additional Modified tests ====================

    #[test]
    fn test_parse_modified_iso_datetime() {
        // ISO 8601 date with time component
        let expr = FilterExpression::parse("modified > \"2025-01-15T08:30:00\"");
        assert!(expr.is_ok(), "Should parse ISO 8601 datetime");
    }

    #[test]
    fn test_modified_absolute_datetime_evaluation() {
        // modified > "2025-01-15T08:30:00", file mtime = 2025-01-15 09:00:00 -> match
        let target_epoch = date_to_epoch(2025, 1, 15, 8, 30, 0);
        let file_epoch = date_to_epoch(2025, 1, 15, 9, 0, 0);
        let r = eval_with_now!(
            "modified > \"2025-01-15T08:30:00\"",
            None,
            None,
            None,
            Some(file_epoch),
            None,
            None,
            target_epoch + 86400,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));
    }

    #[test]
    fn test_modified_absolute_datetime_no_match() {
        // modified > "2025-01-15T08:30:00", file mtime = 2025-01-15 08:00:00 -> no match
        let target_epoch = date_to_epoch(2025, 1, 15, 8, 30, 0);
        let file_epoch = date_to_epoch(2025, 1, 15, 8, 0, 0);
        let r = eval_with_now!(
            "modified > \"2025-01-15T08:30:00\"",
            None,
            None,
            None,
            Some(file_epoch),
            None,
            None,
            target_epoch + 86400,
        );
        assert_eq!(r, MatchResult::MisMatch(MisMatchAddon::Other));
    }

    #[test]
    fn test_modified_ne_absolute() {
        // modified != "2025-01-15", file mtime on a different day -> match
        let file_epoch = date_to_epoch(2025, 1, 16, 12, 0, 0);
        let r = eval_with_now!(
            "modified != \"2025-01-15\"",
            None,
            None,
            None,
            Some(file_epoch),
            None,
            None,
            file_epoch + 86400,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));
    }

    #[test]
    fn test_modified_ne_absolute_same_day() {
        // modified != "2025-01-15", file mtime on the same day -> no match
        let file_epoch = date_to_epoch(2025, 1, 15, 12, 0, 0);
        let r = eval_with_now!(
            "modified != \"2025-01-15\"",
            None,
            None,
            None,
            Some(file_epoch),
            None,
            None,
            file_epoch + 86400,
        );
        assert_eq!(r, MatchResult::MisMatch(MisMatchAddon::Other));
    }

    #[test]
    fn test_modified_relative_le() {
        // modified <= 3d, file modified 3 days ago -> file_days=3.0, 3.0 <= 3.0 -> match
        let now = 1_000_000_i64;
        let file_epoch = now - 86400 * 3;
        let r = eval_with_now!(
            "modified <= 3d",
            None,
            None,
            None,
            Some(file_epoch),
            None,
            None,
            now,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));
    }

    #[test]
    fn test_modified_relative_ge() {
        // modified >= 3d, file modified 5 days ago -> file_days=5.0, 5.0 >= 3.0 -> match
        let now = 1_000_000_i64;
        let file_epoch = now - 86400 * 5;
        let r = eval_with_now!(
            "modified >= 3d",
            None,
            None,
            None,
            Some(file_epoch),
            None,
            None,
            now,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));
    }

    // ==================== 7.7 Additional short-circuit tests ====================

    #[test]
    fn test_and_short_circuit_both_match() {
        // When both sides match, And returns combined Match
        let r = eval(
            "name == \"*.txt\" and size > 100",
            Some("hello.txt"),
            None,
            None,
            None,
            Some(200),
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));
    }

    #[test]
    fn test_or_short_circuit_left_mismatch_right_match() {
        // Or: left doesn't match, right matches -> evaluates both
        let r = eval(
            "name == \"*.txt\" or size > 100",
            Some("hello.rs"),
            None,
            None,
            None,
            Some(200),
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));
    }

    #[test]
    fn test_or_short_circuit_both_mismatch() {
        // Or: neither matches -> MisMatch
        let r = eval(
            "name == \"*.txt\" or size > 100",
            Some("hello.rs"),
            None,
            None,
            None,
            Some(50),
            None,
        );
        assert_eq!(r, MatchResult::MisMatch(MisMatchAddon::Other));
    }

    // ==================== 7.8 Additional CompareOp tests ====================

    #[test]
    fn test_compare_op_type_eq_ne() {
        let r1 = eval("type == dir", None, None, Some("dir"), None, None, None);
        assert_eq!(r1, MatchResult::Match(MatchAddon::NonPath));

        let r2 = eval("type == dir", None, None, Some("file"), None, None, None);
        assert_eq!(r2, MatchResult::MisMatch(MisMatchAddon::Other));

        let r3 = eval("type != dir", None, None, Some("file"), None, None, None);
        assert_eq!(r3, MatchResult::Match(MatchAddon::NonPath));
    }

    #[test]
    fn test_extension_ne_operator() {
        let r = eval(
            "extension != \"tmp\"",
            None,
            None,
            None,
            None,
            None,
            Some("rs"),
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));

        let r2 = eval(
            "extension != \"tmp\"",
            None,
            None,
            None,
            None,
            None,
            Some("tmp"),
        );
        assert_eq!(r2, MatchResult::MisMatch(MisMatchAddon::Other));
    }

    #[test]
    fn test_size_boundary_values() {
        // Exact boundary: size == 0
        let r = eval("size == 0", None, None, None, None, Some(0), None);
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));

        // size < 0 (no file can have size less than 0)
        let r2 = eval("size > 0", None, None, None, None, Some(0), None);
        assert_eq!(r2, MatchResult::MisMatch(MisMatchAddon::Other));

        // Large size
        let r3 = eval(
            "size >= 1000000000",
            None,
            None,
            None,
            None,
            Some(1_000_000_000),
            None,
        );
        assert_eq!(r3, MatchResult::Match(MatchAddon::NonPath));
    }

    // ==================== 7.9 Additional compound filter conditions ====================

    #[test]
    fn test_compound_path_and_modified() {
        // path == "**/test" and modified < 3d
        // Both conditions need file-level verification
        let now = 1_000_000_i64;
        let file_epoch = now - 86400; // 1 day ago
        let r = eval_with_now!(
            "path == \"**/test\" and modified < 3d",
            Some("test"),
            Some("src/test"),
            Some("file"),
            Some(file_epoch),
            None,
            None,
            now,
        );
        // path matches (Path), modified matches (NonPath) -> Mixed
        assert_eq!(r, MatchResult::Match(MatchAddon::Mixed));
    }

    #[test]
    fn test_compound_path_and_modified_dir_partial() {
        // path == "**/test" and modified < 3d
        // dir "src" -> path partial, modified not relevant for dir yet
        let now = 1_000_000_i64;
        let r = eval_with_now!(
            "path == \"**/test\" and modified < 3d",
            Some("src"),
            Some("src"),
            Some("dir"),
            None, // no modified for directory
            None,
            None,
            now,
        );
        // path: MisMatch(Other) for dir "src" with pattern "**/test" (** + suffix check fails)
        // short-circuit on MisMatch -> return MisMatch
        assert!(matches!(
            r,
            MatchResult::MisMatch(_) | MatchResult::LazyMatch
        ));
    }

    #[test]
    fn test_compound_path_and_or_names_dir_partial() {
        // path == "src/**" and (name == "*.rs" or name == "*.toml")
        // dir "src" -> path partial, name MisMatch -> overall MisMatch (continue scanning)
        let r = eval(
            "path == \"src/**\" and (name == \"*.rs\" or name == \"*.toml\")",
            Some("src"),
            Some("src"),
            Some("dir"),
            None,
            None,
            None,
        );
        // PartialMatch & MisMatch -> MisMatch
        assert!(matches!(r, MatchResult::MisMatch(_)));
    }

    #[test]
    fn test_compound_blacklist_whitelist_dir_partial_match() {
        // White: path == "data/**", black: path == "**/temp*"
        // dir "data" -> blacklist: "data" doesn't match "temp*" -> flows to whitelist
        // whitelist: "data" partial matches "data/**" -> PartialMatch
        let (skip, cont, check) = skip!(
            Some("path == \"data/**\""),
            Some("path == \"**/temp*\""),
            Some("data"),
            Some("data"),
            Some("dir"),
            None,
            None,
            None,
        );
        // Blacklist doesn't match -> whitelist PartialMatch -> skip entry, continue scan
        assert_eq!((skip, cont, check), (true, true, true));
    }

    #[test]
    fn test_compound_blacklist_whitelist_both_match() {
        // White: path == "data/**", black: path == "**/temp*"
        // dir "data/temp_cache" -> blacklist full match -> skip, stop
        let (skip, cont, check) = skip!(
            Some("path == \"data/**\""),
            Some("path == \"**/temp*\""),
            Some("temp_cache"),
            Some("data/temp_cache"),
            Some("dir"),
            None,
            None,
            None,
        );
        // Blacklist Path -> (true, false, false)
        assert_eq!((skip, cont, check), (true, false, false));
    }

    #[test]
    fn test_compound_multiple_or_paths_with_match() {
        // (path == "src/**" or path == "lib/**" or path == "tests/**")
        // Actually, parser handles chained or: a or b or c
        let r = eval(
            "path == \"src/**\" or path == \"lib/**\" or path == \"tests/**\"",
            Some("main.rs"),
            Some("tests/main.rs"),
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::Path));
    }

    #[test]
    fn test_compound_nested_parentheses() {
        // ((name == "*.rs") and (type == file))
        let r = eval(
            "((name == \"*.rs\") and (type == file))",
            Some("main.rs"),
            None,
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));
    }

    // ==================== MatchAddon additional merge verification ====================

    #[test]
    fn test_match_addon_and_propagation_to_should_skip() {
        // path == "a/b" and name == "*.rs" -> Mixed
        // In should_skip, Match(Mixed) -> (false, is_dir, true)
        let (skip, cont, check) = skip!(
            Some("path == \"a/b\" and name == \"*.rs\""),
            None,
            Some("test.rs"),
            Some("a/b"),
            Some("file"),
            None,
            None,
            None,
        );
        // Match with non-path component -> check_children=true
        assert_eq!((skip, cont, check), (false, false, true));
    }

    #[test]
    fn test_match_addon_path_only_propagation() {
        // path == "src/**" only -> Match(Path)
        // In should_skip, Match(Path) -> (false, is_dir, false)
        let (skip, cont, check) = skip!(
            Some("path == \"src/**\""),
            None,
            Some("test.rs"),
            Some("src/test.rs"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!((skip, cont, check), (false, true, false));
    }

    // ==================== Additional edge cases ====================

    #[test]
    fn test_glob_star_single_component_deep_path() {
        // path == "a/*/c/*/e" should match "a/x/c/y/e" but not "a/x/y/c/z/e"
        let r1 = eval(
            "path == \"a/*/c/*/e\"",
            None,
            Some("a/x/c/y/e"),
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!(r1, MatchResult::Match(MatchAddon::Path));

        let r2 = eval(
            "path == \"a/*/c/*/e\"",
            None,
            Some("a/x/y/c/z/e"),
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!(r2, MatchResult::MisMatch(MisMatchAddon::FullPathNotMatch));
    }

    #[test]
    fn test_glob_doublestar_multiple() {
        // path == "a/**/b/**/c" should match "a/x/b/y/z/c"
        let r = eval(
            "path == \"a/**/b/**/c\"",
            None,
            Some("a/x/b/y/z/c"),
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::Path));
    }

    #[test]
    fn test_path_exact_match_no_wildcards() {
        // Exact path match without any wildcards
        let r = eval(
            "path == \"src/main.rs\"",
            None,
            Some("src/main.rs"),
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::Path));

        let r2 = eval(
            "path == \"src/main.rs\"",
            None,
            Some("src/lib.rs"),
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!(r2, MatchResult::MisMatch(MisMatchAddon::FullPathNotMatch));
    }

    #[test]
    fn test_name_with_bracket_glob() {
        // name == "[abc].txt" should match "a.txt", "b.txt", "c.txt" but not "d.txt"
        let r1 = eval(
            "name == \"[abc].txt\"",
            Some("a.txt"),
            None,
            None,
            None,
            None,
            None,
        );
        assert_eq!(r1, MatchResult::Match(MatchAddon::NonPath));

        let r2 = eval(
            "name == \"[abc].txt\"",
            Some("d.txt"),
            None,
            None,
            None,
            None,
            None,
        );
        assert_eq!(r2, MatchResult::MisMatch(MisMatchAddon::Other));
    }

    #[test]
    fn test_invalid_type_value() {
        // type == "invalid_type" should error during parsing
        let r = FilterExpression::parse("type == invalid_type");
        assert!(r.is_err());
    }

    #[test]
    fn test_invalid_modified_date_format() {
        // Invalid date format
        let r = FilterExpression::parse("modified > \"not-a-date\"");
        assert!(r.is_err());
    }

    #[test]
    fn test_modified_eq_compact_different_day() {
        // modified == 20250116, file mtime = 2025-01-15 -> no match
        let file_epoch = date_to_epoch(2025, 1, 15, 12, 0, 0);
        let r = eval_with_now!(
            "modified == 20250116",
            None,
            None,
            None,
            Some(file_epoch),
            None,
            None,
            file_epoch + 86400 * 10,
        );
        assert_eq!(r, MatchResult::MisMatch(MisMatchAddon::Other));
    }

    #[test]
    fn test_whitelist_doublestar_at_start_file_match() {
        // "**/target" with file (not dir) at "src/target"
        let (skip, cont, check) = skip!(
            Some("path == \"**/target\""),
            None,
            Some("target"),
            Some("src/target"),
            Some("file"),
            None,
            None,
            None,
        );
        // File full match -> (false, false, false)
        assert_eq!((skip, cont, check), (false, false, false));
    }

    #[test]
    fn test_blacklist_name_only_continues_scan() {
        // Blacklist with name-only condition (no path)
        // Match(NonPath) in blacklist -> skip entry, continue scan for dirs
        let (skip, cont, check) = skip!(
            None,
            Some("name == \"*.tmp\""),
            Some("test.tmp"),
            Some("a/test.tmp"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!((skip, cont, check), (true, true, true));
    }

    #[test]
    fn test_blacklist_name_only_file() {
        // Blacklist with name-only condition for a file
        let (skip, cont, check) = skip!(
            None,
            Some("name == \"*.tmp\""),
            Some("test.tmp"),
            Some("a/test.tmp"),
            Some("file"),
            None,
            None,
            None,
        );
        // Match(NonPath) for file -> skip, is_dir=false so cont=false, check=true
        assert_eq!((skip, cont, check), (true, false, true));
    }

    #[test]
    fn test_date_to_epoch_leap_year() {
        // 2024 is a leap year, Feb 29 should be valid
        let feb28 = date_to_epoch(2024, 2, 28, 0, 0, 0);
        let feb29 = date_to_epoch(2024, 2, 29, 0, 0, 0);
        assert_eq!(feb29 - feb28, 86400); // exactly one day apart
    }

    #[test]
    fn test_date_to_epoch_year_boundary() {
        // Dec 31 to Jan 1
        let dec31 = date_to_epoch(2024, 12, 31, 23, 59, 59);
        let jan1 = date_to_epoch(2025, 1, 1, 0, 0, 0);
        assert_eq!(jan1 - dec31, 1); // 1 second apart
    }

    // ==================== 祖先路径匹配测试 ====================
    // 对应 app/tests/test_scan.rs 中 7 个失败的集成测试

    #[test]
    fn test_path_ancestor_match_dir1_files() {
        // pattern "*dir1*" (depth=1) 应匹配 dir1 下所有文件和子目录
        // 对应 test_scan_rmatch_path_dir1

        // dir1 本身（目录）→ 全路径匹配
        let r = eval(
            "path == '*dir1*'",
            Some("dir1"),
            Some("dir1"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::Path));

        // dir1/file1.txt（文件，depth=2 > pattern_depth=1）→ 祖先 "dir1" 匹配
        let r = eval(
            "path == '*dir1*'",
            Some("file1.txt"),
            Some("dir1/file1.txt"),
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::Path));

        // dir1/subdir1（目录，depth=2 > pattern_depth=1）→ 祖先 "dir1" 匹配
        let r = eval(
            "path == '*dir1*'",
            Some("subdir1"),
            Some("dir1/subdir1"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert!(matches!(
            r,
            MatchResult::Match(MatchAddon::Path) | MatchResult::PartialMatch
        ));

        // dir1/subdir1/file3.txt（文件，depth=3 > pattern_depth=1）→ 祖先 "dir1" 匹配
        let r = eval(
            "path == '*dir1*'",
            Some("file3.txt"),
            Some("dir1/subdir1/file3.txt"),
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::Path));

        // dir2/file5.txt 不应匹配
        let r = eval(
            "path == '*dir1*'",
            Some("file5.txt"),
            Some("dir2/file5.txt"),
            Some("file"),
            None,
            None,
            None,
        );
        assert!(matches!(r, MatchResult::MisMatch(_)));

        // file8.txt（根目录文件，depth=1 == pattern_depth=1）全路径不匹配
        let r = eval(
            "path == '*dir1*'",
            Some("file8.txt"),
            Some("file8.txt"),
            Some("file"),
            None,
            None,
            None,
        );
        assert!(matches!(r, MatchResult::MisMatch(_)));
    }

    #[test]
    fn test_path_ancestor_match_dir_wildcard() {
        // pattern "*dir*" (depth=1) 应匹配 dir1 和 dir2 下所有文件
        // 对应 test_scan_rmatch_path_dir

        let r = eval(
            "path == '*dir*'",
            Some("file1.txt"),
            Some("dir1/file1.txt"),
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::Path));

        let r = eval(
            "path == '*dir*'",
            Some("file5.txt"),
            Some("dir2/file5.txt"),
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::Path));

        let r = eval(
            "path == '*dir*'",
            Some("file6.txt"),
            Some("dir2/subdir2/file6.txt"),
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::Path));

        // file8.txt 在根目录，不匹配
        let r = eval(
            "path == '*dir*'",
            Some("file8.txt"),
            Some("file8.txt"),
            Some("file"),
            None,
            None,
            None,
        );
        assert!(matches!(r, MatchResult::MisMatch(_)));
    }

    #[test]
    fn test_path_ancestor_match_subdir1() {
        // pattern "*dir*/subdir1*" (depth=2) 应匹配 dir1/subdir1 下的文件
        // 对应 test_scan_rmatch_path_subdir1

        // dir1/subdir1 目录本身 → 全路径匹配
        let r = eval(
            "path == '*dir*/subdir1*'",
            Some("subdir1"),
            Some("dir1/subdir1"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::Path));

        // dir1/subdir1/file3.txt（depth=3 > pattern_depth=2）→ 祖先匹配
        let r = eval(
            "path == '*dir*/subdir1*'",
            Some("file3.txt"),
            Some("dir1/subdir1/file3.txt"),
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::Path));

        // dir1/file1.txt（depth=2 == pattern_depth=2）但全路径不匹配
        let r = eval(
            "path == '*dir*/subdir1*'",
            Some("file1.txt"),
            Some("dir1/file1.txt"),
            Some("file"),
            None,
            None,
            None,
        );
        assert!(matches!(r, MatchResult::MisMatch(_)));
    }

    #[test]
    fn test_path_ancestor_match_subdir_wildcard() {
        // pattern "*dir*/subdir*" (depth=2) 应匹配 subdir1 和 subdir2 下的文件
        // 对应 test_scan_rmatch_path_subdir

        let r = eval(
            "path == '*dir*/subdir*'",
            Some("file3.txt"),
            Some("dir1/subdir1/file3.txt"),
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::Path));

        let r = eval(
            "path == '*dir*/subdir*'",
            Some("file6.txt"),
            Some("dir2/subdir2/file6.txt"),
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::Path));

        // dir1/file1.txt 不在 subdir 下，不应匹配
        let r = eval(
            "path == '*dir*/subdir*'",
            Some("file1.txt"),
            Some("dir1/file1.txt"),
            Some("file"),
            None,
            None,
            None,
        );
        assert!(matches!(r, MatchResult::MisMatch(_)));
    }

    #[test]
    fn test_path_ancestor_match_globstar_subdir() {
        // pattern "**/subdir*" (depth=2, 含 **) 应匹配任意深度下的 subdir*
        // 对应 test_scan_rmatch_path_subdir_globstar

        // dir1/subdir1 → 全路径匹配
        let r = eval(
            "path == '**/subdir*'",
            Some("subdir1"),
            Some("dir1/subdir1"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::Path));

        // dir1/subdir1/file3.txt（depth=3）→ 祖先 "dir1/subdir1" 匹配 "**/subdir*"
        let r = eval(
            "path == '**/subdir*'",
            Some("file3.txt"),
            Some("dir1/subdir1/file3.txt"),
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::Path));

        // dir2/subdir2/file6.txt → 祖先 "dir2/subdir2" 匹配
        let r = eval(
            "path == '**/subdir*'",
            Some("file6.txt"),
            Some("dir2/subdir2/file6.txt"),
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::Path));

        // dir1/file1.txt → 无祖先匹配 "**/subdir*"
        let r = eval(
            "path == '**/subdir*'",
            Some("file1.txt"),
            Some("dir1/file1.txt"),
            Some("file"),
            None,
            None,
            None,
        );
        assert!(matches!(r, MatchResult::MisMatch(_)));
    }

    #[test]
    fn test_path_ancestor_match_deep_date_pattern() {
        // pattern "*/*/*/*/20250[123456]*" (depth=5) 应匹配深层路径
        // 对应 test_scan_rmatch_date

        let deep_path = "JA12831_AB/HZ/A3/SMT-AVI-0026/20250119/NG/C47533669B31ND4AD/file.jpg";
        let r = eval(
            "path == '*/*/*/*/20250[123456]*'",
            Some("file.jpg"),
            Some(deep_path),
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::Path));

        // 不匹配的日期 20251119（月份不在 [123456] 范围内）
        let deep_path2 = "JA12833_AB/HZ/A3/SMT-AVI-0026/20251119/NG/C47533669B31ND4AD/file.jpg";
        let r = eval(
            "path == '*/*/*/*/20250[123456]*'",
            Some("file.jpg"),
            Some(deep_path2),
            Some("file"),
            None,
            None,
            None,
        );
        assert!(matches!(r, MatchResult::MisMatch(_)));
    }

    #[test]
    fn test_path_ancestor_match_shallow_pattern_deep_file() {
        // pattern "JA12835_*" (depth=1) 应匹配 JA12835_AB 下所有深层文件
        // 对应 test_scan_rmatch_ja12835_

        let deep_path = "JA12835_AB/GX/A3/SMT-AVI-0026/20250519/NG/C47533669B31ND4AD/file.jpg";
        let r = eval(
            "path == 'JA12835_*'",
            Some("file.jpg"),
            Some(deep_path),
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::Path));

        // JA12831_AB 开头的不应匹配
        let deep_path2 = "JA12831_AB/HZ/A3/SMT-AVI-0026/20250119/NG/C47533669B31ND4AD/file.jpg";
        let r = eval(
            "path == 'JA12835_*'",
            Some("file.jpg"),
            Some(deep_path2),
            Some("file"),
            None,
            None,
            None,
        );
        assert!(matches!(r, MatchResult::MisMatch(_)));
    }

    // ==================== dir_date tests ====================

    // --- extract_date_from_dir_name tests ---

    #[test]
    fn test_extract_date_yyyymmdd() {
        let epoch = extract_date_from_dir_name("20240301");
        assert_eq!(epoch, Some(date_to_epoch(2024, 3, 1, 0, 0, 0)));
    }

    #[test]
    fn test_extract_date_yymmdd() {
        let epoch = extract_date_from_dir_name("240301");
        assert_eq!(epoch, Some(date_to_epoch(2024, 3, 1, 0, 0, 0)));
    }

    #[test]
    fn test_extract_date_iso() {
        let epoch = extract_date_from_dir_name("2024-03-01");
        assert_eq!(epoch, Some(date_to_epoch(2024, 3, 1, 0, 0, 0)));
    }

    #[test]
    fn test_extract_date_at_end() {
        let epoch = extract_date_from_dir_name("backup_240301");
        assert_eq!(epoch, Some(date_to_epoch(2024, 3, 1, 0, 0, 0)));
    }

    #[test]
    fn test_extract_date_at_start() {
        let epoch = extract_date_from_dir_name("20240301_logs");
        assert_eq!(epoch, Some(date_to_epoch(2024, 3, 1, 0, 0, 0)));
    }

    #[test]
    fn test_extract_date_in_middle() {
        let epoch = extract_date_from_dir_name("project_2024-03-01_final");
        assert_eq!(epoch, Some(date_to_epoch(2024, 3, 1, 0, 0, 0)));
    }

    #[test]
    fn directory_dates_agree_with_the_utc_calendar_across_leap_centuries() {
        for year in [0, 1, 4, 100, 400, 1600, 1900, 1969, 1970, 2000, 2100, 9999] {
            for month in 1..=12 {
                for day in 1..=31 {
                    let expected = NaiveDate::from_ymd_opt(year, month, day)
                        .map(|date| date.and_time(NaiveTime::MIN).and_utc().timestamp());
                    let name = format!("backup_{year:04}-{month:02}-{day:02}_final");
                    assert_eq!(extract_date_from_dir_name(&name), expected, "{name}");
                }
            }
        }
    }

    #[test]
    fn test_extract_date_none_no_date() {
        assert_eq!(extract_date_from_dir_name("nodate_folder"), None);
    }

    #[test]
    fn test_extract_date_none_invalid_month() {
        assert_eq!(extract_date_from_dir_name("20241301"), None);
    }

    #[test]
    fn test_extract_date_none_invalid_day() {
        assert_eq!(extract_date_from_dir_name("240132"), None);
    }

    #[test]
    fn test_extract_date_none_short_digits() {
        assert_eq!(extract_date_from_dir_name("abc12"), None);
    }

    #[test]
    fn test_extract_date_iso_priority_over_digits() {
        // "2024-03-01" 优先于 YYYYMMDD/YYMMDD
        let epoch = extract_date_from_dir_name("x2024-03-01x");
        assert_eq!(epoch, Some(date_to_epoch(2024, 3, 1, 0, 0, 0)));
    }

    // --- parse dir_date condition tests ---

    #[test]
    fn test_parse_dir_date_yymmdd() {
        let expr = FilterExpression::parse("dir_date <= 240301");
        assert!(expr.is_ok(), "Should parse YYMMDD dir_date");
    }

    #[test]
    fn test_parse_dir_date_yyyymmdd() {
        let expr = FilterExpression::parse("dir_date >= 20240101");
        assert!(expr.is_ok(), "Should parse YYYYMMDD dir_date");
    }

    #[test]
    fn test_parse_dir_date_iso_quoted() {
        let expr = FilterExpression::parse("dir_date == \"2024-03-01\"");
        assert!(expr.is_ok(), "Should parse quoted ISO dir_date");
    }

    #[test]
    fn dir_date_accepts_legacy_widths_and_requires_real_calendar_dates() {
        for raw in ["240229", "20240229", "'2024-02-29'", "'2024-2-29'"] {
            assert_eq!(
                parse_dir_date_value(raw).assert_value("valid leap day"),
                date_to_epoch(2024, 2, 29, 0, 0, 0)
            );
        }
        assert!(FilterExpression::parse("dir_date == '2024-1-1'").is_ok());
        for raw in [
            "abc",
            "240230",
            "20240230",
            "'2024-2-30'",
            "230229",
            "'24-1-1'",
            "'-123-1-1'",
            "'中文'",
        ] {
            let expr = format!("dir_date == {raw}");
            assert!(FilterExpression::parse(&expr).is_err(), "{expr}");
        }
        for field in ["accessed", "modified"] {
            assert!(FilterExpression::parse(&format!("{field} == '2024-1-1'")).is_err());
        }
    }

    /// 单个引号不是一对：解析必须报错而不是对 `[1..len-1]` 取到倒置区间。
    #[test]
    fn test_lone_quotes_are_rejected_without_panicking() {
        for field in ["modified", "accessed", "dir_date"] {
            for value in ["'", "\"", "''", "\"\""] {
                let expr = format!("{field} > {value}");
                assert!(FilterExpression::parse(&expr).is_err(), "{expr}");
            }
        }
        for expr in [
            "modified > '\"'",
            "modified > \"'\"",
            "accessed < \"'\"",
            "dir_date == '''",
            "dir_date == '\"'",
        ] {
            assert!(FilterExpression::parse(expr).is_err(), "{expr}");
        }
    }

    // --- evaluate dir_date condition tests ---

    #[test]
    fn test_dir_date_match_le() {
        // dir_date <= 240301, dir named "20240101" → Match(Path)
        let r = eval(
            "dir_date <= 240301",
            Some("20240101"),
            Some("20240101"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::Path));
    }

    #[test]
    fn test_dir_date_no_match_le() {
        // dir_date <= 240301, dir named "20240501" → MisMatch(FullPathNotMatch)
        let r = eval(
            "dir_date <= 240301",
            Some("20240501"),
            Some("20240501"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::MisMatch(MisMatchAddon::FullPathNotMatch));
    }

    #[test]
    fn test_dir_date_no_date_dir() {
        // dir_date <= 240301, dir named "nodate" → Match(NonPath)
        let r = eval(
            "dir_date <= 240301",
            Some("nodate"),
            Some("nodate"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));
    }

    #[test]
    fn test_dir_date_file_transparent() {
        // dir_date <= 240301 on a file → Match(NonPath)
        let r = eval(
            "dir_date <= 240301",
            Some("test.txt"),
            Some("test.txt"),
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::NonPath));
    }

    #[test]
    fn test_dir_date_eq_day_granularity() {
        // dir_date == "2024-03-01", dir named "20240301" → Match(Path)
        let r = eval(
            "dir_date == \"2024-03-01\"",
            Some("20240301"),
            Some("20240301"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::Path));
    }

    #[test]
    fn test_dir_date_gt() {
        // dir_date > 20240101, dir named "20240301" → Match(Path)
        let r = eval(
            "dir_date > 20240101",
            Some("20240301"),
            Some("20240301"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::Path));
    }

    #[test]
    fn test_dir_date_ne() {
        // dir_date != "2024-03-01", dir named "20240301" → MisMatch(FullPathNotMatch)
        let r = eval(
            "dir_date != \"2024-03-01\"",
            Some("20240301"),
            Some("20240301"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::MisMatch(MisMatchAddon::FullPathNotMatch));
    }

    #[test]
    fn test_dir_date_ne_different_date() {
        // dir_date != "2024-03-01", dir named "20240501" → Match(Path)
        let r = eval(
            "dir_date != \"2024-03-01\"",
            Some("20240501"),
            Some("20240501"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::Path));
    }

    #[test]
    fn test_dir_date_with_prefix() {
        // dir named "backup_240101" → should extract 240101
        let r = eval(
            "dir_date <= 240301",
            Some("backup_240101"),
            Some("backup_240101"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::Path));
    }

    #[test]
    fn test_dir_date_iso_in_name() {
        // dir named "project_2024-01-15_v2" → should extract 2024-01-15
        let r = eval(
            "dir_date <= \"2024-03-01\"",
            Some("project_2024-01-15_v2"),
            Some("project_2024-01-15_v2"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!(r, MatchResult::Match(MatchAddon::Path));
    }

    // --- should_skip integration tests for dir_date ---

    #[test]
    fn test_skip_dir_date_match() {
        // 日期目录匹配 → 保留，扫描子目录，按子目录自身的日期继续过滤
        let (skip, cont, check) = skip!(
            Some("dir_date <= 240301"),
            None,
            Some("20240101"),
            Some("20240101"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!((skip, cont, check), (false, true, true));
    }

    #[test]
    fn test_skip_dir_date_no_match() {
        // 日期目录不匹配 → 跳过，停止扫描
        let (skip, cont, check) = skip!(
            Some("dir_date <= 240301"),
            None,
            Some("20240501"),
            Some("20240501"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!((skip, cont, check), (true, false, false));
    }

    #[test]
    fn test_skip_dir_date_non_date_dir() {
        // 非日期目录 → 保留，扫描子目录，子项需检查
        let (skip, cont, check) = skip!(
            Some("dir_date <= 240301"),
            None,
            Some("project"),
            Some("project"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!((skip, cont, check), (false, true, true));
    }

    #[test]
    fn test_skip_dir_date_file() {
        // 文件 → 保留
        let (skip, cont, check) = skip!(
            Some("dir_date <= 240301"),
            None,
            Some("readme.txt"),
            Some("readme.txt"),
            Some("file"),
            None,
            None,
            None,
        );
        assert_eq!((skip, cont, check), (false, false, true));
    }

    #[test]
    fn test_skip_dir_date_and_path_combined_nondate_dir() {
        // 非日期目录 "project" → dir_date=Match(NonPath), path=PartialMatch → PartialMatch
        let (s, c, ch) = skip!(
            Some("dir_date <= \"2024-03-01\" and path == \"project/*\""),
            None,
            Some("project"),
            Some("project"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!((s, c, ch), (true, true, true));
    }

    #[test]
    fn test_skip_dir_date_and_path_combined_match() {
        // 日期子目录 "project/20240101" → dir_date=Match(Path), path=Match(Path) → Match(Path)
        let (s, c, ch) = skip!(
            Some("dir_date <= \"2024-03-01\" and path == \"project/*\""),
            None,
            Some("20240101"),
            Some("project/20240101"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!((s, c, ch), (false, true, true));
    }

    #[test]
    fn test_skip_dir_date_and_path_combined_no_match() {
        // 日期子目录不匹配 "project/20240501" → dir_date=MisMatch(Full), path=Match(Path) → MisMatch(Full)
        let (s, c, ch) = skip!(
            Some("dir_date <= \"2024-03-01\" and path == \"project/*\""),
            None,
            Some("20240501"),
            Some("project/20240501"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!((s, c, ch), (true, false, false));
    }

    #[test]
    fn test_skip_dir_date_range_match() {
        // dir_date >= 20240101 and dir_date <= 20240331
        let (s, c, ch) = skip!(
            Some("dir_date >= 20240101 and dir_date <= 20240331"),
            None,
            Some("20240215"),
            Some("20240215"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!((s, c, ch), (false, true, true));
    }

    #[test]
    fn test_skip_dir_date_range_no_match() {
        // 超出范围
        let (s, c, ch) = skip!(
            Some("dir_date >= 20240101 and dir_date <= 20240331"),
            None,
            Some("20240501"),
            Some("20240501"),
            Some("dir"),
            None,
            None,
            None,
        );
        assert_eq!((s, c, ch), (true, false, false));
    }

    // ==================== get_filter_field_definitions Tests ====================

    #[test]
    fn test_field_definitions_covers_all_condition_variants() {
        // 确保 get_filter_field_definitions 覆盖了 FilterCondition 的所有变体
        let defs = get_filter_field_definitions();
        let field_names: Vec<&str> = defs.iter().map(|d| d.name).collect();

        // FilterCondition 枚举的所有字段名
        let expected = vec![
            "name",
            "size",
            "modified",
            "accessed",
            "extension",
            "path",
            "type",
            "dir_date",
        ];
        for name in &expected {
            assert!(field_names.contains(name), "缺少字段定义: {name}");
        }
        assert_eq!(
            defs.len(),
            expected.len(),
            "字段数量应与 FilterCondition 变体数一致"
        );
    }

    #[test]
    fn test_field_definitions_operators_not_empty() {
        let defs = get_filter_field_definitions();
        for def in &defs {
            assert!(
                !def.operators.is_empty(),
                "字段 {} 的操作符列表不应为空",
                def.name
            );
        }
    }

    #[test]
    fn test_field_definitions_operators_are_valid() {
        // 所有操作符 value 必须能被 Lexer::parse_operator 解析
        let valid_ops = ["==", "!=", "<", ">", "<=", ">="];
        let defs = get_filter_field_definitions();
        for def in &defs {
            for op in &def.operators {
                assert!(
                    valid_ops.contains(&op.value),
                    "字段 {} 包含无效操作符: {}",
                    def.name,
                    op.value
                );
            }
        }
    }

    #[test]
    fn test_field_definitions_enum_field_has_values() {
        let defs = get_filter_field_definitions();
        let type_def = defs
            .iter()
            .find(|d| d.name == "type")
            .assert_value("应有 type 字段");
        let enum_values = type_def
            .enum_values
            .as_ref()
            .assert_value("type 字段应有 enum_values");
        assert!(enum_values.contains(&"file"));
        assert!(enum_values.contains(&"dir"));
        assert!(enum_values.contains(&"symlink"));
    }

    #[test]
    fn test_field_definitions_non_enum_fields_have_no_values() {
        let defs = get_filter_field_definitions();
        for def in &defs {
            if def.name != "type" {
                assert!(
                    def.enum_values.is_none(),
                    "非枚举字段 {} 不应有 enum_values",
                    def.name
                );
            }
        }
    }

    #[test]
    fn test_field_definitions_expressions_parseable() {
        // 验证每个字段+操作符组合能被 parse_filter_expression 成功解析
        let defs = get_filter_field_definitions();
        for def in &defs {
            for op in &def.operators {
                let test_value = match def.value_type {
                    "glob" => "\"*.txt\"",
                    "bytes" => "1024",
                    "duration_or_date" if matches!(op.value, "==" | "!=") => "20240229",
                    "duration_or_date" => "3d",
                    "enum" => def
                        .enum_values
                        .as_ref()
                        .and_then(|v| v.first())
                        .unwrap_or(&"file"),
                    "date" => "\"20240101\"",
                    _ => "test",
                };
                let expr = format!("{} {} {}", def.name, op.value, test_value);
                let result = parse_filter_expression(&expr);
                assert!(
                    result.is_ok(),
                    "表达式解析失败: '{}', 错误: {:?}",
                    expr,
                    result.err()
                );
            }
        }
    }
}
