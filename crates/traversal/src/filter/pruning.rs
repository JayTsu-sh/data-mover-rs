use data_mover_storage_core::storage::artifacts::ARTIFACT_PREFIX;

use self::DirectoryExclusion::{AlwaysPrunes, MayHide, Never, SubtreeOnly};
use super::{
    CompareOp, FilterASTNode, FilterCondition, FilterExpression, FilterMode, MatchResult,
    ModifiedValue, PathSegment,
};

impl CompareOp {
    pub(super) fn matches_size(self, actual: u64, expected: u64) -> bool {
        match self {
            Self::Eq => actual == expected,
            Self::Lt => actual < expected,
            Self::Gt => actual > expected,
            Self::Le => actual <= expected,
            Self::Ge => actual >= expected,
            Self::Ne => false,
        }
    }

    pub(super) fn accepts_match(self, matched: bool) -> bool {
        match self {
            Self::Eq => matched,
            Self::Ne => !matched,
            _ => false,
        }
    }
}

// A leading globstar can always consume more directories. A single
// trailing basename also tells us whether a named directory can be hidden
// without excluding its subtree.
#[derive(Clone, Copy, PartialEq, Eq)]
enum PathShape {
    Universal,
    EveryName,
    Component,
    RecursiveName,
    RecursiveSuffix,
    Anchored,
}

// A recursive prefix may consume zero segments. For one component we
// can discard it before checking either required or universal characters.
// Windows object names can themselves contain a glob separator.
fn component_pattern(mut pattern: &str) -> &str {
    let mut recursive = false;
    while let Some(rest) = pattern
        .strip_prefix("**")
        .and_then(|s| s.strip_prefix(std::path::is_separator))
    {
        recursive = true;
        pattern = rest;
    }
    if recursive && matches!(pattern, "" | "*") {
        "**"
    } else {
        pattern
    }
}

// glob consumes a character range as one specifier. Empty (reversed)
// ranges supply no candidates. Character classes cannot match separators.
fn class_all(chars: &str, accepts: impl Fn(char) -> bool) -> bool {
    let mut chars = chars.chars();
    while let Some(start) = chars.next() {
        let mut tail = chars.clone();
        if let (Some('-'), Some(end)) = (tail.next(), tail.next()) {
            chars = tail;
            // Each predicate accepts only a few characters, so even a
            // full Unicode range short-circuits after a handful of steps.
            if !(start..=end).all(&accepts) {
                return false;
            }
        } else if !accepts(start) {
            return false;
        }
    }
    true
}

// Glob classes never consume separators. Storage paths also forbid NUL.
fn unavailable_in_class(c: char) -> bool {
    c == '\0' || std::path::is_separator(c)
}

fn covers_every_name(pattern: &str, may_be_empty: bool, unavailable: fn(char) -> bool) -> bool {
    let pattern = component_pattern(pattern);
    if pattern == "**" {
        return true;
    }
    if cfg!(windows) {
        return false;
    }
    // Unbounded length needs a real wildcard. A class is one mandatory
    // character even if it contains '*' or is next to another class.
    let mut wildcard = false;
    let mut required = false;
    for (_, atom) in super::glob_atoms(pattern) {
        if atom == "*" {
            wildcard = true;
            continue;
        }
        if may_be_empty || required {
            return false;
        }
        if atom != "?"
            && !atom
                .strip_prefix("[!")
                .and_then(|s| s.strip_suffix(']'))
                .is_some_and(|s| class_all(s, unavailable))
        {
            return false;
        }
        required = true;
    }
    wildcard
}

// All leading globstars can consume zero directories. A fixed parent
// binds a depth, even if the parent is the empty segment.
fn has_fixed_parent(parts: &[PathSegment]) -> bool {
    parts
        .split_last()
        .is_some_and(|(_, parents)| parents.iter().any(|part| part.0.as_str() != "**"))
}

impl PathShape {
    fn of(parts: &[PathSegment], unavailable: fn(char) -> bool) -> Self {
        let Some((last, parents)) = parts.split_last() else {
            return Self::Universal;
        };
        if !has_fixed_parent(parts) {
            let suffix = last.0.as_str();
            if suffix == "**" || (!parents.is_empty() && suffix == "*") {
                return Self::Universal;
            }
            if covers_every_name(suffix, false, unavailable) {
                return Self::EveryName;
            }
        }
        if parts[0].0.as_str() != "**" {
            return if parents.is_empty() {
                Self::Component
            } else {
                Self::Anchored
            };
        }
        if parents.len() == 1 {
            Self::RecursiveName
        } else {
            Self::RecursiveSuffix
        }
    }

    fn can_reject_descendants(self) -> bool {
        matches!(self, Self::Component | Self::Anchored)
    }
}

// At a directory, exclusion AND needs two matches but only one local
// condition to hide. OR needs just one subtree proof to stop descending.
#[derive(Clone, Copy)]
enum DirectoryExclusion {
    Never,
    SubtreeOnly,
    MayHide,
    AlwaysPrunes,
}

impl DirectoryExclusion {
    fn and(self, other: Self) -> Self {
        match (self, other) {
            (Self::Never, _) | (_, Self::Never) => Self::Never,
            (Self::MayHide, _) | (_, Self::MayHide) => Self::MayHide,
            (Self::AlwaysPrunes, Self::AlwaysPrunes) => Self::AlwaysPrunes,
            _ => Self::SubtreeOnly,
        }
    }

    fn or(self, other: Self) -> Self {
        match (self, other) {
            (Self::AlwaysPrunes, _) | (_, Self::AlwaysPrunes) => Self::AlwaysPrunes,
            (Self::MayHide, _) | (_, Self::MayHide) => Self::MayHide,
            (Self::Never, Self::Never) => Self::Never,
            _ => Self::SubtreeOnly,
        }
    }
}

// Bind a changed proof only where it can affect a directory. Older
// evaluators also shared root lookups with other branches, even when the
// branch doing the lookup eventually failed its type test.
#[derive(Clone, Copy)]
struct DirectoryEffects {
    exclusion: DirectoryExclusion,
    changed_prefix: bool,
    cached_root: bool,
}

impl DirectoryEffects {
    fn combine(self, other: Self, conjunction: bool) -> Self {
        let exclusion = if conjunction {
            self.exclusion.and(other.exclusion)
        } else {
            self.exclusion.or(other.exclusion)
        };
        Self {
            exclusion,
            changed_prefix: !matches!(exclusion, DirectoryExclusion::Never)
                && (self.changed_prefix || other.changed_prefix),
            cached_root: self.cached_root || other.cached_root,
        }
    }
}

impl FilterExpression {
    pub(super) fn path_can_prune(parts: &[PathSegment]) -> bool {
        // Raw FilterInput has no StoragePath validation. Only separators
        // are excluded by glob itself, even inside a negated class.
        PathShape::of(parts, std::path::is_separator).can_reject_descendants()
    }
}

impl FilterASTNode {
    // Selection keys describe listings. Direct DSL calls can still pass
    // arbitrary paths, so keep this narrower proof out of runtime can_prune.
    fn can_prune_listed(&self, root_only: bool) -> bool {
        self.fold(
            (),
            |(), _| (),
            |condition, ()| match condition {
                FilterCondition::Path {
                    operator,
                    pattern,
                    pattern_parts,
                    ..
                } => {
                    if root_only {
                        *operator == CompareOp::Ne
                            && pattern.matches_with("", super::GLOB_MATCH_OPTIONS)
                    } else if *operator == CompareOp::Ne {
                        possible_path_match(pattern.as_str(), pattern_parts)
                    } else {
                        PathShape::of(pattern_parts, unavailable_in_class).can_reject_descendants()
                    }
                }
                _ => false,
            },
            |(), and, left, _| *left == and,
            |_, _, right| right,
        )
    }

    fn directory_effects(&self, check_root: bool, dated: bool) -> DirectoryEffects {
        self.fold(
            (),
            |(), _| (),
            |condition, ()| condition.directory_effects(check_root, dated),
            |(), _, _, _| false,
            |and, a, b| a.combine(b, and),
        )
    }

    fn reads_root(&self, negative_only: bool) -> bool {
        self.fold(
            (),
            |(), _| (),
            |condition, ()| {
                matches!(condition, FilterCondition::Path {
                pattern_parts, operator, ..
            } if pattern_parts.is_empty() && (!negative_only || *operator == CompareOp::Ne))
            },
            |(), _, left, _| *left,
            |_, _, right| right,
        )
    }
}

// Match the listing contract for ordinary child segments. Only rule out
// names forced by every possible character choice. On Windows a recursive
// prefix could instead consume a backslash within a visible storage name.
fn forces_unlisted_name(pattern: &str) -> bool {
    let pattern = if cfg!(windows) {
        pattern
    } else {
        component_pattern(pattern)
    };
    let forces = |text: &str, prefix: bool| {
        let mut atoms = super::glob_atoms(pattern);
        let fixed = text.chars().all(|expected| {
            atoms.next().is_some_and(|(_, atom)| {
                if let Some(class) = atom.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
                    !class.starts_with('!')
                        && class_all(class, |c| unavailable_in_class(c) || c == expected)
                } else {
                    atom.starts_with(expected)
                }
            })
        });
        fixed && (prefix || atoms.next().is_none())
    };
    forces(".", false) || forces("..", false) || forces(ARTIFACT_PREFIX, true)
}

// A literal slash is impossible in a storage name, except on Windows
// where glob can also match a backslash. A character class cannot match
// either separator. Extensions never contain a literal dot.
fn possible_component(pattern: &str, extension: bool, may_be_empty: bool) -> bool {
    if !extension && forces_unlisted_name(pattern) {
        return false;
    }
    let pattern = component_pattern(pattern);
    (may_be_empty || !pattern.is_empty())
        && super::glob_atoms(pattern).all(|(_, atom)| {
            if let Some(class) = atom.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
                class.starts_with('!')
                    || !class_all(class, |c| {
                        unavailable_in_class(c) || (extension && c == '.')
                    })
            } else {
                !(atom == "\0" || atom == "/" && !cfg!(windows) || atom == "." && extension)
            }
        })
}

// Keep the original pattern so a Windows globstar can consume a
// backslash within a name. Its suffix still needs a possible character.
fn possible_path_match(pattern: &str, parts: &[PathSegment]) -> bool {
    has_fixed_parent(parts) || possible_component(pattern, false, true)
}

impl FilterCondition {
    // Only the traversal adapter supplies these guarantees. A size comparison
    // is constant between its threshold and either end of the unsigned range.
    // An extension can be empty even on a named entry.
    fn may_match_directory(&self, check_root: bool) -> bool {
        match self {
            Self::Type { operator, value } => operator.accepts_match(value == "dir"),
            Self::Size { operator, value } => [0, *value, u64::MAX]
                .into_iter()
                .any(|size| operator.matches_size(size, *value)),
            Self::Name { operator, pattern } | Self::Extension { operator, pattern } => {
                let extension = matches!(self, Self::Extension { .. });
                let may_be_empty = extension || check_root;
                (operator.accepts_match(true)
                    && possible_component(pattern.as_str(), extension, may_be_empty))
                    || (operator.accepts_match(false)
                        && !covers_every_name(pattern.as_str(), may_be_empty, unavailable_in_class))
            }
            // Missing mtime never excludes. Relative day comparisons are
            // monotone or constant across the full range of elapsed seconds.
            Self::Modified {
                operator,
                value: value @ ModifiedValue::RelativeDays(_),
            } => [(i64::MIN, i64::MAX), (i64::MAX, i64::MIN)]
                .into_iter()
                .any(|(now, file)| {
                    matches!(
                        FilterExpression::evaluate_modified(*operator, value, Some(file), now),
                        MatchResult::Match(_)
                    )
                }),
            _ => true,
        }
    }

    fn directory_effects(&self, check_root: bool, dated: bool) -> DirectoryEffects {
        let mut effects = DirectoryEffects {
            exclusion: MayHide,
            changed_prefix: false,
            cached_root: false,
        };
        match self {
            _ if !self.may_match_directory(check_root) => {
                effects.exclusion = Never;
            }
            Self::Path {
                operator,
                pattern_parts,
                pattern,
                has_double_wildcard,
                ..
            } => {
                let shape = PathShape::of(pattern_parts, unavailable_in_class);
                let negative = *operator == CompareOp::Ne;
                // A partial path can hide an unnamed root or a directory
                // before another recursive suffix, even without a full match.
                if !check_root
                    && matches!(shape, PathShape::Component | PathShape::RecursiveName)
                    && !possible_path_match(pattern.as_str(), pattern_parts)
                {
                    if !negative {
                        effects.exclusion = Never;
                    } else if shape == PathShape::Component {
                        effects.exclusion = AlwaysPrunes;
                    }
                    return effects;
                }
                effects.exclusion = match (shape, negative) {
                    (PathShape::Universal | PathShape::EveryName, true) => Never,
                    (PathShape::EveryName, false)
                        if !check_root || pattern.matches_with("", super::GLOB_MATCH_OPTIONS) =>
                    {
                        AlwaysPrunes
                    }
                    (PathShape::Universal, false) => AlwaysPrunes,
                    (PathShape::Component, true) => SubtreeOnly,
                    (PathShape::Component | PathShape::RecursiveName, false)
                        if !check_root || pattern.matches_with("", super::GLOB_MATCH_OPTIONS) =>
                    {
                        SubtreeOnly
                    }
                    _ => MayHide,
                };
                effects.cached_root = dated && !negative && pattern_parts.is_empty();
                effects.changed_prefix = if negative {
                    shape == PathShape::Anchored && (!has_double_wildcard || dated)
                } else {
                    effects.cached_root
                        || (dated && pattern_parts.len() == 1 && !has_double_wildcard)
                };
            }
            _ => {}
        }
        effects
    }
}

impl FilterExpression {
    // Preserve the ordered AST spelling used by existing checkpoints. Derived
    // evaluation hints belong to the executable plan, never to the selection.
    pub(crate) fn selection_repr(expression: Option<&Self>) -> String {
        match expression {
            None => "None".to_owned(),
            Some(expr) => format!("Some(FilterExpression {{ root: {:?} }})", expr.root),
        }
    }

    /// A skipped subtree can already be behind a saved cursor. Select by expression
    /// shape, even for branches that happened to short-circuit on the last scan.
    pub(crate) fn selection_version(include: Option<&Self>, exclude: Option<&Self>) -> u8 {
        fn visit(node: &FilterASTNode, mode: FilterMode, path_version: u8) -> u8 {
            node.fold(
                path_version,
                |version, and| {
                    if !and {
                        version.max(5)
                    } else if mode == FilterMode::Exclude {
                        version.max(4)
                    } else if version >= 5 {
                        version.max(6)
                    } else {
                        version
                    }
                },
                |condition, path_version| match condition {
                    FilterCondition::DirDate { .. } => {
                        if mode == FilterMode::Exclude {
                            6
                        } else {
                            5
                        }
                    }
                    // Even a literal a/b used to inherit through a//b. A saved
                    // cursor cannot tell us whether an opaque key has been crossed.
                    FilterCondition::Path { pattern_parts, .. }
                        if has_fixed_parent(pattern_parts) =>
                    {
                        if cfg!(windows) {
                            13
                        } else {
                            8
                        }
                    }
                    FilterCondition::Path { pattern_parts, .. }
                        if pattern_parts
                            .iter()
                            .any(|part| part.0.as_str().contains('/')) =>
                    {
                        path_version.max(6)
                    }
                    // A name after only globstars is independent of intervening
                    // separators. Preserve its existing negative-exclusion version.
                    FilterCondition::Path {
                        operator: CompareOp::Ne,
                        pattern_after_wildcard,
                        ..
                    } if mode == FilterMode::Exclude && !pattern_after_wildcard.is_empty() => {
                        path_version.max(4)
                    }
                    FilterCondition::Path { .. } => path_version,
                    // Truncation also assigned negative seconds just before 1970 to day zero.
                    FilterCondition::Modified {
                        operator: CompareOp::Eq | CompareOp::Ne,
                        value: ModifiedValue::AbsoluteEpoch(epoch),
                    } if *epoch < 86_400 => 7,
                    FilterCondition::Modified { .. } if mode == FilterMode::Exclude => 3,
                    _ => 2,
                },
                |_, _, _, _| false,
                |_, a, b| a.max(b),
            )
        }
        let effects = exclude.map(|x| {
            x.root.directory_effects(
                include.is_some_and(|e| e.root.can_prune_listed(true)),
                x.root.has_directory_date(),
            )
        });
        let changed_prefix = effects.as_ref().is_some_and(|plan| {
            plan.changed_prefix
                || (plan.cached_root
                    && (include.is_some_and(|e| e.root.reads_root(false))
                        || exclude.is_some_and(|e| e.root.reads_root(true))))
        });
        // Previously hidden entries only consulted an include with dates. Other
        // path includes may have saved extra listings and failures in their totals.
        let included = include.map_or(2, |e| {
            let path_version = if e.can_prune
                && !e.root.has_directory_date()
                && effects.is_some_and(|plan| matches!(plan.exclusion, DirectoryExclusion::MayHide))
                && e.root.can_prune_listed(false)
            {
                7
            } else {
                2
            };
            visit(&e.root, FilterMode::Include, path_version)
        });
        let excluded = exclude.map_or(2, |e| visit(&e.root, FilterMode::Exclude, 2));
        included
            .max(excluded)
            .max(if changed_prefix { 9 } else { 2 })
    }
}

/// Only positive path matches are inherited by every descendant of a matched directory.
/// A negative path match can become false below it when `**` precedes another component.
pub(super) fn allows_unfiltered_descendants(node: &FilterASTNode) -> bool {
    node.fold(
        (),
        |(), _| (),
        |condition, ()| {
            matches!(
                condition,
                FilterCondition::Path {
                    operator: CompareOp::Eq,
                    ..
                }
            )
        },
        |(), _, left, _| !*left,
        |_, _, right| right,
    )
}

#[cfg(test)]
mod selection_matrix;

#[cfg(test)]
mod tests {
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
                            super::covers_every_name(
                                &pattern,
                                may_be_empty,
                                std::path::is_separator
                            ),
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
            let rule =
                parse_filter_expression(&format!("modified > {value}")).assert_value("modified");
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
        ).assert_value("date range");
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
}
