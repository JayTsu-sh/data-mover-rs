use data_mover_storage_core::storage::artifacts::ARTIFACT_PREFIX;

mod mixed;
pub(super) use mixed::Mixed;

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
fn class_ranges(chars: &str) -> impl Iterator<Item = (char, char)> {
    let mut chars = chars.chars();
    std::iter::from_fn(move || {
        let start = chars.next()?;
        let mut tail = chars.clone();
        if let (Some('-'), Some(end)) = (tail.next(), tail.next()) {
            chars = tail;
            Some((start, end))
        } else {
            Some((start, start))
        }
    })
}

// Each predicate accepts only a few characters. Even a full Unicode gap
// therefore short-circuits without enumerating the entire character set.
fn ranges_all(chars: &str, accepts: impl Fn(char) -> bool) -> bool {
    class_ranges(chars).all(|(start, end)| (start..=end).all(&accepts))
}

fn class_all(class: &str, accepts: impl Fn(char) -> bool) -> bool {
    let Some(excluded) = class.strip_prefix('!') else {
        return ranges_all(class, accepts);
    };
    complement_all(excluded, accepts)
}

// Check the gaps in a union of scalar ranges. Both an impossible negated
// class and a universal positive class leave no usable character here.
fn complement_all(excluded: &str, accepts: impl Fn(char) -> bool) -> bool {
    // An ordinary negated class leaves the maximum scalar available.
    if !excluded.contains(char::MAX) && !accepts(char::MAX) {
        return false;
    }
    let mut ranges: Vec<_> = class_ranges(excluded).collect();
    ranges.sort_unstable();
    let mut cursor = char::MIN;
    for (start, end) in ranges {
        if start > end || end < cursor {
            continue;
        }
        if !(cursor..start).all(&accepts) {
            return false;
        }
        let Some(next) = (end..=char::MAX).nth(1) else {
            return true;
        };
        cursor = next;
    }
    (cursor..=char::MAX).all(accepts)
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
        if atom != "?" {
            let Some(class) = atom.strip_prefix('[').and_then(|s| s.strip_suffix(']')) else {
                return false;
            };
            let covers = match class.strip_prefix('!') {
                Some(excluded) => ranges_all(excluded, unavailable),
                None => complement_all(class, unavailable),
            };
            if !covers {
                return false;
            }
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
    pub(crate) fn for_listing(mut self) -> Self {
        if self.mixed == Mixed::RawOnly {
            self.mixed = Mixed::Never;
        }
        self
    }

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
                        path_rejects_root(*operator, pattern)
                    } else {
                        listed_path_effects(*operator, pattern, pattern_parts).1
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
                    class_all(class, |c| unavailable_in_class(c) || c == expected)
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
                !class_all(class, |c| {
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

// A positive path can still match below the unnamed root. Only a
// negative path matching the empty key can reject the entire subtree.
fn path_rejects_root(operator: CompareOp, pattern: &glob::Pattern) -> bool {
    operator == CompareOp::Ne && pattern.matches_with("", super::GLOB_MATCH_OPTIONS)
}

fn listed_path_effects(
    operator: CompareOp,
    pattern: &glob::Pattern,
    parts: &[PathSegment],
) -> (PathShape, bool) {
    let shape = PathShape::of(parts, unavailable_in_class);
    let can_prune = if operator == CompareOp::Ne {
        possible_path_match(pattern.as_str(), parts)
    } else {
        shape.can_reject_descendants()
    };
    (shape, can_prune)
}

impl FilterCondition {
    // Only the traversal adapter supplies these guarantees. A size comparison
    // is constant between its threshold and either end of the unsigned range.
    // An extension can be empty even on a named entry.
    fn directory_match_possible(&self, check_root: bool, expected: bool) -> bool {
        match self {
            Self::Type { operator, value } => operator.accepts_match(value == "dir") == expected,
            Self::Size { operator, value } => [0, *value, u64::MAX]
                .into_iter()
                .any(|size| operator.matches_size(size, *value) == expected),
            Self::Name { operator, pattern } | Self::Extension { operator, pattern } => {
                let extension = matches!(self, Self::Extension { .. });
                let may_be_empty = extension || check_root;
                (operator.accepts_match(true) == expected
                    && possible_component(pattern.as_str(), extension, may_be_empty))
                    || (operator.accepts_match(false) == expected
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
                    ) == expected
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
            _ if !self.directory_match_possible(check_root, true) => {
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

    // Old v2 tasks keep their existing contract. For newer keys, the
    // ordered spelling of a glob alone cannot identify its separator rules.
    // A fixed parent already selects distinct versions on Windows and Unix
    // unless a mixed include takes precedence over both expressions.
    pub(crate) fn selection_separator(
        include: Option<&Self>,
        exclude: Option<&Self>,
        version: u8,
    ) -> Option<bool> {
        if version == 2 {
            return None;
        }
        let mixed = include.is_some_and(|e| e.mixed == Mixed::Listed);
        let mut sensitive = false;
        for expr in [include, exclude].into_iter().flatten() {
            let already_bound = expr.root.fold(
                (),
                |(), _| (),
                |condition, ()| {
                    let pattern = match condition {
                        FilterCondition::Path { pattern_parts, .. }
                            if !mixed && has_fixed_parent(pattern_parts) =>
                        {
                            return true;
                        }
                        FilterCondition::Path { pattern, .. }
                        | FilterCondition::Name { pattern, .. }
                        | FilterCondition::Extension { pattern, .. } => pattern,
                        _ => return false,
                    };
                    sensitive |= pattern.as_str().contains(['/', '\\', '*', '?', '[']);
                    false
                },
                |(), _, left, _| *left,
                |_, _, right| right,
            );
            if already_bound {
                return None;
            }
        }
        sensitive.then_some(cfg!(windows))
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
            // A previous scan could descend after a mixed OR miss and
            // persist extra listings or failures before the saved cursor.
            if e.mixed == Mixed::Listed {
                return 14;
            }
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

#[cfg(test)]
mod selection_matrix;

#[cfg(test)]
mod tests;
