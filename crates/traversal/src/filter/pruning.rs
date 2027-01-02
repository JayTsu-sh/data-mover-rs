use std::iter::from_fn;
use std::path::is_separator;

use data_mover_storage_core::storage::artifacts::ARTIFACT_PREFIX;

mod mixed;
pub(super) use mixed::Mixed;

use super::{
    CompareOp, FilterASTNode, FilterCondition, FilterExpression, MatchResult, ModifiedValue,
    PathSegment,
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
        .and_then(|s| s.strip_prefix(is_separator))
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
    from_fn(move || {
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

struct CharacterClass<'a> {
    ranges: &'a str,
    negated: bool,
}

impl<'a> CharacterClass<'a> {
    fn parse(atom: &'a str) -> Option<Self> {
        let body = atom.strip_prefix('[')?.strip_suffix(']')?;
        let excluded = body.strip_prefix('!');
        Some(Self {
            ranges: excluded.unwrap_or(body),
            negated: excluded.is_some(),
        })
    }

    fn all(&self, accepts: impl Fn(char) -> bool) -> bool {
        if self.negated {
            complement_all(self.ranges, accepts)
        } else {
            ranges_all(self.ranges, accepts)
        }
    }

    fn covers(&self, unavailable: fn(char) -> bool) -> bool {
        if self.negated {
            ranges_all(self.ranges, unavailable)
        } else {
            complement_all(self.ranges, unavailable)
        }
    }

    fn contains_backslash(&self) -> bool {
        class_ranges(self.ranges).any(|(lo, hi)| (lo..=hi).contains(&'\\')) != self.negated
    }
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
    c == '\0' || is_separator(c)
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
            let Some(class) = CharacterClass::parse(atom) else {
                return false;
            };
            if !class.covers(unavailable) {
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
        PathShape::of(parts, is_separator).can_reject_descendants()
    }
}

impl FilterASTNode {
    fn can_reject_root(&self) -> bool {
        self.fold(
            (),
            |(), _| (),
            |condition, ()| {
                matches!(condition, FilterCondition::Path { operator, pattern, .. }
                if path_rejects_root(*operator, pattern))
            },
            |(), and, left, _| *left == and,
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
                if let Some(class) = CharacterClass::parse(atom) {
                    class.all(|c| unavailable_in_class(c) || c == expected)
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
            if let Some(class) = CharacterClass::parse(atom) {
                !class.all(|c| unavailable_in_class(c) || (extension && c == '.'))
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

    fn matching_directories(&self) -> Directories {
        let named = self.directory_match_possible(false, true);
        let root = match self {
            Self::Name { operator, pattern } | Self::Extension { operator, pattern } => {
                operator.accepts_match(pattern.matches_with("", super::GLOB_MATCH_OPTIONS))
            }
            _ => named,
        };
        Directories { named, root }
    }
}

// Keep the two populations separate across the entire conjunction. A match
// possible only at the unnamed root cannot enable pruning a named child.
#[derive(Clone, Copy, Default)]
struct Directories {
    named: bool,
    root: bool,
}

impl Directories {
    const BOTH: Self = Self {
        named: true,
        root: true,
    };

    fn any(self) -> bool {
        self.named || self.root
    }

    fn union(self, other: Self) -> Self {
        Self {
            named: self.named || other.named,
            root: self.root || other.root,
        }
    }

    fn intersect(self, other: Self) -> Self {
        Self {
            named: self.named && other.named,
            root: self.root && other.root,
        }
    }

    fn combine(self, and: bool, other: Self) -> Self {
        if and {
            self.intersect(other)
        } else {
            self.union(other)
        }
    }
}

// Only two semantic generations matter: unchanged mainline rules and current
// rules. A platform-dependent glob always requires the current tagged key.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Binding {
    #[default]
    Unchanged,
    Current,
    Separator,
}

impl Binding {
    fn glob(pattern: &str) -> Self {
        // A bare globstar consumes separators on both platforms. In a class
        // only a backslash accepted on Unix can be lost on Windows.
        if !pattern.contains('\\') && component_pattern(pattern) == "**" {
            return Self::Unchanged;
        }
        let sensitive = super::glob_atoms(pattern).any(|(_, atom)| {
            if let Some(class) = CharacterClass::parse(atom) {
                class.contains_backslash()
            } else {
                matches!(atom, "*" | "?" | "/" | "\\")
            }
        });
        if sensitive {
            Self::Separator
        } else {
            Self::Unchanged
        }
    }

    fn condition(condition: &FilterCondition) -> Self {
        match condition {
            FilterCondition::DirDate { .. } => Self::Current,
            FilterCondition::Modified {
                operator: CompareOp::Eq | CompareOp::Ne,
                value: ModifiedValue::AbsoluteEpoch(epoch),
            } if *epoch < 86_400 => Self::Current,
            FilterCondition::Path {
                pattern,
                pattern_parts,
                ..
            } => {
                // Slashes inside a class used to split a path as well.
                let glob = Self::glob(pattern.as_str());
                if pattern_parts
                    .iter()
                    .any(|part| part.0.as_str().contains('/'))
                {
                    glob.max(Self::Current)
                } else {
                    glob
                }
            }
            FilterCondition::Name { pattern, .. } | FilterCondition::Extension { pattern, .. } => {
                Self::glob(pattern.as_str())
            }
            _ => Self::Unchanged,
        }
    }
}

#[derive(Clone, Copy, Default)]
struct DirectoryPlan {
    path_under_or: bool,
    components_only: bool,
    binding: Binding,
    may_match: Directories,
    prune: Directories,
}

impl DirectoryPlan {
    fn include(expr: &FilterExpression, excluded: Option<&FilterCondition>) -> Self {
        let mut plan = expr.root.fold(
            false,
            |in_or, and| in_or || !and,
            |condition, in_or| Self::leaf(condition, in_or, excluded),
            |_, _, _, _| false,
            Self::join,
        );
        // Single, nonempty path components either settle the first named
        // segment or reject it completely. At the unnamed root none can
        // prune. OR cannot combine a local miss with a subtree rejection.
        if expr.mixed == Mixed::Listed
            || (plan.path_under_or && !expr.positive_paths_only && !plan.components_only)
        {
            plan.binding = plan.binding.max(Binding::Current);
        }
        plan
    }

    fn leaf(condition: &FilterCondition, in_or: bool, excluded: Option<&FilterCondition>) -> Self {
        let binding = Binding::condition(condition);
        if let FilterCondition::Path {
            operator,
            pattern,
            pattern_parts,
            ..
        } = condition
        {
            // On a full path miss the opposite comparison proves a
            // subtree hit. A leading exclusion already stopped there.
            let covered = matches!(
                excluded,
                Some(FilterCondition::Path { operator: other, pattern: first, .. })
                    if operator != other && pattern.as_str() == first.as_str()
            );
            return Self {
                binding,
                path_under_or: in_or,
                components_only: pattern_parts.len() == 1
                    && !pattern.matches_with("", super::GLOB_MATCH_OPTIONS),
                may_match: Directories::BOTH,
                prune: if covered {
                    Directories::default()
                } else {
                    Directories {
                        named: listed_path_effects(*operator, pattern, pattern_parts).1,
                        root: path_rejects_root(*operator, pattern),
                    }
                },
            };
        }
        // Missing mtime is permissive on includes. Only a guaranteed
        // directory miss can make the next independent AND unreachable.
        Self {
            binding,
            may_match: if matches!(condition, FilterCondition::Modified { .. }) {
                Directories::BOTH
            } else {
                condition.matching_directories()
            },
            ..Self::default()
        }
    }

    fn join(and: bool, left: Self, right: Self) -> Self {
        // Even an unreachable directory branch may decide files. Always
        // combine its binding. Path ORs and dates already require current keys.
        Self {
            binding: left.binding.max(right.binding),
            path_under_or: left.path_under_or || right.path_under_or,
            components_only: left.components_only && right.components_only,
            may_match: left.may_match.combine(and, right.may_match),
            prune: if and {
                left.prune.union(left.may_match.intersect(right.prune))
            } else {
                left.prune.intersect(right.prune)
            },
        }
    }

    fn with_exclude(self, expr: &FilterExpression) -> Binding {
        let exclude = expr.root.fold(
            (),
            |(), _| (),
            |condition, ()| Exclusion::leaf(condition),
            |(), _, _, _| false,
            Exclusion::join,
        );
        let binding = self.binding.max(exclude.binding);
        if exclude.changed.any()
            || self
                .prune
                .intersect(exclude.local.union(exclude.partial))
                .any()
        {
            binding.max(Binding::Current)
        } else {
            binding
        }
    }
}

// All modified comparisons share the same observation. When it is absent
// a pure time range cannot exclude an entry under either set of rules.
// A mixed AND used to let another field stand in for the missing value.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum ExclusionFields {
    #[default]
    Other,
    Modified,
    Mixed,
}

// Potential directory results for portable rules. A local match and a
// partial path both hide a directory, but only a match short-circuits OR.
// File-sensitive glob and date bindings always survive the directory fold.
#[derive(Clone, Copy, Default)]
struct Exclusion {
    binding: Binding,
    fields: ExclusionFields,
    always_prunes: bool,
    subtree: Directories,
    local: Directories,
    partial: Directories,
    changed: Directories,
}

impl Exclusion {
    fn leaf(condition: &FilterCondition) -> Self {
        let binding = Binding::condition(condition);
        let FilterCondition::Path {
            operator,
            pattern,
            pattern_parts,
            ..
        } = condition
        else {
            return Self {
                binding,
                fields: if matches!(condition, FilterCondition::Modified { .. }) {
                    ExclusionFields::Modified
                } else {
                    ExclusionFields::Other
                },
                local: condition.matching_directories(),
                ..Self::default()
            };
        };
        // Only portable components and universal paths can retain a mainline
        // key. Their only partial match is at the unnamed root.
        let root = pattern.matches_with("", super::GLOB_MATCH_OPTIONS);
        let positive = *operator == CompareOp::Eq;
        let shape = PathShape::of(pattern_parts, unavailable_in_class);
        let named = if positive {
            pattern_parts.is_empty() || possible_path_match(pattern.as_str(), pattern_parts)
        } else {
            !matches!(shape, PathShape::Universal | PathShape::EveryName)
        };
        Self {
            binding,
            always_prunes: positive && shape == PathShape::Universal,
            subtree: Directories {
                named,
                root: positive && root,
            },
            partial: Directories {
                named: false,
                root: positive && !root,
            },
            ..Self::default()
        }
    }

    fn matched(&self) -> Directories {
        self.subtree.union(self.local)
    }

    fn join(and: bool, left: Self, right: Self) -> Self {
        let binding = left.binding.max(right.binding);
        let fields = if left.fields == right.fields {
            left.fields
        } else {
            ExclusionFields::Mixed
        };
        if !and {
            // Even an unreachable branch retains its expression binding.
            if left.always_prunes {
                return Self {
                    binding,
                    fields,
                    ..left
                };
            }
            // An earlier local hit used to skip a later subtree proof.
            if right.always_prunes && !left.local.any() && !left.changed.any() {
                return Self {
                    binding,
                    fields,
                    ..right
                };
            }
            return Self {
                binding,
                fields,
                always_prunes: false,
                subtree: left.subtree.union(right.subtree),
                local: left.local.union(right.local),
                partial: left.partial.union(right.partial),
                changed: left
                    .changed
                    .union(right.changed)
                    .union(left.local.intersect(right.subtree)),
            };
        }
        // A path AND a per-entry match hides only the current directory.
        // A guaranteed miss on either side cancels any directory effect.
        let mixed = left
            .subtree
            .intersect(right.local)
            .union(right.subtree.intersect(left.local));
        let matched = left.matched().intersect(right.matched());
        let partial = left
            .partial
            .intersect(right.matched().union(right.partial))
            .union(right.partial.intersect(left.matched()));
        Self {
            binding: if fields == ExclusionFields::Mixed {
                binding.max(Binding::Current)
            } else {
                binding
            },
            fields,
            always_prunes: left.always_prunes && right.always_prunes,
            subtree: left.subtree.intersect(right.subtree),
            local: left.local.intersect(right.local).union(mixed),
            partial,
            changed: mixed.union(matched.intersect(left.changed.union(right.changed))),
        }
    }
}

impl FilterExpression {
    // Only the ordered expression belongs to the key, not derived execution hints.
    pub(crate) fn selection_repr(expression: Option<&Self>) -> String {
        match expression {
            None => "None".to_owned(),
            Some(expr) => format!("Some(FilterExpression {{ root: {:?} }})", expr.root),
        }
    }

    // Only the first OR operand is guaranteed to run and independently
    // exclude a subtree. A conjunction may still reject that operand.
    fn first_exclusion(&self) -> Option<&FilterCondition> {
        let mut node = self.root.as_ref();
        while let FilterASTNode::Or(left, _, _) = node {
            node = left;
        }
        match node {
            FilterASTNode::Condition(c) => Some(c),
            _ => None,
        }
    }

    pub(crate) fn selection_binding(include: Option<&Self>, exclude: Option<&Self>) -> Binding {
        let plan = include
            .map(|expr| DirectoryPlan::include(expr, exclude.and_then(Self::first_exclusion)))
            .unwrap_or_default();
        exclude.map_or(plan.binding, |expr| plan.with_exclude(expr))
    }
}

#[cfg(test)]
mod selection_matrix;

#[cfg(test)]
mod tests;
