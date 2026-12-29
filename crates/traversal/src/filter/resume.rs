//! Whether re-listing an ancestor can change an exclusion's descent decision.
//! Reading a directory can update its atime, even with a fixed filter clock.
//! The checkpoint stores neither that observation nor every pending sibling.

use super::{FilterASTNode, FilterCondition, FilterExpression};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Predicate {
    Never,
    Always,
    Stable,
    DependsOnAtime,
}

impl Predicate {
    fn and(self, other: Self) -> Self {
        match (self, other) {
            (Self::Never, _) | (_, Self::Never) => Self::Never,
            (Self::Always, p) | (p, Self::Always) => p,
            (Self::DependsOnAtime, _) | (_, Self::DependsOnAtime) => Self::DependsOnAtime,
            _ => Self::Stable,
        }
    }

    fn or(self, other: Self) -> Self {
        match (self, other) {
            (Self::Always, _) | (_, Self::Always) => Self::Always,
            (Self::Never, p) | (p, Self::Never) => p,
            (Self::DependsOnAtime, _) | (_, Self::DependsOnAtime) => Self::DependsOnAtime,
            _ => Self::Stable,
        }
    }
}

// Only full matches can participate in a prune. A partial match hides the
// directory but stays partial under AND, even if combined with a path hit.
struct Exclusion {
    full: Predicate,
    prune: Predicate,
}

impl Exclusion {
    fn of(node: &FilterASTNode) -> Self {
        use Predicate::{Always, DependsOnAtime, Never, Stable};
        match node {
            FilterASTNode::Condition(condition) => {
                let full = match condition {
                    FilterCondition::Accessed { .. } => DependsOnAtime,
                    FilterCondition::Type { operator, value } => {
                        if operator.matches_type("dir", value) {
                            Always
                        } else {
                            Never
                        }
                    }
                    _ => Stable,
                };
                Self {
                    full,
                    prune: if node.can_prune() { Stable } else { Never },
                }
            }
            FilterASTNode::And(pair) => {
                let left = Self::of(&pair.left);
                let right = Self::of(&pair.right);
                Self {
                    full: left.full.and(right.full),
                    prune: left.prune.and(right.full).or(right.prune.and(left.full)),
                }
            }
            FilterASTNode::Or(pair) => {
                let left = Self::of(&pair.left);
                let right = Self::of(&pair.right);
                Self {
                    full: left.full.or(right.full),
                    prune: left.prune.or(right.prune),
                }
            }
        }
    }
}

impl FilterExpression {
    pub(crate) fn exclusion_pruning_depends_on_atime(&self) -> bool {
        self.root.can_prune() && Exclusion::of(&self.root).prune == Predicate::DependsOnAtime
    }
}
