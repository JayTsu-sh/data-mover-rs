//! Which outer conjunctions can lose a subtree proof after an OR miss?
use std::path::is_separator;

use super::{
    CompareOp, FilterASTNode, FilterCondition, PathSegment, PathShape, listed_path_effects,
    path_rejects_root,
};

// max joins alternative sources of evidence. min requires both sources.
// Direct callers can supply raw names that storage listings cannot expose.
#[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(in crate::filter) enum Mixed {
    #[default]
    Never,
    RawOnly,
    Listed,
}

impl Mixed {
    pub(in crate::filter) fn compile(root: &FilterASTNode, can_prune: bool) -> Self {
        if !can_prune || !matches!(root, FilterASTNode::And(..)) {
            return Self::Never;
        }
        let plan = Self::analyze(root, false);
        if !plan.has_or {
            return Self::Never;
        }
        let mut needed = plan.skipped.max(plan.prefix);
        // A negative component can miss locally at the unnamed root, but a
        // proof valid only on named directories cannot be lost there.
        if needed != Self::Listed && root.can_reject_root() {
            needed = needed.max(Self::analyze(root, true).skipped);
        }
        needed
    }

    fn analyze(root: &FilterASTNode, at_root: bool) -> Branch {
        root.fold(
            (),
            |(), _| (),
            |condition, ()| Branch::leaf(condition, at_root),
            |(), _, _, _| false,
            |and, a, b| a.join(b, and),
        )
    }
}

#[derive(Clone, Copy, Default)]
struct Branch {
    proof: Mixed,
    local: Mixed,
    lazy: Mixed,
    has_or: bool,
    prefix: Mixed,
    skipped: Mixed,
    dated: bool,
}

impl Branch {
    fn leaf(condition: &FilterCondition, at_root: bool) -> Self {
        // A listed directory has a name, path, extension and size. Only
        // its timestamp can still be absent after observation finishes.
        let mut branch = Self {
            lazy: match condition {
                FilterCondition::Modified { .. } => Mixed::Listed,
                FilterCondition::Type { .. } | FilterCondition::DirDate { .. } => Mixed::Never,
                _ => Mixed::RawOnly,
            },
            ..Self::default()
        };
        match condition {
            FilterCondition::DirDate { .. } => {
                branch.dated = true;
                if !at_root {
                    branch.proof = Mixed::Listed;
                }
            }
            FilterCondition::Path {
                operator,
                pattern,
                pattern_parts,
                ..
            } => {
                if at_root {
                    if path_rejects_root(*operator, pattern) {
                        branch.proof = Mixed::Listed;
                    } else if *operator == CompareOp::Ne {
                        branch.local = Mixed::Listed;
                    }
                    return branch;
                }
                branch.listed_path(*operator, pattern, pattern_parts);
            }
            // Direct calls can use names outside the listing domain.
            _ if condition.directory_match_possible(at_root, false) => branch.local = Mixed::Listed,
            FilterCondition::Type { .. } => {}
            _ => branch.local = Mixed::RawOnly,
        }
        branch
    }

    fn listed_path(
        &mut self,
        operator: CompareOp,
        pattern: &glob::Pattern,
        pattern_parts: &[PathSegment],
    ) {
        let shape = PathShape::of(pattern_parts, is_separator);
        let (listed, can_prune) = listed_path_effects(operator, pattern, pattern_parts);
        self.proof = if can_prune {
            Mixed::Listed
        } else if operator == CompareOp::Ne || shape.can_reject_descendants() {
            Mixed::RawOnly
        } else {
            Mixed::Never
        };
        self.local = match listed {
            PathShape::Universal => Mixed::Never,
            // A single component can miss locally on /name, but
            // listings never pass such a leading slash.
            PathShape::Component | PathShape::EveryName => Mixed::RawOnly,
            // At a named boundary **/name either matches or can
            // still match below. Its negation never misses locally.
            PathShape::RecursiveName if operator == CompareOp::Ne => Mixed::RawOnly,
            _ => Mixed::Listed,
        };
        if operator == CompareOp::Eq && matches!(shape, PathShape::Anchored) {
            self.prefix = self.proof;
        }
    }

    fn join(self, right: Self, and: bool) -> Self {
        let dated = self.dated || right.dated;
        // For both operators only two absent operands yield LazyMatch.
        let lazy = self.lazy.min(right.lazy);
        if !and {
            // OR combines two subtree proofs into one. A miss paired
            // with a local miss or missing timestamp is only local.
            let local = |a: Self, b: Self| a.local.max(a.lazy).min(b.local.max(b.proof));
            return Self {
                dated,
                lazy,
                has_or: true,
                proof: self.proof.min(right.proof),
                local: local(self, right).max(local(right, self)),
                ..Self::default()
            };
        }
        // The old AND evaluated a dated right side even after a local miss.
        // It could still skip another path inside a nested conjunction.
        let mut skipped = self.skipped.max(right.skipped);
        if !right.dated {
            skipped = skipped.max(self.local.min(right.proof));
        }
        Self {
            dated,
            lazy,
            has_or: self.has_or || right.has_or,
            proof: self.proof.max(right.proof),
            local: self.local.max(right.local),
            prefix: self.prefix.max(right.prefix),
            skipped,
        }
    }
}
