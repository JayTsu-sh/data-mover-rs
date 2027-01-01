//! Which outer conjunctions can lose a subtree proof after an OR miss?
use super::{
    CompareOp, FilterASTNode, FilterCondition, PathShape, possible_path_match, unavailable_in_class,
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
        root.fold(
            (),
            |(), _| (),
            |condition, ()| Branch::leaf(condition),
            |(), _, _, _| false,
            |and, a, b| a.join(b, and),
        )
        .mixed
    }
}

#[derive(Clone, Copy, Default)]
struct Branch {
    proof: Mixed,
    alternative: Mixed,
    prefix: Mixed,
    skipped: Mixed,
    mixed: Mixed,
    dated: bool,
}

impl Branch {
    fn leaf(condition: &FilterCondition) -> Self {
        let mut branch = Self::default();
        match condition {
            FilterCondition::DirDate { .. } => {
                branch.dated = true;
                branch.proof = Mixed::Listed;
            }
            FilterCondition::Path {
                operator,
                pattern,
                pattern_parts,
                ..
            } => {
                let shape = PathShape::of(pattern_parts, std::path::is_separator);
                let listed = PathShape::of(pattern_parts, unavailable_in_class);
                branch.proof = if *operator == CompareOp::Ne {
                    if possible_path_match(pattern.as_str(), pattern_parts) {
                        Mixed::Listed
                    } else {
                        Mixed::RawOnly
                    }
                } else if listed.can_reject_descendants() {
                    Mixed::Listed
                } else if shape.can_reject_descendants() {
                    Mixed::RawOnly
                } else {
                    Mixed::Never
                };
                if *operator == CompareOp::Eq && matches!(shape, PathShape::Anchored) {
                    branch.prefix = branch.proof;
                }
            }
            _ => {}
        }
        branch
    }

    fn join(self, right: Self, and: bool) -> Self {
        let dated = self.dated || right.dated;
        let alternative = self.alternative.max(right.alternative);
        if !and {
            // Inside an OR both branches already keep subtree proofs.
            return Self {
                dated,
                alternative: alternative.max(self.proof).max(right.proof),
                proof: self.proof.min(right.proof),
                ..Self::default()
            };
        }
        // The old AND evaluated a dated right side even after a local miss.
        // It could still skip another path inside a nested conjunction.
        let skipped_right = if right.dated {
            right.skipped
        } else {
            right.proof
        };
        let after = self.alternative.min(skipped_right.max(right.prefix));
        let before = right.alternative.min(self.skipped.max(self.prefix));
        Self {
            dated,
            alternative,
            proof: self.proof.max(right.proof),
            prefix: self.prefix.max(right.prefix),
            skipped: self.skipped.max(skipped_right),
            mixed: self.mixed.max(right.mixed).max(after).max(before),
        }
    }
}
