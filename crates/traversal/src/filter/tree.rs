//! Ordered traversal and release of left-deep filter expressions.
use std::ops::Deref;
use std::sync::Arc;

use super::{FilterASTNode, FilterCondition};

// A child edge owns a shared subtree until the edge is dropped. Taking the
// edge lets the last owner release both children without recursive Arc drops.
#[derive(Clone)]
pub(super) struct Child {
    node: Option<Arc<FilterASTNode>>,
    pub(super) has_subtree_filter: bool,
}

impl Child {
    pub(super) fn new(node: Arc<FilterASTNode>) -> Self {
        let has_subtree_filter = match node.as_ref() {
            FilterASTNode::Condition(condition) => matches!(
                condition,
                FilterCondition::Path { .. } | FilterCondition::DirDate { .. }
            ),
            FilterASTNode::And(a, b, _) | FilterASTNode::Or(a, b, _) => {
                a.has_subtree_filter || b.has_subtree_filter
            }
        };
        Self {
            node: Some(node),
            has_subtree_filter,
        }
    }
}

impl Deref for Child {
    type Target = Arc<FilterASTNode>;

    fn deref(&self) -> &Self::Target {
        let Some(node) = &self.node else {
            unreachable!("only Drop detaches a child")
        };
        node
    }
}

impl Drop for Child {
    fn drop(&mut self) {
        let mut next = self.node.take();
        let mut pending = Vec::new();
        while let Some(edge) = next {
            // Exactly one owner takes each node, including concurrent drops
            // of an expression and its shared ancestor projection.
            if let Some(FilterASTNode::And(mut a, mut b, _) | FilterASTNode::Or(mut a, mut b, _)) =
                Arc::into_inner(edge)
            {
                pending.extend(a.node.take());
                next = b.node.take();
            } else {
                next = pending.pop();
            }
        }
    }
}

impl FilterASTNode {
    // Each operator gives both children the same context. The left result
    // can settle the branch before we touch the right (including its caches).
    pub(super) fn fold<'a, M: Copy, T>(
        &'a self,
        mut mode: M,
        mut child_mode: impl FnMut(M, bool) -> M,
        mut leaf: impl FnMut(&'a FilterCondition, M) -> T,
        settled: impl Fn(M, bool, &T, &Child) -> bool,
        combine: impl Fn(bool, T, T) -> T,
    ) -> T {
        enum Frame<'a, M, T> {
            Right(&'a Child, M, bool),
            Combine(T, bool),
        }
        let mut node = self;
        let mut pending = Vec::new();
        'visit: loop {
            let mut value = match node {
                Self::Condition(condition) => leaf(condition, mode),
                Self::And(left, right, _) | Self::Or(left, right, _) => {
                    let and = matches!(node, Self::And(..));
                    mode = child_mode(mode, and);
                    // A leaf pair or decisive left leaf needs no new frame.
                    // A left-deep chain already has pending right branches.
                    if let Self::Condition(first) = left.as_ref() {
                        let value = leaf(first, mode);
                        if settled(mode, and, &value, right) {
                            value
                        } else if let Self::Condition(second) = right.as_ref() {
                            combine(and, value, leaf(second, mode))
                        } else {
                            pending.push(Frame::Combine(value, and));
                            node = right;
                            continue;
                        }
                    } else {
                        pending.push(Frame::Right(right, mode, and));
                        node = left;
                        continue;
                    }
                }
            };
            while let Some(frame) = pending.pop() {
                match frame {
                    Frame::Right(right, parent_mode, and) => {
                        if !settled(parent_mode, and, &value, right) {
                            pending.push(Frame::Combine(value, and));
                            mode = parent_mode;
                            node = right;
                            continue 'visit;
                        }
                    }
                    Frame::Combine(left, and) => value = combine(and, left, value),
                }
            }
            return value;
        }
    }
}
