## Summary

Describe the user-visible or protocol-visible outcome.

## Tracking

- Issue:
- Spec:
- Design:
- Test plan:

## Change classification

- [ ] Bug fix
- [ ] Feature
- [ ] Refactor with no behavior change
- [ ] Performance
- [ ] Protocol
- [ ] Breaking change
- [ ] Cross-repository change

Affected repositories:

- [ ] nfs-rs
- [ ] data-mover-rs
- [ ] terrasync-rs

## Compatibility

Describe public API, wire protocol, configuration, checkpoint, and mixed-version impact.

## Verification

- [ ] `cargo fmt --all -- --check`
- [ ] `cargo clippy --all-targets -- -D warnings`
- [ ] Unit/contract tests
- [ ] Lab integration tests, when applicable
- [ ] Performance evidence, when applicable

Link the relevant regression tests and summarize the evidence.

- Which entry points share the contract? Include the merge base, the starting revision of this review round, and the revision reviewed after fixes.
- What failed before the fix? Give independent expected paths, bytes or failure outcomes, including resume and side effects where applicable.
- Which old checkpoints and callers are affected? Identify untested paths and distinguish simulated from live storage.

Include commands and CI links. Follow the review guide in `docs/architecture-review.md`.

## Rollout and rollback

Describe safe rollout, observability, and rollback.
