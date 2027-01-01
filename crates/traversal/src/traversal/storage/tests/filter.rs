//! Filters, depth limits and the depth-first block order over a fixed tree.

use super::*;

/// Namespace over a fixed tree: `keep/{a,b/c}`, `drop/{x,y/z}`, `top`.
pub(super) struct TreeNamespace {
    lists: std::sync::Mutex<Vec<String>>,
}

impl TreeNamespace {
    pub(super) fn new() -> Self {
        Self {
            lists: std::sync::Mutex::new(Vec::new()),
        }
    }

    pub(super) fn listed(&self) -> Vec<String> {
        self.lists
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

#[async_trait]
impl Namespace for TreeNamespace {
    fn list(&self, request: ListRequest) -> ListingStream {
        let directory = request.path;
        self.lists
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(directory.as_str().to_owned());
        let entries = match directory.as_str() {
            "" => vec![
                descriptor("keep", EntryKind::Directory),
                descriptor("drop", EntryKind::Directory),
                descriptor("top", EntryKind::File),
            ],
            "keep" => vec![
                descriptor("keep/a", EntryKind::File),
                descriptor("keep/b", EntryKind::Directory),
            ],
            "keep/b" => vec![descriptor("keep/b/c", EntryKind::File)],
            "drop" => vec![
                descriptor("drop/x", EntryKind::File),
                descriptor("drop/y", EntryKind::Directory),
            ],
            "drop/y" => vec![descriptor("drop/y/z", EntryKind::File)],
            _ => Vec::new(),
        };
        super::entries(&directory, entries)
    }
}

/// Metadata role that counts calls and reports a fixed `modified`.
pub(super) struct CountingMetadata {
    calls: std::sync::atomic::AtomicUsize,
}

impl CountingMetadata {
    pub(super) fn new() -> Self {
        Self {
            calls: std::sync::atomic::AtomicUsize::new(0),
        }
    }
    fn calls(&self) -> usize {
        self.calls.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[async_trait]
impl Metadata for CountingMetadata {
    async fn observe(
        &self,
        _path: &StoragePath,
        plan: ObservationPlan,
    ) -> Result<MetadataObservations, StorageRoleFailure> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let timestamps = if plan.timestamps() == crate::model::ObservationMode::Omit {
            MetadataObservation::NotRequested
        } else {
            MetadataObservation::Value {
                value: TimestampMetadata {
                    accessed: None,
                    modified: Some(
                        crate::model::StorageTimestamp::new(
                            7_000_000_000,
                            crate::model::TimePrecision::Seconds,
                        )
                        .unwrap_or_else(|error| panic!("{error}")),
                    ),
                    created: None,
                },
                provenance: MetadataProvenance::AdditionalCall,
            }
        };
        MetadataObservations::new(
            MetadataObservation::NotRequested,
            MetadataObservation::NotRequested,
            MetadataObservation::NotRequested,
            MetadataObservation::NotRequested,
            timestamps,
        )
        .map_err(|_| {
            StorageRoleFailure::Entry(entry_failure(&StoragePath::root(), FailureClass::Protocol))
        })
    }

    async fn apply(
        &self,
        _path: &StoragePath,
        _mutation: MetadataMutation,
        _cancel: tokio_util::sync::CancellationToken,
    ) -> Result<(), StorageRoleFailure> {
        unreachable!("traversal never applies metadata")
    }
}

/// Filter that prunes everything under `drop`, hides `keep` itself but descends into it,
/// and stops filtering below `keep/b`.
#[derive(Debug)]
pub(super) struct PathFilter {
    pub(super) needs_modified: bool,
}

impl crate::traversal::TraversalFilter for PathFilter {
    fn required_metadata(&self) -> MetadataRequirements {
        if self.needs_modified {
            MetadataRequirements::NONE.with(MetadataFamily::Timestamps)
        } else {
            MetadataRequirements::NONE
        }
    }

    fn decide(
        &self,
        candidate: &crate::traversal::TraversalCandidate<'_>,
    ) -> crate::traversal::TraversalDecision {
        if self.needs_modified {
            assert!(
                candidate.modified.is_some(),
                "deferred filter must never see an absent modified timestamp"
            );
        }
        let path = candidate.path;
        if path.starts_with("drop") {
            return crate::traversal::TraversalDecision {
                emit: false,
                descend: false,
                filter_children: false,
            };
        }
        if path == "keep" {
            return crate::traversal::TraversalDecision {
                emit: false,
                descend: true,
                filter_children: true,
            };
        }
        if path == "keep/b" {
            return crate::traversal::TraversalDecision {
                emit: true,
                descend: true,
                filter_children: false,
            };
        }
        crate::traversal::TraversalDecision::unfiltered(candidate.kind)
    }
}

fn filtered_request(filter: PathFilter, max_depth: Option<usize>) -> TraversalRequest {
    let mut request = request(tokio_util::sync::CancellationToken::new());
    request.observation_plan =
        ObservationPlan::default().with_timestamps(if filter.needs_modified {
            ObservationMode::Required
        } else {
            ObservationMode::Omit
        });
    request.filter = Some(Arc::new(filter));
    request.max_depth = max_depth.and_then(NonZeroUsize::new);
    request
}

#[tokio::test]
async fn immediate_filter_prunes_without_observing_and_hides_directories() {
    let namespace = Arc::new(TreeNamespace::new());
    let metadata = Arc::new(CountingMetadata::new());
    let source = StorageTraversalSource::with_roles(
        Arc::clone(&namespace) as Arc<dyn Namespace>,
        Arc::clone(&metadata) as Arc<dyn Metadata>,
    );
    let request = filtered_request(
        PathFilter {
            needs_modified: false,
        },
        None,
    );
    let (paths, outcome) = collect(source.traverse(request)).await;
    assert_eq!(paths, ["top", "keep/a", "keep/b", "keep/b/c"]);
    let totals = crate::traversal::ScanTotals {
        // `top`, `keep`, `drop`; `keep/a`, `keep/b`; `keep/b/c`: `drop` is never listed.
        listed: 6,
        emitted: 4,
        // `keep` (hidden, descended) and `drop` (hidden, pruned).
        filtered: 2,
        pruned_dirs: 1,
        files: 3,
        directories: 1,
        bytes: 9,
        all_versions_bytes: 9,
        ..crate::traversal::ScanTotals::default()
    };
    assert_eq!(
        outcome,
        TraversalOutcome::Completed(TraversalCompletion::new(totals))
    );
    assert_eq!(
        namespace.listed(),
        ["", "keep", "keep/b"],
        "drop is never listed"
    );
    assert_eq!(
        metadata.calls(),
        0,
        "default plan needs no metadata round trip at all"
    );
}

#[tokio::test]
async fn deferred_filter_observes_first_and_still_lists_trailing_directories() {
    let namespace = Arc::new(TreeNamespace::new());
    let metadata = Arc::new(CountingMetadata::new());
    let source = StorageTraversalSource::with_roles(
        Arc::clone(&namespace) as Arc<dyn Namespace>,
        Arc::clone(&metadata) as Arc<dyn Metadata>,
    );
    let mut request = filtered_request(
        PathFilter {
            needs_modified: true,
        },
        None,
    );
    request.max_inflight_operations =
        NonZeroUsize::new(1).unwrap_or_else(|| unreachable!("constant is nonzero"));
    let (paths, _) = collect(source.traverse(request)).await;
    assert_eq!(paths, ["top", "keep/a", "keep/b", "keep/b/c"]);
    assert_eq!(namespace.listed(), ["", "keep", "keep/b"]);
    // root children (3) + keep children (2) are observed before deciding; `keep/b/c`
    // sits below an unfiltered directory and is observed for delivery.
    assert_eq!(metadata.calls(), 6);
    assert!(
        paths.iter().all(|path| !path.starts_with("drop")),
        "deferred decisions still prune"
    );
}

#[tokio::test]
async fn max_depth_lists_only_admitted_levels() {
    let namespace = Arc::new(TreeNamespace::new());
    let source = StorageTraversalSource::with_roles(
        Arc::clone(&namespace) as Arc<dyn Namespace>,
        Arc::new(CountingMetadata::new()),
    );
    let mut shallow = request(tokio_util::sync::CancellationToken::new());
    shallow.observation_plan = ObservationPlan::default();
    shallow.max_depth = NonZeroUsize::new(1);
    let (paths, _) = collect(source.traverse(shallow)).await;
    assert_eq!(paths, ["keep", "drop", "top"]);
    assert_eq!(namespace.listed(), [""]);

    let namespace = Arc::new(TreeNamespace::new());
    let source = StorageTraversalSource::with_roles(
        Arc::clone(&namespace) as Arc<dyn Namespace>,
        Arc::new(CountingMetadata::new()),
    );
    let mut two_levels = request(tokio_util::sync::CancellationToken::new());
    two_levels.observation_plan = ObservationPlan::default();
    two_levels.max_depth = NonZeroUsize::new(2);
    let (paths, _) = collect(source.traverse(two_levels)).await;
    assert_eq!(
        paths,
        [
            "keep", "drop", "top", "drop/x", "drop/y", "keep/a", "keep/b"
        ]
    );
    // The root is listed first; its two subdirectories may be listed in either order.
    let mut listed = namespace.listed();
    listed[1..].sort();
    assert_eq!(listed, ["", "drop", "keep"]);
}

#[tokio::test]
async fn inline_timestamps_replace_the_metadata_round_trip() {
    struct InlineNamespace;
    #[async_trait]
    impl Namespace for InlineNamespace {
        fn list(&self, request: ListRequest) -> ListingStream {
            let directory = request.path;
            if directory != StoragePath::root() {
                return entries(&directory, Vec::new());
            }
            let stamp = crate::model::StorageTimestamp::new(
                42_000_000_000,
                crate::model::TimePrecision::Seconds,
            )
            .unwrap_or_else(|error| panic!("{error}"));
            entries(
                &directory,
                vec![
                    descriptor("with", EntryKind::File).with_inline_timestamps(TimestampMetadata {
                        accessed: None,
                        modified: Some(stamp),
                        created: None,
                    }),
                    descriptor("without", EntryKind::File),
                ],
            )
        }
    }
    let mut traversal_completed = Vec::new();
    let metadata = Arc::new(CountingMetadata::new());
    let source = StorageTraversalSource::with_roles(
        Arc::new(InlineNamespace),
        Arc::clone(&metadata) as Arc<dyn Metadata>,
    );
    let mut session = source.traverse(request(tokio_util::sync::CancellationToken::new()));
    let mut modified = Vec::new();
    while let Some(item) = session.next_item(&mut traversal_completed).await {
        if crate::traversal::is_marker(&item) {
            continue;
        }
        let TraversalItem::Entry(entry) = item else {
            panic!("unexpected entry failure")
        };
        modified.push(
            entry
                .modified()
                .map(crate::model::StorageTimestamp::unix_nanos),
        );
    }
    assert_eq!(modified, [Some(42_000_000_000), Some(7_000_000_000)]);
    assert_eq!(
        metadata.calls(),
        1,
        "only the entry without inline timestamps consults the role"
    );
}

/// Metadata that fails for one named path and reports a fixed timestamp for every other.
struct FailingAt {
    path: &'static str,
    inner: CountingMetadata,
}

#[async_trait]
impl Metadata for FailingAt {
    async fn observe(
        &self,
        observed: &StoragePath,
        plan: ObservationPlan,
    ) -> Result<MetadataObservations, StorageRoleFailure> {
        if observed.as_str() == self.path {
            return Err(StorageRoleFailure::Entry(entry_failure(
                observed,
                FailureClass::PermissionDenied,
            )));
        }
        self.inner.observe(observed, plan).await
    }

    async fn apply(
        &self,
        _path: &StoragePath,
        _mutation: MetadataMutation,
        _cancel: tokio_util::sync::CancellationToken,
    ) -> Result<(), StorageRoleFailure> {
        unreachable!("traversal never applies metadata")
    }
}

/// Records every candidate path the filter is shown, and admits everything.
#[derive(Debug)]
pub(super) struct RecordingFilter {
    needs_modified: bool,
    seen: std::sync::Mutex<Vec<String>>,
}

impl RecordingFilter {
    pub(super) fn new(needs_modified: bool) -> Self {
        Self {
            needs_modified,
            seen: std::sync::Mutex::new(Vec::new()),
        }
    }

    fn seen(&self) -> Vec<String> {
        self.seen
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

impl crate::traversal::TraversalFilter for RecordingFilter {
    fn required_metadata(&self) -> MetadataRequirements {
        if self.needs_modified {
            MetadataRequirements::NONE.with(MetadataFamily::Timestamps)
        } else {
            MetadataRequirements::NONE
        }
    }

    fn decide(
        &self,
        candidate: &crate::traversal::TraversalCandidate<'_>,
    ) -> crate::traversal::TraversalDecision {
        self.seen
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(candidate.path.to_owned());
        // Keep filtering below directories so every descendant is shown to the filter.
        crate::traversal::TraversalDecision {
            emit: true,
            descend: candidate.kind == EntryKind::Directory,
            filter_children: true,
        }
    }
}

#[tokio::test]
async fn a_deferred_observation_failure_still_lists_the_directory() {
    // Without this, a transient stat failure on one directory would silently drop every
    // descendant while the session still reported Completed.
    let namespace = Arc::new(TreeNamespace::new());
    let source = StorageTraversalSource::with_roles(
        Arc::clone(&namespace) as Arc<dyn Namespace>,
        Arc::new(FailingAt {
            path: "keep",
            inner: CountingMetadata::new(),
        }),
    );
    let request = filtered_request(
        PathFilter {
            needs_modified: true,
        },
        None,
    );
    let (items, outcome) = super::events::drain(source.traverse(request)).await;
    // An entry failure is not terminal, and every block still balances.
    super::events::assert_well_formed(&items, &outcome);
    let mut emitted = Vec::new();
    let mut failed = Vec::new();
    for item in &items {
        match item {
            TraversalItem::ConsumerEntry(_) | TraversalItem::SubtreeReady(_) => {
                panic!("ordinary scan emitted consumer work")
            }
            TraversalItem::Entry(entry) => emitted.push(entry.path().as_str().to_owned()),
            TraversalItem::Failure(failure) => failed.push((failure.scope, failure.path.as_str())),
            TraversalItem::DirectoryListed(_)
            | TraversalItem::DirectoryStatistics(_)
            | TraversalItem::Resumed(_)
            | TraversalItem::Checkpoint(_)
            | TraversalItem::ObservationFailure(_) => {}
        }
    }
    // The directory's own observation failed: that is its failure as a child, not its listing's.
    assert_eq!(failed, [(crate::traversal::FailureScope::Child, "keep")]);
    assert!(
        emitted.contains(&"keep/a".to_owned()) && emitted.contains(&"keep/b/c".to_owned()),
        "the subtree below the failed directory is still enumerated: {emitted:?}"
    );
    let TraversalOutcome::Completed(completion) = outcome else {
        panic!("{outcome:?}")
    };
    let totals = completion.totals;
    // `keep` counts as failed, not as filtered and not as pruned, although it was never decided;
    // `drop` is the one filtered and pruned child.
    assert_eq!(
        (
            totals.listed,
            totals.emitted,
            totals.filtered,
            totals.failed_children
        ),
        (6, 4, 1, 1)
    );
    assert_eq!((totals.pruned_dirs, totals.listing_failures), (1, 0));
}

#[tokio::test]
async fn candidate_paths_are_relative_to_the_traversal_root() {
    for needs_modified in [false, true] {
        let filter = Arc::new(RecordingFilter::new(needs_modified));
        let source = StorageTraversalSource::with_roles(
            Arc::new(TreeNamespace::new()),
            Arc::new(CountingMetadata::new()),
        );
        let mut request = request(tokio_util::sync::CancellationToken::new());
        request.root = path("keep");
        request.filter = Some(Arc::clone(&filter) as Arc<dyn crate::traversal::TraversalFilter>);
        let (paths, _) = collect(source.traverse(request)).await;
        // Emitted entries keep their backend-relative path ...
        assert_eq!(paths, ["keep/a", "keep/b", "keep/b/c"]);
        // ... while the filter sees them relative to the traversal root, like the legacy walkers.
        let mut seen = filter.seen();
        seen.sort();
        assert_eq!(seen, ["a", "b", "b/c"], "needs_modified={needs_modified}");
    }
}

/// Output is depth-first by blocks: one directory's children together, in listing order, then
/// each descended subdirectory's block in turn, by name (`drop` before `keep`, although `keep`
/// was listed first).
#[tokio::test]
async fn output_is_depth_first_in_listing_order_blocks() {
    let namespace = Arc::new(TreeNamespace::new());
    let source = StorageTraversalSource::with_roles(
        Arc::clone(&namespace) as Arc<dyn Namespace>,
        Arc::new(CountingMetadata::new()),
    );
    let mut request = request(tokio_util::sync::CancellationToken::new());
    request.observation_plan = ObservationPlan::default();
    let (paths, _) = collect(source.traverse(request)).await;
    assert_eq!(
        paths,
        [
            "keep", "drop", "top", "drop/x", "drop/y", "drop/y/z", "keep/a", "keep/b", "keep/b/c"
        ]
    );
}

#[tokio::test]
async fn missing_mtime_keeps_the_directory_and_checks_each_descendant()
-> Result<(), Box<dyn std::error::Error>> {
    use crate::traversal::TraversalOrder;
    for order in [TraversalOrder::Blocks, TraversalOrder::Unordered] {
        let metadata = Arc::new(CountingMetadata::new());
        let source =
            StorageTraversalSource::with_roles(Arc::new(TreeNamespace::new()), metadata.clone());
        let filter = crate::DslTraversalFilter::parse(
            None,
            Some(r#"(path == "keep/**" and modified < 7d) or name == "c""#),
        )?;
        let request = TraversalRequest::new(StoragePath::root())
            .order(order)
            .filter(Arc::new(filter))
            .observation_plan(
                ObservationPlan::default().with_timestamps(ObservationMode::InlineOnly),
            );
        let (mut paths, outcome) = collect(source.traverse(request)).await;
        paths.sort();
        assert_eq!(
            paths,
            [
                "drop", "drop/x", "drop/y", "drop/y/z", "keep", "keep/a", "keep/b", "top"
            ],
            "{order:?}"
        );
        let TraversalOutcome::Completed(done) = outcome else {
            panic!("incomplete traversal")
        };
        assert_eq!((done.totals.filtered, done.totals.pruned_dirs), (1, 0));
        assert_eq!(metadata.calls(), 0);
    }
    Ok(())
}

#[tokio::test]
async fn filter_rechecks_ancestor_date_after_parent_observation_failure() {
    use crate::traversal::TraversalOrder;

    struct DatedTree;
    #[async_trait]
    impl Namespace for DatedTree {
        fn list(&self, request: ListRequest) -> ListingStream {
            let rows = match request.path.as_str() {
                "" => vec![
                    descriptor("20240501", EntryKind::Directory),
                    descriptor("allowed", EntryKind::File),
                ],
                "20240501" => vec![descriptor("20240501/plain", EntryKind::File)],
                _ => Vec::new(),
            };
            entries(&request.path, rows)
        }
    }
    for order in [TraversalOrder::Blocks, TraversalOrder::Unordered] {
        let source = StorageTraversalSource::with_roles(
            Arc::new(DatedTree),
            Arc::new(FailingAt {
                path: "20240501",
                inner: CountingMetadata::new(),
            }),
        );
        let filter = crate::DslTraversalFilter::parse(
            Some("dir_date <= 20240301 and modified < '2024-01-01'"),
            None,
        )
        .unwrap_or_else(|error| panic!("{error}"));
        let scan = request(tokio_util::sync::CancellationToken::new())
            .order(order)
            .filter(Arc::new(filter));
        let (items, outcome) = super::events::drain(source.traverse(scan)).await;
        let emitted = items
            .iter()
            .filter_map(|item| match item {
                TraversalItem::Entry(entry) => Some(entry.path().as_str()),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(emitted, ["allowed"], "{order:?}");
        let TraversalOutcome::Completed(completion) = outcome else {
            panic!("{outcome:?}")
        };
        let totals = completion.totals;
        assert!(totals.is_balanced());
        assert_eq!(
            (totals.listed, totals.failed_children, totals.filtered),
            (3, 1, 1)
        );
    }
}

#[tokio::test]
async fn filter_date_exclusions_survive_failed_observations_and_resume()
-> Result<(), Box<dyn std::error::Error>> {
    use super::resume::{assert_no_loss, checkpoints, entry_paths, every_chance};
    use crate::traversal::TraversalOrder;

    struct Dated;
    #[async_trait]
    impl Namespace for Dated {
        fn list(&self, request: ListRequest) -> ListingStream {
            let rows = match request.path.as_str() {
                "" => vec![
                    descriptor("20240101", EntryKind::Directory),
                    descriptor("20240601", EntryKind::Directory),
                ],
                "20240101" => vec![descriptor("20240101/20240501", EntryKind::Directory)],
                _ => Vec::new(),
            };
            entries(&request.path, rows)
        }
    }
    for (rule, prune) in [
        (
            "(path == '/' and dir_date <= 20240301) or modified < 7d",
            true,
        ),
        (
            "(dir_date <= 20240301 and path == '/') or modified < 7d",
            true,
        ),
        (
            "(path != 'keep/**/x' and dir_date <= 20240301) or modified < 7d",
            true,
        ),
        (
            "name == '20240101' or dir_date <= 20240301 or modified < 7d",
            true,
        ),
        (
            "modified < 7d or dir_date <= 20240301 or name == '20240101'",
            true,
        ),
        (
            "(name == '20240101' and dir_date <= 20240301) or modified < 7d",
            false,
        ),
    ] {
        let filter = Arc::new(
            crate::DslTraversalFilter::parse(None, Some(rule))?.with_time_anchor(1_800_000_010),
        );
        for order in [TraversalOrder::Blocks, TraversalOrder::Unordered] {
            let make = || {
                request(tokio_util::sync::CancellationToken::new())
                    .order(order)
                    .filter(filter.clone())
            };
            for fail in [false, true] {
                let source = StorageTraversalSource::with_roles(
                    Arc::new(Dated),
                    Arc::new(FailingAt {
                        path: if fail { "20240101" } else { "absent" },
                        inner: CountingMetadata::new(),
                    }),
                );
                let (items, outcome) =
                    super::events::drain(source.traverse(make().resumable(every_chance()))).await;
                let mut paths = entry_paths(&items);
                paths.sort();
                let mut expected = vec!["20240601".to_owned()];
                if !prune {
                    expected.insert(0, "20240101/20240501".to_owned());
                }
                assert_eq!(paths, expected, "{rule} {order:?} fail={fail}");
                let TraversalOutcome::Completed(done) = outcome else {
                    panic!("{outcome:?}")
                };
                assert!(done.totals.is_balanced());
                crate::filter_traversal::assert_session_paths(&paths, done.totals.emitted);
                assert_eq!(done.totals.failed_children, u64::from(fail));
                assert_eq!(done.totals.pruned_dirs, u64::from(prune));
                assert_eq!(items.iter().any(|item| matches!(item, TraversalItem::Failure(f) if f.path.as_str() == "20240101")),fail);
                let saved = checkpoints(&items);
                assert_ne!(saved.len(), 0, "{rule} {order:?} fail={fail}");
                let full = expected.into_iter().collect();
                for (index, checkpoint) in saved {
                    let (suffix, resumed) =
                        super::events::drain(source.traverse(make().resume_from(checkpoint))).await;
                    let TraversalOutcome::Completed(completion) = resumed else {
                        panic!("{resumed:?}")
                    };
                    assert!(completion.totals.is_balanced());
                    let mut tail = entry_paths(&suffix);
                    tail.sort();
                    crate::filter_traversal::assert_session_paths(&tail, completion.totals.emitted);
                    assert_no_loss(&entry_paths(&items[..index]), &tail, &full, rule);
                }
            }
        }
    }
    Ok(())
}
