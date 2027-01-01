//! Bounded streams of immutable storage observations.

use std::fmt;
use std::num::NonZeroUsize;
use std::sync::Arc;

use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use crate::model::{
    BackendSessionFailure, EntryKind, EntryOperationFailure, MetadataObservations,
    MetadataRequirements, ObservationPlan, StoragePath, StorageTimestamp, TimestampFields,
};

mod channel;
mod checkpoint;
mod configuration;
mod consumer;
mod counts;
mod events;
pub mod pairing;
mod statistics;
mod storage;
pub use checkpoint::{Resumable, ResumeRefusal};
pub use configuration::TraversalConfigurationError;
pub use counts::{BlockCounts, ScanTotals};
pub use events::{
    Checkpoint, DirectoryListed, FailureScope, ListingOutcome, ObservationFailure, ScanFailure,
    TraversalItem, TraversalResume,
};
pub use statistics::{DirectoryStatistics, EntryKindCounts};
pub use storage::StorageTraversalSource;
#[cfg(test)]
mod cifs_tests;
#[cfg(test)]
mod hdfs_tests;
#[cfg(test)]
mod local_resume_tests;
#[cfg(test)]
mod local_tests;
#[cfg(test)]
mod local_unordered_tests;
#[cfg(test)]
mod nfs_tests;
#[cfg(test)]
mod s3_directory_object_tests;
#[cfg(test)]
mod s3_history_tests;
#[cfg(test)]
mod s3_segment_tests;
#[cfg(test)]
mod s3_tests;

/// How a traversal orders what it delivers (P7 §3).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub enum TraversalOrder {
    /// No order beyond one guarantee: **a directory's entry precedes every entry below it.** The
    /// fastest way to see every entry, and the default (P7 Q1): directories are listed by
    /// `min(max_inflight_operations, 64)` workers at once (fewer where an open listing holds a
    /// server resource: CIFS, 8), each depth first, and each page is delivered as it is listed,
    /// so entries of different directories interleave.
    ///
    /// Within one directory, its items keep the backend's listing order, the ones it could not
    /// describe ahead of the others of the same page, and its [`FailureScope::Listing`] failure,
    /// if its listing stopped, comes after the children it delivered. The segments of one key's
    /// history (P7 Q8) come together and in order.
    ///
    /// There are no [`TraversalItem::DirectoryListed`] events and no per-directory counts: a
    /// listing that stopped is its [`FailureScope::Listing`] failure, and what the traversal
    /// counted is in [`TraversalCompletion::totals`]. Completeness is the session's
    /// [`TraversalOutcome::Completed`] and the failures delivered (the deletion-safety rules on
    /// [`ScanFailure`]).
    ///
    /// Which directories are listed, and what is emitted, counted, pruned and truncated, is
    /// exactly what [`Self::Blocks`] would list, emit and count for the same tree.
    #[default]
    Unordered,
    /// Depth-first by *blocks*. A block is every direct child of one listed directory, delivered
    /// contiguously **in the order the backend listed them** — not sorted — followed by the
    /// directory's [`TraversalItem::DirectoryListed`] (an empty directory has one too). Once a
    /// block is closed, the directory's subdirectories are descended into in the **raw UTF-8 byte
    /// order of their names**, each contributing its own block, recursively.
    ///
    /// What this makes deterministic is the order *directories* are visited in: the same on
    /// every backend, so two traversals of the same tree on two backends advance directory by
    /// directory in step, and how far one can drift ahead of the other is bounded. Within a block
    /// the order is the backend's own and may differ between backends and between runs; a
    /// consumer comparing two sides matches one directory's children by name (a hash map of one
    /// block), and concludes that a child is missing on one side only once **both** sides have
    /// delivered that directory's `DirectoryListed`.
    ///
    /// Blocks never interleave: every child of a directory precedes every grandchild. So `a` (a
    /// directory holding `a/x`) and `a.txt` both arrive before `a/x`; the order is not a
    /// depth-first preorder over paths, and a consumer keys by `(parent directory, name)`, never
    /// by comparing whole paths.
    ///
    /// The descent order is over raw UTF-8 bytes and is **no server's collation**: a
    /// case-insensitive share would sort `README` next to `readme`, this does not (`B` < `a`).
    /// On S3 a name can repeat within one directory — an object `a` and the prefix `a/` are both
    /// the child `a` — which only the prefix is descended into.
    ///
    /// A block is read a page at a time: its first entries are delivered once its first page is
    /// listed, and what the traversal holds of one directory is a few pages, however large the
    /// directory. Only the subdirectories still to descend into are remembered whole (one slot
    /// each), because the descent is sorted once the listing has ended.
    Blocks,
}

/// Facts known about one directory child when the traversal decides whether to emit it,
/// descend into it, and keep filtering below it.
#[derive(Clone, Copy, Debug)]
pub struct TraversalCandidate<'a> {
    /// Path relative to the **traversal root**, slash-separated and without a leading slash.
    ///
    /// This is the frame of reference the legacy walkers used, so an expression written against
    /// a scan root keeps matching. It is deliberately not the backend-relative path that the
    /// emitted [`ObservedEntry`](crate::model::ObservedEntry) carries.
    pub path: &'a str,
    /// Final path component.
    pub name: &'a str,
    pub kind: EntryKind,
    pub size: Option<u64>,
    /// Declare `Modified` in [`TraversalFilter::required_timestamp_fields`] when reading
    /// this value. Even a completed timestamp observation can have no modification time.
    pub modified: Option<StorageTimestamp>,
    /// Completed observations available to this decision. Declare each timestamp read here
    /// in [`TraversalFilter::required_timestamp_fields`], which implies the `Timestamps` family.
    /// Declare other families in [`TraversalFilter::required_metadata`]. Undeclared families
    /// may not yet be observed.
    pub metadata: &'a MetadataObservations,
}

/// Per-entry traversal decision. The three components are independent:
///
/// | field | meaning |
/// |---|---|
/// | `emit` | deliver this entry as a [`TraversalItem::Entry`] |
/// | `descend` | list this directory's children (ignored for non-directories) |
/// | `filter_children` | keep consulting the filter below this directory; `false` admits the whole subtree unfiltered |
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TraversalDecision {
    pub emit: bool,
    pub descend: bool,
    pub filter_children: bool,
}

impl TraversalDecision {
    /// The decision for an entry that is not subject to filtering.
    #[must_use]
    pub const fn unfiltered(kind: EntryKind) -> Self {
        Self {
            emit: true,
            descend: matches!(kind, EntryKind::Directory),
            filter_children: false,
        }
    }
}

/// Caller-supplied admission and pruning policy consulted for every enumerated child.
///
/// The trait keeps the traversal independent of any concrete expression language; the
/// crate's DSL adapter lives outside this module.
pub trait TraversalFilter: fmt::Debug + Send + Sync {
    /// Metadata families read by [`Self::decide`]. Individual timestamp dependencies declared
    /// by [`Self::required_timestamp_fields`] imply the `Timestamps` family even when omitted
    /// here. Every dependency must be enabled in the caller's
    /// observation plan. This declaration never changes that plan or authorizes extra I/O.
    /// Decisions wait until dependencies have settled, including unsupported, failed and
    /// not-applicable results; a settled dependency does not guarantee a value is present.
    fn required_metadata(&self) -> MetadataRequirements;

    /// Individual timestamp fields read by [`Self::decide`]. A traversal checks these against
    /// the backend's [`crate::model::MetadataCapabilities`] before the first listing and
    /// refuses the traversal when a field is not `Supported`. See [`TraversalConfigurationError`]
    /// for checks during recovery. Any field implies a dependency on the
    /// timestamps family and participates in the resume fingerprint. Return a stable set for
    /// the lifetime of this filter, including `Modified` for [`TraversalCandidate::modified`].
    /// The default is [`TimestampFields::NONE`] for filters that read no timestamps.
    /// Wrappers must forward the dependencies of every filter they compose.
    fn required_timestamp_fields(&self) -> TimestampFields {
        TimestampFields::NONE
    }

    /// Decides one candidate. May be called in any order, concurrently from several tasks (each
    /// listing decides its own children as it arrives), before the entry is admitted, and for
    /// entries that are never delivered if the traversal ends early; implementations must not
    /// depend on call order or keep state between calls that affects decisions.
    fn decide(&self, candidate: &TraversalCandidate<'_>) -> TraversalDecision;

    /// A stable key of everything that affects [`Self::decide`], or `None` (the default) when the
    /// filter has none. A resumable traversal (P7 §9) binds its checkpoints to it: a traversal
    /// with a filter that returns `None` can neither checkpoint nor resume
    /// ([`ResumeRefusal::FilterNotResumable`]), because a checkpoint taken under one filter must
    /// not be resumed under another. Two filters with the same key must decide alike.
    fn resume_key(&self) -> Option<Vec<u8>> {
        None
    }
}

/// 已知非空尾斜杠文件的输出元数据范围；零字节及未知大小仍遵循原观察计划。
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum DirectoryObjectMetadata {
    /// 保留调用方选择的全部输出观察。
    #[default]
    Requested,
    /// 只获取过滤依赖，不为即将跳过的对象读取其他输出属性。
    FilterOnly,
}

/// A bounded traversal request, built with [`TraversalRequest::new`] and its setters:
///
/// ```
/// # use std::num::NonZeroUsize;
/// # use data_mover_model::StoragePath;
/// # use data_mover_traversal::{TraversalOrder, TraversalRequest};
/// let request = TraversalRequest::new(StoragePath::root())
///     .order(TraversalOrder::Blocks)
///     .max_depth(NonZeroUsize::new(3))
///     .max_inflight_operations(NonZeroUsize::MIN.saturating_add(63));
/// assert_eq!(request.max_inflight_operations.get(), 64);
/// ```
///
/// The fields stay readable; new ones arrive with defaults, so a request is never spelled as a
/// struct literal outside this crate (`non_exhaustive`).
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct TraversalRequest {
    /// Whether an unrepresentable object at the traversal root is reported.
    pub report_root_directory_object: bool,
    /// 交付逐页目录绝对统计；普通遍历默认关闭。
    pub directory_statistics: bool,
    pub root: StoragePath,
    pub order: TraversalOrder,
    pub max_inflight_operations: NonZeroUsize,
    /// Logical byte reservations for actor-owned directory state, first raw snapshots,
    /// paths/hints, acquired pages and additional observation results, including root/hidden
    /// topology. Payload credit follows ownership and is released on transfer or drop.
    /// `None` preserves ordinary scanning. This is not allocator, total RSS or backend-buffer
    /// accounting: opaque stream state/read-ahead and a newly returned oversized value can
    /// exist before it is measured and rejected. See `docs/design/consumer-completed-traversal.md`.
    pub consumer_completion_budget: Option<NonZeroUsize>,
    /// Maximum unacknowledged consumer phases, and maximum simultaneously active directory
    /// branches in a controlled traversal. Each branch may include multiple ancestor directories,
    /// which are separately limited by the directory byte budget. Defaults to 64.
    pub consumer_max_inflight: NonZeroUsize,
    /// Observations requested by the caller. A filter dependency must be enabled here;
    /// `InlineOnly` uses listed information without additional metadata I/O.
    pub observation_plan: ObservationPlan,
    /// Observe additional metadata only for each key's latest version; history identities and
    /// ordering are still delivered unchanged. Delete markers never trigger metadata requests.
    pub latest_metadata_only: bool,
    /// 已知非空尾斜杠文件的输出元数据策略，始终保留条目和过滤依赖。
    pub directory_object_metadata: DirectoryObjectMetadata,
    pub cancel: CancellationToken,
    /// Optional admission / pruning policy. `None` admits every entry and descends into every
    /// directory.
    pub filter: Option<Arc<dyn TraversalFilter>>,
    /// Maximum depth to enumerate. Children of `root` are depth 1; a directory at depth `d`
    /// is listed only when `d < max_depth`. `None` means unlimited.
    pub max_depth: Option<NonZeroUsize>,
    /// Whether the traversal emits [`TraversalItem::Checkpoint`]s (P7 §9). Off by default.
    pub resumable: Resumable,
    /// Where to resume from: a checkpoint a traversal of the same request emitted. `None` scans
    /// from the start.
    pub resume_from: Option<Checkpoint>,
}

/// Re-expresses a backend-relative path in the traversal root's frame of reference.
///
/// A leading `./` is stripped, so a `path` expression written against the scan root matches
/// however the path was spelled.
///
/// The root only matches on a component boundary. A raw string prefix would rewrite a sibling
/// that merely starts with the root's spelling — `keeper/a` under root `keep` would become
/// `er/a` — which silently corrupts both the emitted path and anything matched against it.
///
/// A listing spells every child as its directory's path verbatim, a `/` and the child's name
/// (P7 C1), so a path below a root spelled `./x` or `x/` starts with that very spelling; it is
/// stripped as it is before any `./` normalisation is tried.
pub(crate) fn relative_to<'a>(root: &StoragePath, path: &'a StoragePath) -> &'a str {
    let root = root.as_str();
    let value = path.as_str().strip_prefix("./").unwrap_or(path.as_str());
    if root.is_empty() {
        return value;
    }
    below(root, path.as_str())
        .or_else(|| below(root, value))
        .unwrap_or(value)
}

/// Whether `path` is `root` itself or lies below it on a component boundary, spelled as a listing
/// of `root` spells it.
pub(crate) fn within(root: &StoragePath, path: &StoragePath) -> bool {
    root.as_str().is_empty() || below(root.as_str(), path.as_str()).is_some()
}

/// What follows `root` in `value`, when `value` is `root` itself or lies below it on a component
/// boundary.
fn below<'a>(root: &str, value: &'a str) -> Option<&'a str> {
    let rest = value.strip_prefix(root)?;
    (root.ends_with('/') || rest.is_empty() || rest.starts_with('/'))
        .then(|| rest.trim_start_matches('/'))
}

#[cfg(test)]
mod relative_tests {
    use super::{StoragePath, relative_to};

    fn path(value: &str) -> StoragePath {
        StoragePath::new(value).unwrap_or_else(|error| panic!("{error}"))
    }

    #[test]
    fn candidate_paths_are_normalised_against_the_traversal_root() {
        assert_eq!(relative_to(&StoragePath::root(), &path("a/b")), "a/b");
        assert_eq!(relative_to(&StoragePath::root(), &path("./a/b")), "a/b");
        assert_eq!(relative_to(&path("keep"), &path("keep/a/b")), "a/b");
        assert_eq!(relative_to(&path("keep"), &path("./keep/a/b")), "a/b");
        // A path outside the root keeps its own spelling rather than being silently truncated.
        assert_eq!(relative_to(&path("keep"), &path("other/a")), "other/a");
    }

    /// Children spelled from the root verbatim (P7 C1): `./`, `./x` and `x/` roots.
    #[test]
    fn a_root_spelled_verbatim_in_its_children_is_stripped_as_spelled() {
        assert_eq!(relative_to(&path("./"), &path(".//a/b")), "a/b");
        assert_eq!(relative_to(&path("./x"), &path("./x/a")), "a");
        assert_eq!(relative_to(&path("x/"), &path("x//a")), "a");
        assert_eq!(relative_to(&path("x/"), &path("x/a")), "a");
        assert_eq!(relative_to(&path("./x"), &path("./x")), "");
    }

    #[test]
    fn a_sibling_sharing_the_roots_spelling_is_not_rewritten() {
        // `keeper` merely starts with `keep`; it is not inside it. A raw string prefix would
        // have turned this into `er/a`, corrupting the emitted path and every expression
        // matched against it.
        assert_eq!(relative_to(&path("keep"), &path("keeper/a")), "keeper/a");
        assert_eq!(relative_to(&path("keep"), &path("keeper")), "keeper");
        assert_eq!(relative_to(&path("a/b"), &path("a/bc/d")), "a/bc/d");
        // The root itself rebases to the empty path, which is the traversal root's own name.
        assert_eq!(relative_to(&path("keep"), &path("keep")), "");
        // A deeper match still rebases normally.
        assert_eq!(relative_to(&path("a/b"), &path("a/b/c")), "c");
    }
}

/// Operations in flight when the caller does not choose.
const DEFAULT_MAX_INFLIGHT: NonZeroUsize = NonZeroUsize::MIN.saturating_add(63);
/// Output items buffered ahead of a traversal's consumer.
const DEFAULT_MAX_BUFFERED_ITEMS: NonZeroUsize = NonZeroUsize::MIN.saturating_add(1023);

impl TraversalRequest {
    /// A traversal of `root` with every other setting at its default: [`TraversalOrder`]'s
    /// default order, 64 operations in flight, the default observation plan,
    /// a fresh cancellation token, no filter, no depth limit, no checkpoints, from the start.
    ///
    /// On a bucket that was versioned when it was connected, every key is one entry with its whole
    /// history ([`ObservedEntry::history`](crate::model::ObservedEntry::history), P7 §10) — keys
    /// deleted now included — and a history longer than
    /// [`MAX_HISTORY_RECORDS`](crate::model::MAX_HISTORY_RECORDS) comes in several entries of the
    /// same key, its segments, in order and together; there is nothing to choose.
    ///
    /// A zero-byte marker (`dir/`), including a history whose object versions are all zero,
    /// is represented by Directory `dir`, retaining its history. Any nonzero version makes
    /// the whole key a File `dir/`. Only actual descendants add a separate Directory for it.
    /// The root itself is not emitted; list its parent to include its own object. Content or
    /// history at that unrepresentable root key is reported as `Unsupported` by default.
    #[must_use]
    pub fn new(root: StoragePath) -> Self {
        Self {
            report_root_directory_object: true,
            directory_statistics: false,
            root,
            order: TraversalOrder::default(),
            max_inflight_operations: DEFAULT_MAX_INFLIGHT,
            consumer_completion_budget: None,
            consumer_max_inflight: DEFAULT_MAX_INFLIGHT,
            observation_plan: ObservationPlan::default(),
            latest_metadata_only: false,
            directory_object_metadata: DirectoryObjectMetadata::Requested,
            cancel: CancellationToken::new(),
            filter: None,
            max_depth: None,
            resumable: Resumable::Off,
            resume_from: None,
        }
    }

    /// Controls diagnostics for the root's own object, which is never a child of itself.
    ///
    /// Keep enabled for an independent scan. A per-directory inventory whose parent already
    /// accounts for that object can disable it to inspect only the directory's children.
    #[must_use]
    pub const fn report_root_directory_object(mut self, enabled: bool) -> Self {
        self.report_root_directory_object = enabled;
        self
    }

    pub(crate) const fn root_object_diagnostics_at(&self, child_depth: usize) -> bool {
        self.report_root_directory_object && child_depth == 1
    }

    /// 是否交付额外的目录统计快照，不改变列举、过滤或后端请求。
    #[must_use]
    pub const fn directory_statistics(mut self, enabled: bool) -> Self {
        self.directory_statistics = enabled;
        self
    }

    /// The order entries are delivered in.
    #[must_use]
    pub const fn order(mut self, order: TraversalOrder) -> Self {
        self.order = order;
        self
    }

    /// Ordinary Unordered: directories listed at once (at most 64 and the namespace's
    /// parked-listing limit), and additional metadata observations at once. Blocks: admitted
    /// entries not yet delivered, and listings read ahead (at most 64).
    /// With consumer completion enabled this limits additional metadata observations (at most
    /// 64), not resident ancestor listings: their count follows the completion-byte budget and
    /// the namespace's real parked-listing limit. Backend listing read-ahead is independent,
    /// so this does not cap all backend I/O in consumer mode.
    #[must_use]
    pub const fn max_inflight_operations(mut self, limit: NonZeroUsize) -> Self {
        self.max_inflight_operations = limit;
        self
    }

    /// What is observed of each entry beyond what its listing carried.
    #[must_use]
    pub const fn observation_plan(mut self, plan: ObservationPlan) -> Self {
        self.observation_plan = plan;
        self
    }

    #[must_use]
    pub const fn latest_metadata_only(mut self, latest_only: bool) -> Self {
        self.latest_metadata_only = latest_only;
        self
    }

    /// 调用方已确定不迁移这些对象时，省略与过滤无关的元数据读取；不剪枝子项。
    #[must_use]
    pub const fn directory_object_metadata(mut self, enabled: bool) -> Self {
        self.directory_object_metadata = if enabled {
            DirectoryObjectMetadata::Requested
        } else {
            DirectoryObjectMetadata::FilterOnly
        };
        self
    }

    /// The token that cancels the traversal.
    #[must_use]
    pub fn cancel(mut self, cancel: CancellationToken) -> Self {
        self.cancel = cancel;
        self
    }

    /// The admission and pruning policy; see [`TraversalFilter`].
    #[must_use]
    pub fn filter(mut self, filter: Arc<dyn TraversalFilter>) -> Self {
        self.filter = Some(filter);
        self
    }

    /// The deepest level listed (the root's children are depth 1); `None` is unlimited.
    #[must_use]
    pub const fn max_depth(mut self, max_depth: Option<NonZeroUsize>) -> Self {
        self.max_depth = max_depth;
        self
    }

    /// Whether the traversal emits checkpoints; see [`Resumable`].
    #[must_use]
    pub const fn resumable(mut self, resumable: Resumable) -> Self {
        self.resumable = resumable;
        self
    }

    /// Resumes from `checkpoint`, which a traversal of the same storage, root, order, filter and
    /// depth limit emitted, with compatible backend listing semantics; anything else is refused before any I/O
    /// ([`TraversalTerminalFailure::Resume`]). What was delivered after the checkpoint may be
    /// delivered again; nothing that was not delivered before it is skipped (P7 §9.2) — the tree
    /// changing between the two runs aside, as it may during one.
    #[must_use]
    pub fn resume_from(mut self, checkpoint: Checkpoint) -> Self {
        self.resume_from = Some(checkpoint);
        self
    }

    /// Whether a directory at `depth` (direct children of the traversal root are 1) may be
    /// listed under `max_depth`.
    #[must_use]
    pub fn admits_depth(&self, depth: usize) -> bool {
        self.max_depth.is_none_or(|limit| depth < limit.get())
    }
}

/// Positive evidence that enumeration reached its normal terminal boundary, with what it
/// counted.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct TraversalCompletion {
    pub totals: ScanTotals,
}

impl TraversalCompletion {
    /// Completion evidence carrying `totals`.
    #[must_use]
    pub const fn new(totals: ScanTotals) -> Self {
        Self { totals }
    }
}

/// Whether an item is a directory event or a checkpoint rather than an entry or a failure.
/// Tests about entry order skip these; the ones in `storage::tests::events` are about them.
#[cfg(test)]
#[must_use]
pub const fn is_marker(item: &TraversalItem) -> bool {
    matches!(
        item,
        TraversalItem::DirectoryListed(_)
            | TraversalItem::DirectoryStatistics(_)
            | TraversalItem::Resumed(_)
            | TraversalItem::Checkpoint(_)
    )
}

/// Normal terminal outcomes, distinct from backend/runtime failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TraversalOutcome {
    Completed(TraversalCompletion),
    Cancelled,
}

/// A terminal outcome that cannot be represented as an entry item.
///
/// Throttling never ends a traversal (P7 §8): a listing that stays throttled past its backoff
/// budget is that listing's failure, and a throttled observation is that child's.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum TraversalTerminalFailure {
    Session(BackendSessionFailure),
    Internal,
    /// A consumer reported an unsuccessful stage. This does not prove that the target
    /// was unchanged; the application retains the operation's typed cause.
    ConsumerFailed,
    /// One feedback poll exceeded the consumer window's protocol bound.
    ConsumerFeedbackLimitExceeded {
        limit: usize,
    },
    /// An unsafe source entry/listing prevents consumer subtree completion.
    ConsumerSource(Box<EntryOperationFailure>),
    /// The active path cannot retain its next node/path/original directory snapshot.
    ConsumerCompletionBudgetExceeded {
        limit: usize,
        required: usize,
    },
    /// Descending would park more streams than the configured/native handle bound.
    ConsumerListingLimitExceeded {
        limit: usize,
    },
    /// The request cannot resume from its checkpoint, or cannot be resumable at all; returned
    /// before any I/O.
    Resume(ResumeRefusal),
    /// The source rejected the request at startup or during ordinary recovery.
    /// See [`TraversalConfigurationError`] for when reads may already have occurred.
    Configuration(TraversalConfigurationError),
}

impl fmt::Display for TraversalTerminalFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Session(error) => error.fmt(formatter),
            Self::Internal => formatter.write_str("traversal runtime failed"),
            Self::ConsumerFailed => formatter.write_str("traversal consumer work failed"),
            Self::ConsumerFeedbackLimitExceeded { limit } => write!(
                formatter,
                "consumer feedback exceeds its {limit} item window"
            ),
            Self::ConsumerSource(error) => error.fmt(formatter),
            Self::ConsumerCompletionBudgetExceeded { limit, required } => write!(
                formatter,
                "consumer directory state requires {required} bytes, exceeding {limit}"
            ),
            Self::ConsumerListingLimitExceeded { limit } => write!(
                formatter,
                "consumer traversal cannot safely park more than {limit} listings"
            ),
            Self::Resume(refusal) => write!(formatter, "cannot resume the traversal: {refusal}"),
            Self::Configuration(error) => error.fmt(formatter),
        }
    }
}

impl std::error::Error for TraversalTerminalFailure {}

/// Bounded item receiver paired with mandatory completion evidence.
///
/// Items travel from the traversal a batch at a time (P7 §12.5); [`Self::next_item`] hands them
/// out one by one.
pub struct TraversalSession {
    items: channel::ItemReceiver,
    completion: oneshot::Receiver<Result<TraversalOutcome, TraversalTerminalFailure>>,
    cancel: CancellationToken,
    /// Cancellation drains rather than drops (a resumable traversal, [`Resumable::On`]).
    drain_on_cancel: bool,
    exhausted: bool,
    consumer: Option<Arc<consumer::ConsumerState>>,
    terminal: Option<Result<TraversalOutcome, TraversalTerminalFailure>>,
}

/// Bounded producer paired with a [`TraversalSession`] for external traversal implementations.
pub struct TraversalProducer {
    items: channel::ItemSender,
    completion: Option<oneshot::Sender<Result<TraversalOutcome, TraversalTerminalFailure>>>,
}

impl TraversalProducer {
    /// Sends one ordered item while preserving the session's backpressure bound.
    ///
    /// # Errors
    /// Returns the item when the consumer has already closed the session.
    pub async fn send(&self, item: TraversalItem) -> Result<(), TraversalItem> {
        if matches!(
            item,
            TraversalItem::ConsumerEntry(_) | TraversalItem::SubtreeReady(_)
        ) {
            return Err(item); // The ordinary producer has no authority to issue phase IDs.
        }
        self.items.send_one(item).await
    }

    /// Closes the item stream and publishes its mandatory terminal evidence.
    pub fn finish(mut self, outcome: Result<TraversalOutcome, TraversalTerminalFailure>) {
        drop(self.items);
        if let Some(completion) = self.completion.take() {
            let _ = completion.send(outcome);
        }
    }
}

impl TraversalSession {
    /// Creates a bounded producer/session pair for a [`TraversalSource`] implementation.
    #[must_use]
    pub fn bounded(capacity: NonZeroUsize, cancel: CancellationToken) -> (TraversalProducer, Self) {
        let (item_tx, item_rx) = channel::channel(capacity);
        let (completion_tx, completion_rx) = oneshot::channel();
        (
            TraversalProducer {
                items: item_tx,
                completion: Some(completion_tx),
            },
            Self::new(item_rx, completion_rx, cancel, false),
        )
    }

    pub(crate) fn new(
        items: channel::ItemReceiver,
        completion: oneshot::Receiver<Result<TraversalOutcome, TraversalTerminalFailure>>,
        cancel: CancellationToken,
        drain_on_cancel: bool,
    ) -> Self {
        Self {
            items,
            completion,
            cancel,
            drain_on_cancel,
            exhausted: false,
            consumer: None,
            terminal: None,
        }
    }

    fn controlled(
        items: channel::ItemReceiver,
        completion: oneshot::Receiver<Result<TraversalOutcome, TraversalTerminalFailure>>,
        request: &TraversalRequest,
        execution: u64,
    ) -> (Self, Arc<consumer::ConsumerState>) {
        let consumer =
            consumer::ConsumerState::new(request.consumer_max_inflight, execution, &request.cancel);
        let mut session = Self::new(items, completion, request.cancel.clone(), false);
        session.consumer = Some(consumer.clone());
        (session, consumer)
    }

    /// Receives the next ordered item with consumer-driven backpressure.
    ///
    /// Reuse an empty Vec for ordinary scans. In consumer mode, feedback is committed
    /// synchronously on first poll, before the Vec is cleared and before any await.
    /// Dropping an unpolled future leaves feedback untouched; cancelling after submission
    /// never rolls it back. Unknown/unissued/duplicate/late IDs do not settle current work.
    /// A `true` result proves only that requested phase, while `false` is terminal and does
    /// not prove that the target was unchanged. The application retains its typed cause.
    /// A feedback Vec larger than `consumer_max_inflight` is a terminal protocol error;
    /// its confirmations are not applied. No ACK timeout is imposed.
    ///
    /// In consumer mode, cancellation stops work immediately but drains already registered
    /// `ObservationFailure`/`Failure` facts before `None`. Continue polling to deliver them;
    /// no unknown I/O is awaited and detached results after the cutoff are ignored.
    ///
    /// For ordinary scans, once cancelled this returns `None` at once, dropping whatever was
    /// buffered — unless the traversal emits checkpoints ([`Resumable::On`]): then it keeps
    /// returning what the traversal had produced, its final [`TraversalItem::Checkpoint`] last
    /// (see [`Resumable::On`] for when there is none), and then `None`, so that everything before
    /// the checkpoint reached the consumer.
    pub async fn next_item(
        &mut self,
        completed: &mut Vec<([u8; 32], bool)>,
    ) -> Option<TraversalItem> {
        if let Some(consumer) = self.consumer.clone() {
            consumer.submit(completed);
            return self.next_consumer_item(&consumer).await;
        }
        completed.clear();
        if self.drain_on_cancel {
            let item = self.items.recv().await;
            self.exhausted |= item.is_none();
            return item;
        }
        let item = tokio::select! {
            biased;
            () = self.cancel.cancelled() => {
                self.items.close();
                None
            }
            item = self.items.recv() => item,
        };
        self.exhausted |= item.is_none();
        item
    }

    async fn next_consumer_item(
        &mut self,
        consumer: &consumer::ConsumerState,
    ) -> Option<TraversalItem> {
        let item = tokio::select! {
            biased;
            () = consumer.stopped.cancelled() => None,
            item = self.items.recv() => item,
        };
        if let Some(item) = item {
            let id = match &item {
                TraversalItem::ConsumerEntry(work) | TraversalItem::SubtreeReady(work) => {
                    Some(&work.0)
                }
                _ => None,
            };
            if id.is_none_or(|id| consumer.issue(id)) {
                consumer.delivered_diagnostic(&item);
                return Some(item); // No await between taking output and returning it.
            }
            consumer.fail(TraversalTerminalFailure::Internal);
        } else {
            self.consumer_eof(consumer).await;
        }
        consumer.close();
        self.items.close();
        if let Some(diagnostic) = consumer.next_diagnostic() {
            return Some(diagnostic);
        }
        self.exhausted = true;
        None
    }

    async fn consumer_eof(&mut self, consumer: &consumer::ConsumerState) {
        if let Some(failure) = consumer.failure() {
            consumer.fail(failure);
            return;
        }
        if self.terminal.is_none() {
            tokio::select! {
                biased;
                terminal = &mut self.completion => {
                    self.terminal = Some(terminal.unwrap_or(Err(TraversalTerminalFailure::Internal)));
                }
                () = consumer.settled() => return,
            }
        }
        match &self.terminal {
            Some(Ok(TraversalOutcome::Completed(_))) => consumer.settled().await,
            Some(Err(failure)) => consumer.fail(failure.clone()),
            Some(Ok(TraversalOutcome::Cancelled)) => consumer.close(),
            None => consumer.fail(TraversalTerminalFailure::Internal),
        }
    }

    /// Returns positive completion evidence or the unique terminal failure.
    ///
    /// # Errors
    /// Positive completion requires EOF. Returns `Internal` before EOF or when the producer
    /// disappears without evidence, except that an already known consumer/source failure is
    /// returned immediately so cancellation cannot replace its cause.
    pub async fn finish(mut self) -> Result<TraversalOutcome, TraversalTerminalFailure> {
        if let Some(consumer) = &self.consumer {
            if let Some(failure) = consumer.failure() {
                return Err(failure);
            }
            if self.cancel.is_cancelled() {
                return Ok(TraversalOutcome::Cancelled);
            }
        }
        if !self.exhausted {
            return Err(TraversalTerminalFailure::Internal);
        }
        if let Some(terminal) = self.terminal.take() {
            return terminal;
        }
        (&mut self.completion)
            .await
            .unwrap_or(Err(TraversalTerminalFailure::Internal))
    }
}

impl Drop for TraversalSession {
    fn drop(&mut self) {
        if let Some(consumer) = &self.consumer {
            consumer.close();
        }
    }
}

/// Backend-neutral traversal source.
pub trait TraversalSource: Send + Sync {
    /// Sources implementing only ordinary scanning must explicitly refuse
    /// `consumer_completion_budget: Some(_)` with `ConsumerCompletionUnsupported`.
    /// The public `bounded`/producer pair supplies ordinary output, not phase IDs.
    fn traverse(&self, request: TraversalRequest) -> TraversalSession;
}

#[cfg(test)]
mod producer_tests {
    use super::*;

    #[tokio::test]
    async fn bounded_pair_delivers_items_before_completion_evidence() {
        let mut traversal_completed = Vec::new();
        let (producer, mut session) = TraversalSession::bounded(
            NonZeroUsize::new(1).unwrap_or_else(|| unreachable!()),
            CancellationToken::new(),
        );
        let task = tokio::spawn(async move {
            producer
                .send(failure())
                .await
                .unwrap_or_else(|_| panic!("session receiver dropped"));
            let totals = ScanTotals {
                listed: 1,
                failed_children: 1,
                ..ScanTotals::default()
            };
            producer.finish(Ok(TraversalOutcome::Completed(TraversalCompletion::new(
                totals,
            ))));
        });
        assert!(matches!(
            session.next_item(&mut traversal_completed).await,
            Some(TraversalItem::Failure(failure)) if failure.scope == FailureScope::Child
        ));
        assert!(session.next_item(&mut traversal_completed).await.is_none());
        assert!(matches!(
            session.finish().await,
            Ok(TraversalOutcome::Completed(_))
        ));
        task.await
            .unwrap_or_else(|error| panic!("producer task failed: {error}"));
    }

    #[tokio::test]
    async fn producer_drop_without_evidence_is_a_terminal_failure() {
        let mut traversal_completed = Vec::new();
        let (producer, mut session) = TraversalSession::bounded(
            NonZeroUsize::new(1).unwrap_or_else(|| unreachable!()),
            CancellationToken::new(),
        );
        drop(producer);
        assert!(session.next_item(&mut traversal_completed).await.is_none());
        assert_eq!(
            session.finish().await,
            Err(TraversalTerminalFailure::Internal)
        );
    }

    fn failure() -> TraversalItem {
        TraversalItem::Failure(Box::new(ScanFailure::child(
            crate::model::EntryOperationFailure::new(
                StoragePath::new("denied").unwrap_or_else(|error| panic!("{error}")),
                crate::model::Operation::Observe,
                crate::model::FailureClass::PermissionDenied,
                crate::model::Transience::Permanent,
                "denied",
            )
            .unwrap_or_else(|error| panic!("{error}")),
        )))
    }
}

mod scan;
pub use scan::{RemoteScanFailure, RemoteScanFailureKind, ScanFailureSignal, ScanSetupError};

mod recovery;
pub use recovery::{
    TraversalReconnect, TraversalRecoveryCounters, TraversalRecoveryPolicy,
    TraversalRecoveryResume, TraversalRecoveryState, TraversalRecoveryStatus,
    recoverable_traversal,
};
