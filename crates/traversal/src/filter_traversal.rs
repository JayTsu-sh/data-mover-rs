//! Bridges the filter DSL (`crate::filter`) to the role-based traversal seam
//! (`crate::traversal::TraversalFilter`).
//!
//! The traversal module must stay independent of the expression language, so the adapter
//! lives here at the crate root and is handed to `TraversalRequest::filter` as a trait
//! object.
//!
//! Mapping from the `should_skip` triple `(should_skip, continue_scan, check_children)`:
//!
//! | triple component | `TraversalDecision` field |
//! |---|---|
//! | `should_skip`  | `emit = !should_skip` |
//! | `continue_scan` | `descend` (only meaningful for directories) |
//! | `check_children` | `filter_children` (transitive: once `false`, the subtree is admitted unfiltered) |
//!
//! Expressions referencing `modified` or `accessed` declare a timestamp dependency. The caller explicitly
//! enables timestamps in its observation plan: `InlineOnly` uses listed times, while modes
//! allowing additional calls can fill missing times. A decision waits for the observation to
//! settle, not for a timestamp to exist. A final missing time keeps the DSL's permissive
//! direction: a match expression treats it as `LazyMatch`, while an exclude expression cannot
//! use it as exclusion evidence. An observation still pending must never be mistaken for a
//! final missing value.

use crate::filter::{FilterExpression, FilterInput, parse_filter_expression, should_skip};
use crate::model::{
    EntryKind, MetadataFamily, MetadataRequirements, TimestampField, TimestampFields,
};
use crate::time_util::unix_nanos_to_secs;
use crate::traversal::{TraversalCandidate, TraversalDecision, TraversalFilter};

#[cfg(test)]
#[path = "filter_traversal/anchor_tests.rs"]
mod anchor_tests;
#[cfg(test)]
mod local_tests;

/// `match` / `exclude` filter expressions applied during a role-based traversal.
///
/// Ordinary traversal accepts all valid expressions. A checkpoint cannot safely
/// replay an exclusion that uses directory access time to prune a subtree, since
/// listing the directory can refresh that time. Such filters return no resume key,
/// even with a fixed clock. Entry-only access-time tests remain resumable.
#[derive(Debug)]
pub struct DslTraversalFilter {
    match_expressions: Option<FilterExpression>,
    exclude_expressions: Option<FilterExpression>,
    timestamp_fields: TimestampFields,
    /// 有序遍历策略指纹；checkpoint 在有固定时钟时还须绑定时间基准。
    selection_key: [u8; 32],
    time_anchor: Option<i64>,
}

/// 有序表达式及 DSL 语义版本的指纹；相同输入和评估时间下，相同指纹产生相同决策。
/// Their derived `Debug` form spells out every condition, operator, value and glob, and keeps
/// a relative time such as `modified < 7d` relative. A new DSL version may spell a tree differently;
/// a checkpoint then refuses to resume, which is the safe direction.
///
/// 此指纹不包含时钟；固定时钟模式的 checkpoint 在此基础上另绑定本轮时间。
/// 实时模式继续在每次决策时读取时钟。
fn selection_key(
    match_expressions: Option<&FilterExpression>,
    exclude_expressions: Option<&FilterExpression>,
) -> [u8; 32] {
    let version = FilterExpression::selection_version(match_expressions, exclude_expressions);
    let mut hasher =
        blake3::Hasher::new_derive_key(&format!("data-mover DSL traversal filter v{version}"));
    hasher.update(format!("{match_expressions:?}").as_bytes());
    hasher.update(&[0]);
    hasher.update(format!("{exclude_expressions:?}").as_bytes());
    *hasher.finalize().as_bytes()
}

impl DslTraversalFilter {
    /// Wraps already parsed expressions. Both `None` admits everything.
    #[must_use]
    pub fn new(
        match_expressions: Option<FilterExpression>,
        exclude_expressions: Option<FilterExpression>,
    ) -> Self {
        let mut timestamp_fields = TimestampFields::NONE;
        for expression in [&match_expressions, &exclude_expressions]
            .into_iter()
            .flatten()
        {
            let referenced = expression.referenced_fields();
            if referenced.accessed {
                timestamp_fields = timestamp_fields.with(TimestampField::Accessed);
            }
            if referenced.modified {
                timestamp_fields = timestamp_fields.with(TimestampField::Modified);
            }
        }
        Self {
            selection_key: selection_key(match_expressions.as_ref(), exclude_expressions.as_ref()),
            match_expressions,
            exclude_expressions,
            timestamp_fields,
            time_anchor: None,
        }
    }

    /// 固定本轮相对时间过滤的基准；调用方重试同一轮时须复用该值。
    /// checkpoint 同时绑定此时间，不能在不同窗口下重用旧前缀。
    #[must_use]
    pub const fn with_time_anchor(mut self, unix_seconds: i64) -> Self {
        self.time_anchor = Some(unix_seconds);
        self
    }

    /// 不含本轮时间的有序遍历策略指纹；包含 DSL 版本及包含／排除两棵语法树。
    /// 保留表达式顺序与目录剪枝语义，不把布尔等价当作遍历等价。
    #[must_use]
    pub const fn selection_key(&self) -> &[u8; 32] {
        &self.selection_key
    }

    /// Parses optional `match` / `exclude` expression strings.
    ///
    /// # Errors
    /// Returns the DSL parse error (`InvalidToken` / `MismatchedParentheses` /
    /// `InvalidFilterExpression` / `UnexpectedEndOfToken`) of the first expression that fails.
    pub fn parse(
        match_expression: Option<&str>,
        exclude_expression: Option<&str>,
    ) -> crate::Result<Self> {
        Ok(Self::new(
            match_expression.map(parse_filter_expression).transpose()?,
            exclude_expression
                .map(parse_filter_expression)
                .transpose()?,
        ))
    }

    /// Whether neither expression is present.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.match_expressions.is_none() && self.exclude_expressions.is_none()
    }
}

/// `file_type` value the DSL sees for a neutral entry kind.
const fn file_type(kind: EntryKind) -> &'static str {
    match kind {
        EntryKind::File => "file",
        EntryKind::Directory => "dir",
        EntryKind::Symlink => "symlink",
        EntryKind::Special(_) => "special",
    }
}

/// Extension exactly as `Path::extension` reports it, which is what the NFS, Local, and S3
/// walkers feed the DSL: text after the last `.`, but only when something precedes that dot, so
/// a dotfile has no extension. `""` when there is none; directories are included.
///
/// Never `None`: an absent `extension` makes an `extension` condition return `LazyMatch`, which
/// is a permissive keep rather than "unknown".
fn extension(name: &str) -> &str {
    match name.rsplit_once('.') {
        Some((stem, extension)) if !stem.is_empty() => extension,
        _ => "",
    }
}

fn filter_input<'a>(candidate: &TraversalCandidate<'a>) -> FilterInput<'a> {
    let is_directory = candidate.kind == EntryKind::Directory;
    FilterInput {
        file_name: Some(candidate.name),
        file_path: Some(candidate.path),
        file_type: Some(file_type(candidate.kind)),
        modified_epoch: candidate
            .modified
            .map(|value| unix_nanos_to_secs(value.unix_nanos())),
        accessed_epoch: candidate
            .metadata
            .timestamps()
            .value()
            .and_then(|timestamps| timestamps.accessed)
            .map(|value| unix_nanos_to_secs(value.unix_nanos())),
        // Directories carried `end_of_file = 0` on every legacy backend; keep that so a
        // `size` condition never turns into a permissive `LazyMatch` for them.
        size: if is_directory {
            Some(candidate.size.unwrap_or(0))
        } else {
            candidate.size
        },
        extension: Some(extension(candidate.name)),
    }
}

impl TraversalFilter for DslTraversalFilter {
    fn required_metadata(&self) -> MetadataRequirements {
        if self.timestamp_fields == TimestampFields::NONE {
            MetadataRequirements::NONE
        } else {
            MetadataRequirements::NONE.with(MetadataFamily::Timestamps)
        }
    }

    fn required_timestamp_fields(&self) -> TimestampFields {
        self.timestamp_fields
    }

    fn resume_key(&self) -> Option<Vec<u8>> {
        if self.timestamp_fields.contains(TimestampField::Accessed)
            && self
                .exclude_expressions
                .as_ref()
                .is_some_and(FilterExpression::exclusion_pruning_depends_on_atime)
        {
            return None;
        }
        let Some(epoch) = self.time_anchor else {
            return Some(self.selection_key.to_vec());
        };
        let mut hash = blake3::Hasher::new_derive_key("data-mover anchored DSL traversal v1");
        hash.update(&self.selection_key);
        hash.update(&epoch.to_le_bytes());
        Some(hash.finalize().as_bytes().to_vec())
    }

    fn decide(&self, candidate: &TraversalCandidate<'_>) -> TraversalDecision {
        if self.is_empty() {
            return TraversalDecision::unfiltered(candidate.kind);
        }
        let input = filter_input(candidate);
        let (skip, continue_scan, check_children) = should_skip(
            self.match_expressions.as_ref(),
            self.exclude_expressions.as_ref(),
            input,
            self.time_anchor,
        );
        TraversalDecision {
            emit: !skip,
            descend: continue_scan,
            filter_children: check_children,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{
        MetadataObservations, SpecialFileKind, StoragePath, StorageTimestamp, TimePrecision,
    };

    fn decide(
        filter: &DslTraversalFilter,
        path: &str,
        kind: EntryKind,
        size: Option<u64>,
        modified_secs: Option<i64>,
    ) -> (bool, bool, bool) {
        let path = StoragePath::new(path).unwrap_or_else(|error| panic!("{error}"));
        let name = path.as_str().rsplit('/').next().unwrap_or_default();
        let modified = modified_secs.map(|secs| {
            StorageTimestamp::new(i128::from(secs) * 1_000_000_000, TimePrecision::Seconds)
                .unwrap_or_else(|error| panic!("{error}"))
        });
        let decision = filter.decide(&TraversalCandidate {
            path: path.as_str(),
            name,
            kind,
            size,
            modified,
            metadata: &MetadataObservations::default(),
        });
        (decision.emit, decision.descend, decision.filter_children)
    }

    fn filter(
        match_expression: Option<&str>,
        exclude_expression: Option<&str>,
    ) -> DslTraversalFilter {
        DslTraversalFilter::parse(match_expression, exclude_expression)
            .unwrap_or_else(|error| panic!("{error}"))
    }

    #[test]
    fn accessed_filter_uses_observed_timestamps_and_declares_dependency() {
        use crate::model::{
            MetadataObservation, MetadataObservations, MetadataProvenance, StorageTimestamp,
            TimePrecision, TimestampMetadata,
        };

        let include = filter(Some("accessed < 7d"), None);
        let exclude = filter(None, Some("accessed > 7d"));
        assert!(
            include
                .required_metadata()
                .contains(MetadataFamily::Timestamps)
        );
        assert!(
            exclude
                .required_metadata()
                .contains(MetadataFamily::Timestamps)
        );

        let now = crate::time_util::now_secs();
        let observed_at = |accessed: Option<i64>| {
            MetadataObservations::new(
                MetadataObservation::NotRequested,
                MetadataObservation::NotRequested,
                MetadataObservation::NotRequested,
                MetadataObservation::NotRequested,
                MetadataObservation::Value {
                    value: TimestampMetadata {
                        accessed: accessed.map(|epoch| {
                            StorageTimestamp::new(
                                i128::from(epoch) * 1_000_000_000,
                                TimePrecision::Seconds,
                            )
                            .unwrap_or_else(|error| panic!("{error}"))
                        }),
                        modified: None,
                        changed: None,
                        created: None,
                    },
                    provenance: MetadataProvenance::AdditionalCall,
                },
            )
            .unwrap_or_else(|error| panic!("{error}"))
        };

        let decision = |f: &DslTraversalFilter, metadata: &MetadataObservations| {
            let candidate = TraversalCandidate {
                path: "a.txt",
                name: "a.txt",
                kind: EntryKind::File,
                size: Some(1),
                modified: None,
                metadata,
            };
            let decision = f.decide(&candidate);
            (decision.emit, decision.descend, decision.filter_children)
        };

        let recent = observed_at(Some(now - 3600));
        let old = observed_at(Some(now - 8 * 86_400));
        let missing = observed_at(None);
        assert_eq!(decision(&include, &recent), (true, false, true));
        assert_eq!(decision(&include, &old), (false, false, true));
        assert_eq!(decision(&include, &missing), (true, false, true));
        assert_eq!(decision(&exclude, &recent), (true, false, true));
        assert_eq!(decision(&exclude, &old), (false, false, true));
        assert_eq!(decision(&exclude, &missing), (true, false, true));
    }

    #[test]
    fn no_expressions_admit_everything_without_evaluation() {
        let filter = filter(None, None);
        assert!(filter.is_empty());
        assert!(
            !filter
                .required_metadata()
                .contains(MetadataFamily::Timestamps)
        );
        assert_eq!(
            decide(&filter, "a", EntryKind::File, Some(1), None),
            (true, false, false)
        );
        assert_eq!(
            decide(&filter, "d", EntryKind::Directory, None, None),
            (true, true, false)
        );
    }

    #[test]
    fn exclude_path_prunes_subtree() {
        let filter = filter(None, Some("path == \"tmp/**\""));
        assert_eq!(
            decide(&filter, "tmp/x", EntryKind::Directory, None, None),
            (false, false, false)
        );
    }

    #[test]
    fn exclude_name_hides_directory_but_descends() {
        let filter = filter(None, Some("name == \"*.tmp\""));
        assert_eq!(
            decide(&filter, "a/x.tmp", EntryKind::Directory, None, None),
            (false, true, true)
        );
        assert_eq!(
            decide(&filter, "a/x.tmp", EntryKind::File, Some(1), None),
            (false, false, true)
        );
    }

    #[test]
    fn include_path_match_disables_child_filtering() {
        let filter = filter(Some("path == \"src/**\""), None);
        assert_eq!(
            decide(&filter, "src", EntryKind::Directory, None, None),
            (false, true, true),
            "partial match: hidden but descended"
        );
        assert_eq!(
            decide(&filter, "src/lib", EntryKind::Directory, None, None),
            (true, true, false),
            "full path match: children admitted unfiltered"
        );
        assert_eq!(
            decide(&filter, "x/y", EntryKind::File, Some(1), None),
            (false, false, false)
        );
    }

    #[test]
    fn extension_matches_path_extension_semantics() {
        for name in [
            "a.tar.gz",
            ".bashrc",
            "README",
            "v1.2",
            "trailing.",
            "a.b.c",
        ] {
            let expected = std::path::Path::new(name)
                .extension()
                .and_then(std::ffi::OsStr::to_str)
                .unwrap_or_default();
            assert_eq!(extension(name), expected, "extension of {name}");
        }
        // Pinned explicitly: a dotfile has no extension, matching the NFS/Local/S3 walkers.
        assert_eq!(extension(".bashrc"), "");
        assert_eq!(extension("a.tar.gz"), "gz");
    }

    #[test]
    fn file_type_mapping_covers_every_kind() {
        assert_eq!(file_type(EntryKind::File), "file");
        assert_eq!(file_type(EntryKind::Directory), "dir");
        assert_eq!(file_type(EntryKind::Symlink), "symlink");
        assert_eq!(
            file_type(EntryKind::Special(SpecialFileKind::Fifo)),
            "special"
        );
        let filter = filter(Some("type == \"file\""), None);
        assert_eq!(
            decide(
                &filter,
                "fifo",
                EntryKind::Special(SpecialFileKind::Fifo),
                Some(0),
                None
            ),
            (false, false, true)
        );
    }

    #[test]
    fn needs_modified_only_when_referenced() {
        assert!(
            !filter(Some("name == \"*.log\""), None)
                .required_metadata()
                .contains(MetadataFamily::Timestamps)
        );
        assert!(
            filter(Some("modified < 7d"), None)
                .required_metadata()
                .contains(MetadataFamily::Timestamps)
        );
        assert!(
            filter(None, Some("size > 1 and modified > \"2024-01-01\""))
                .required_metadata()
                .contains(MetadataFamily::Timestamps)
        );
    }

    #[test]
    fn modified_decisions_use_the_supplied_timestamp() {
        let filter = filter(Some("modified < 7d"), None);
        let now = crate::time_util::now_secs();
        assert_eq!(
            decide(
                &filter,
                "old.log",
                EntryKind::File,
                Some(1),
                Some(now - 30 * 86_400)
            ),
            (false, false, true)
        );
        assert_eq!(
            decide(&filter, "new.log", EntryKind::File, Some(1), Some(now)),
            (true, false, true)
        );
    }

    #[test]
    fn directory_size_defaults_to_zero() {
        let filter = filter(Some("size > 100"), None);
        assert_eq!(
            decide(&filter, "d", EntryKind::Directory, None, None),
            (false, true, true)
        );
    }

    /// The resume key: the same expressions parsed twice give the same key, any other expression
    /// (or the same one as the other kind) another; a relative time stays relative, so parsing it
    /// later gives the same key.
    #[test]
    fn the_resume_key_is_the_parsed_expressions() {
        let key = |filter: &DslTraversalFilter| filter.resume_key().unwrap_or_default();
        let logs = key(&filter(Some("name == \"*.log\""), None));
        assert_eq!(logs, key(&filter(Some("name == \"*.log\""), None)));
        assert_ne!(logs, key(&filter(Some("name == \"*.txt\""), None)));
        assert_ne!(logs, key(&filter(None, Some("name == \"*.log\""))));
        assert_ne!(logs, key(&filter(None, None)));
        let recent = key(&filter(Some("modified < 7d"), None));
        assert_eq!(recent, key(&filter(Some("modified < 7d"), None)));
        assert_ne!(recent, key(&filter(Some("modified < 8d"), None)));
    }
}
