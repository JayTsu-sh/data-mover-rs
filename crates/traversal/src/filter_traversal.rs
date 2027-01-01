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
//! Expressions referencing `modified` declare a timestamp dependency. The caller explicitly
//! enables timestamps in its observation plan: `InlineOnly` uses listed times, while modes
//! allowing additional calls can fill missing times. A decision waits for the observation to
//! settle, not for a timestamp to exist. Missing mtime stays permissive for includes and cannot
//! prove an exclusion. Never treat an observation pending I/O as a final missing value.

use crate::filter::{FilterExpression, FilterInput, parse_filter_expression, should_skip};
use crate::model::{EntryKind, MetadataFamily, MetadataRequirements};
use crate::time_util::unix_nanos_to_secs;
use crate::traversal::{TraversalCandidate, TraversalDecision, TraversalFilter};

#[cfg(test)]
#[path = "filter_traversal/anchor_tests.rs"]
mod anchor_tests;
#[cfg(test)]
mod local_tests;

/// `match` / `exclude` filter expressions applied during a role-based traversal.
#[derive(Debug)]
pub struct DslTraversalFilter {
    match_expressions: Option<FilterExpression>,
    exclude_expressions: Option<FilterExpression>,
    requirements: MetadataRequirements,
    /// 有序遍历策略指纹；checkpoint 在有固定时钟时还须绑定时间基准。
    selection_key: [u8; 32],
    time_anchor: Option<i64>,
}

/// 有序表达式及 DSL 语义版本的指纹；相同输入和评估时间下，相同指纹产生相同决策。
/// The ordered AST representation spells out every condition, operator, value and glob, and keeps
/// a relative time such as `modified < 7d` relative. A new DSL version may spell a tree differently;
/// a checkpoint then refuses to resume, which is the safe direction.
///
/// 此指纹不包含时钟；固定时钟模式的 checkpoint 在此基础上另绑定本轮时间。
/// 实时模式继续在每次决策时读取时钟。
///
/// v2 binds subtree admission, v3 binds missing mtime in exclusions and v4 binds
/// mixed exclusions. v5 binds ancestor dates and revised subtree decisions.
/// v6 covers slash classes, nested path conjunctions and inherited date exclusions.
/// v7 binds path pruning behind a hidden directory and UTC day comparisons
/// through the epoch day. v8 binds lossless multi-component path matching.
/// v9 binds corrected root inheritance and named negative prefix proofs.
/// v13 isolates Windows multi-component glob boundaries, including empty
/// components in both direct checks and reconstructed ancestor proofs.
/// v14 binds mixed include proofs across outer conjunctions.
/// The checkpoint encoding is unchanged.
fn selection_key(
    match_expressions: Option<&FilterExpression>,
    exclude_expressions: Option<&FilterExpression>,
) -> [u8; 32] {
    let version = FilterExpression::selection_version(match_expressions, exclude_expressions);
    let mut hasher =
        blake3::Hasher::new_derive_key(&format!("data-mover DSL traversal filter v{version}"));
    hasher.update(FilterExpression::selection_repr(match_expressions).as_bytes());
    hasher.update(&[0]);
    hasher.update(FilterExpression::selection_repr(exclude_expressions).as_bytes());
    *hasher.finalize().as_bytes()
}

impl DslTraversalFilter {
    /// Wraps already parsed expressions. Both `None` admits everything.
    #[must_use]
    pub fn new(
        match_expressions: Option<FilterExpression>,
        exclude_expressions: Option<FilterExpression>,
    ) -> Self {
        let match_expressions = match_expressions.map(FilterExpression::for_listing);
        let needs_modified = [&match_expressions, &exclude_expressions]
            .into_iter()
            .flatten()
            .any(|expression| expression.referenced_fields().modified);
        let requirements = if needs_modified {
            MetadataRequirements::NONE.with(MetadataFamily::Timestamps)
        } else {
            MetadataRequirements::NONE
        };
        Self {
            selection_key: selection_key(match_expressions.as_ref(), exclude_expressions.as_ref()),
            match_expressions,
            exclude_expressions,
            requirements,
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
        self.requirements
    }

    fn resume_key(&self) -> Option<Vec<u8>> {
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

// A saved cursor can replay a prefix across sessions. These stable,
// single-version fixtures must deliver each path once within a session.
#[cfg(test)]
pub(crate) fn assert_session_paths(paths: &[String], emitted: u64) {
    assert_eq!(paths.len() as u64, emitted);
    assert!(paths.windows(2).all(|pair| pair[0] < pair[1]), "{paths:?}");
}

#[cfg(test)]
fn key_for_version(filter: &DslTraversalFilter, version: u8) -> [u8; 32] {
    let mut key =
        blake3::Hasher::new_derive_key(&format!("data-mover DSL traversal filter v{version}"));
    key.update(FilterExpression::selection_repr(filter.match_expressions.as_ref()).as_bytes());
    key.update(&[0]);
    key.update(FilterExpression::selection_repr(filter.exclude_expressions.as_ref()).as_bytes());
    *key.finalize().as_bytes()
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
    fn long_disjunction_preserves_the_checkpoint_key_and_short_circuits() {
        let names = "name == x or ".repeat(8000) + "name == end";
        // Captured from the v2 implementation before the AST acquired hints.
        let plain = filter(None, Some(&names));
        assert_eq!(
            plain.selection_key(),
            &[
                140, 119, 109, 176, 238, 201, 34, 240, 47, 231, 200, 179, 9, 28, 49, 70, 41, 121,
                29, 191, 102, 237, 238, 210, 192, 30, 233, 233, 179, 42, 248, 249
            ]
        );
        let rule = format!("path == '*' or ({names})");
        let exclude = filter(None, Some(&rule));
        for kind in [EntryKind::Directory, EntryKind::File] {
            assert_eq!(
                decide(&exclude, "a", kind, None, None),
                (false, false, false)
            );
        }
    }

    #[test]
    fn long_disjunction_checks_late_proofs_and_releases_shared_branches() {
        let names = "name == x or ".repeat(16000);
        let dates = "dir_date == 20240301 or ".repeat(10000);
        for (rule, descend) in [
            (format!("type == dir or ({names}name == end)"), true),
            (format!("type == dir or ({names}path == '*')"), false),
            (
                format!("path == '*' or ({dates}dir_date == 20240301)"),
                false,
            ),
            (
                format!("type == dir or ({dates}dir_date == 20240101)"),
                false,
            ),
            (
                format!("type == dir or ({dates}dir_date == 20240301)"),
                true,
            ),
        ] {
            let f = filter(None, Some(&rule));
            let check = |f: DslTraversalFilter| {
                assert_eq!(
                    decide(&f, "20240101/20240501", EntryKind::Directory, None, None),
                    (false, descend, descend)
                );
            };
            let shared = DslTraversalFilter::new(None, f.exclude_expressions.clone());
            std::thread::scope(|s| {
                s.spawn(|| check(shared));
                check(f);
            });
        }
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

    #[test]
    fn modified_selects_whole_utc_days_on_both_sides_of_the_epoch() {
        for (date, midnight) in [
            ("00010101", -62_135_596_800_i64),
            ("'0001-01-01'", -62_135_596_800),
            ("00010102", -62_135_510_400),
            ("19691231", -86_400),
            ("19700101", 0),
            ("19700102", 86_400),
        ] {
            for (op, equal) in [("==", true), ("!=", false)] {
                let rule = format!("modified {op} {date}");
                let include = filter(Some(&rule), None);
                let exclude = filter(None, Some(&rule));
                for offset in [-1, 0, 1, 43_200, 86_399, 86_400] {
                    let hit = (0..86_400).contains(&offset) == equal;
                    for (f, emit) in [(&include, hit), (&exclude, !hit)] {
                        let actual =
                            decide(f, "f", EntryKind::File, Some(1), Some(midnight + offset));
                        assert_eq!(actual.0, emit, "{rule}, offset={offset}");
                        assert!(decide(f, "f", EntryKind::File, Some(1), None).0);
                    }
                }
            }
        }
    }

    #[test]
    fn path_ordering_is_rejected_before_traversal_or_resume() {
        for op in ["<", "<=", ">", ">="] {
            let path = format!("path {op} '20240101'");
            for rule in [
                path.clone(),
                format!("{path} and dir_date == 20240101"),
                format!("dir_date == 20240101 and {path}"),
                format!("name == skip or ({path} and type == dir)"),
            ] {
                for (include, exclude) in [(Some(rule.as_str()), None), (None, Some(rule.as_str()))]
                {
                    assert!(
                        matches!(
                            DslTraversalFilter::parse(include, exclude),
                            Err(crate::error::StorageError::InvalidFilterExpression(_))
                        ),
                        "{rule}"
                    );
                }
            }
        }
    }

    #[test]
    fn universal_paths_cannot_change_pruning_behind_a_hidden_directory() {
        for pattern in ["/", "**", "**/**", "**/*", "**/**/*"] {
            let positive = format!("path == '{pattern}'");
            let negative = format!("path != '{pattern}'");
            let mixed = format!("{negative} and type == dir");
            for (include, exclude, version) in [
                (positive.as_str(), "type == dir", 2),
                ("path == keep", mixed.as_str(), 4),
                (negative.as_str(), "type == dir", 7),
            ] {
                let f = filter(Some(include), Some(exclude));
                assert_eq!(
                    f.selection_key(),
                    &key_for_version(&f, version),
                    "{include} {exclude}"
                );
            }
        }
    }

    #[test]
    fn name_coverage_preserves_only_compatible_progress() {
        for (pat, base, recursive) in [
            ("*", 2, false),
            ("?*", 2, false),
            ("*?", 2, false),
            ("*?*", 2, false),
            ("[!/]*", 6, false),
            ("*[!/]*", 6, false),
            ("**/?*", 2, true),
            ("**/*?", 2, true),
        ] {
            let positive = format!("path == '{pat}'");
            let negative = format!("path != '{pat}'");
            let hidden = if cfg!(windows) && !recursive { 7 } else { base };
            let mixed = if cfg!(windows) { 7 } else { base.max(4) };
            for (include, exclude, version) in [
                (positive.as_str(), "type == dir", hidden),
                (
                    &format!("{positive} or path == logs"),
                    "type == dir",
                    hidden.max(5),
                ),
                (
                    "path == keep",
                    &format!("{negative} and type == dir"),
                    mixed,
                ),
                (
                    "path == keep",
                    &format!("type == dir and {negative}"),
                    mixed,
                ),
                (&format!("{positive} and path == keep"), "type == dir", 7),
                ("path == keep", &format!("{negative} or type == dir"), 7),
                (negative.as_str(), "type == dir", 7),
            ] {
                let f = filter(Some(include), Some(exclude));
                assert_eq!(
                    f.selection_key(),
                    &key_for_version(&f, version),
                    "{include} {exclude}"
                );
            }
        }
    }

    #[test]
    fn directory_field_domains_apply_to_visible_paths_in_both_lists() {
        for (pattern, version) in [
            (".", 2),
            ("[.][.]", 2),
            ("[.-/].", 6),
            ("**/.", if cfg!(windows) { 7 } else { 2 }),
            ("**/[.][.]", if cfg!(windows) { 7 } else { 2 }),
            ("...", 7),
            (".*", 7),
            ("[.a]", 7),
            (".data-mover-*", 2),
            ("[z-a]", 2),
            ("**/[z-a]", 2),
            ("**/[/-/]", 6),
            ("**/[z-a].data-mover-*", 2),
            ("[/-/]", 6),
            ("**/.data-mover-*", if cfg!(windows) { 7 } else { 2 }),
            ("*.data-mover-*", 7),
        ] {
            let include = format!("path != '{pattern}'");
            let exclude = format!("path == '{pattern}' and type == dir");
            let f = filter(Some(&include), Some("type == dir"));
            assert_eq!(
                f.selection_key(),
                &key_for_version(&f, version),
                "{include}"
            );
            let f = filter(Some("path == keep"), Some(&exclude));
            assert_eq!(
                f.selection_key(),
                &key_for_version(&f, version.max(4)),
                "{exclude}"
            );
        }
        if !cfg!(windows) {
            let include = filter(Some("path == '[!\0]*'"), Some("type == dir"));
            assert_eq!(include.selection_key(), &key_for_version(&include, 2));
            let exclude = filter(
                Some("path == keep"),
                Some("path != '[!\0]*' and type == dir"),
            );
            assert_eq!(exclude.selection_key(), &key_for_version(&exclude, 4));
        }
        for (include, exclude, version) in [
            (
                "path == keep",
                "path == '.data-mover-*' and dir_date == 20240101",
                6,
            ),
            ("path == keep", "path != '.data-mover-*' or type == dir", 5),
            (
                "path == keep",
                "path == '**/**/.data-mover-*' and type == dir",
                7,
            ),
            ("path != '/'", "path == '.data-mover-*' and type == dir", 7),
            ("path != '.data-mover-*' and path == keep", "type == dir", 7),
            ("path != '.data-mover-*' or path == keep", "type == dir", 5),
        ] {
            let f = filter(Some(include), Some(exclude));
            assert_eq!(
                f.selection_key(),
                &key_for_version(&f, version),
                "{include} / {exclude}"
            );
        }
        // Direct callers can still ask about a raw path hidden from listings.
        let raw = filter(Some("path != '.data-mover-*'"), Some("type == dir"));
        assert_eq!(
            decide(&raw, ".data-mover-x", EntryKind::Directory, None, None),
            (false, false, false)
        );
    }

    #[test]
    fn directory_field_domains_follow_relative_days_and_missing_timestamps() {
        for rule in ["modified != 7d", "modified > 1e30", "modified < -1e30"] {
            let f = filter(Some("path == keep"), Some(rule));
            assert_eq!(f.selection_key(), &key_for_version(&f, 3), "{rule}");
            for time in [None, Some(0)] {
                assert_eq!(
                    decide(&f, "drop", EntryKind::Directory, None, time),
                    (false, false, false)
                );
            }
            let live = filter(
                Some("path == keep"),
                Some(&format!("{rule} or type == dir")),
            );
            assert_eq!(live.selection_key(), &key_for_version(&live, 7));
        }
    }

    #[test]
    fn directory_field_domains_preserve_compatible_progress() {
        let mut impossible = vec![
            "name == ''",
            "name == '[/-/]'",
            "name == '.'",
            "name == '..'",
            "name == '[.]'",
            "name == '[.][.]'",
            "name == '[.-/].'",
            "name == 'a\0*'",
            "name == '[\0]'",
            "extension == '[\0]'",
            "extension == 'a\0'",
            "name > x",
            "name >= x",
            "extension < zip",
            "extension <= zip",
            "name == '.data-mover-stage'",
            "name == '.data-mover-*'",
            "name == '[.]data-mover-*'",
            "name == '.data-mover[-]*'",
            "extension == '[.-/]'",
            "extension == '[z-a]'",
            "size < 0",
            "size > 18446744073709551615",
            "name != '**'",
            "extension != '**'",
            "name != '**/*'",
            "extension != '**/*'",
            "extension != '**/**'",
            "name != '**/**/*'",
            "extension == '*.zip'",
            "extension == 'a.b'",
            "extension == '*[.]zip'",
            "name == '[/]'",
            "extension == '**/[./]'",
        ];
        if !cfg!(windows) {
            impossible.extend([
                "name != '*'",
                "name != '?*'",
                "extension != '*'",
                "name == 'a/b'",
                "extension == 'a/b'",
                "name != '**/?*'",
                "name != '*[!//]'",
                "name != '*[!\0]'",
                "name == '**/.'",
                "name == '**/[.][.]'",
            ]);
        }
        for leaf in impossible {
            for rule in [
                leaf.to_owned(),
                format!("type == file or {leaf}"),
                format!("{leaf} or type == file"),
                format!("type == dir and {leaf}"),
                format!("({leaf} or type == file) and name == drop"),
            ] {
                let f = filter(Some("path == keep"), Some(&rule));
                assert_eq!(f.selection_key(), &key_for_version(&f, 2), "{rule}");
                assert_eq!(
                    decide(&f, "drop", EntryKind::Directory, None, None),
                    (false, false, false)
                );
            }
            let live = format!("{leaf} or type == dir");
            let f = filter(Some("path == keep"), Some(&live));
            assert_eq!(f.selection_key(), &key_for_version(&f, 7), "{live}");
        }
    }

    #[test]
    fn possible_directory_matches_still_require_isolation() {
        let nested = filter(Some("path == keep"), Some("name == '**/.data-mover-*'"));
        let version = if cfg!(windows) { 7 } else { 2 };
        assert_eq!(nested.selection_key(), &key_for_version(&nested, version));
        for rule in [
            "name == '[.a]'",
            "name == '...'",
            "name == '.*'",
            "name == '..?'",
            "name == '[.][.]*'",
            "name == '[\0a]'",
            "name == 'x.data-mover-*'",
            "name == '*.data-mover-*'",
            "name == '.data-mover'",
            "name == '[.x]data-mover-*'",
            "name != '.data-mover-*'",
            "extension == ''",
            "name == '**/'",
            "extension == '[.-0]'",
            "name == '[!/-/]'",
            "size <= 0",
            "size > 0",
            "size < 1",
            "size >= 18446744073709551615",
            "size == 42",
            "name != 'a*'",
            "extension != '?*'",
            "extension == zip",
            "extension == '[.z]ip'",
            "name == '[a/]*'",
            "name == '**/drop'",
            "extension == '**/zip'",
            "extension != '**/zip'",
            "extension != '**/?*'",
            "name != '**/a*'",
            "name == '**/a'",
            "extension == '*'",
            "type == dir",
            "name == '*'",
        ] {
            let f = filter(Some("path == keep"), Some(rule));
            assert_eq!(f.selection_key(), &key_for_version(&f, 7), "{rule}");
        }
        for leaf in ["name != '?*'", "name == ''"] {
            let root = filter(Some("path != '/'"), Some(leaf));
            assert_eq!(root.selection_key(), &key_for_version(&root, 7));
        }
    }

    #[test]
    fn directory_field_domains_distinguish_single_characters_from_wildcards() {
        for pat in ["[!z-*]", "[!z-a]", "[!z-][-A]*", "[!*]", "[!*/]", "[!z-*]?"] {
            let negative = format!("name != '{pat}'");
            let positive = format!("path == '{pat}'");
            for f in [
                filter(Some("path == keep"), Some(&negative)),
                filter(Some(&positive), Some("type == dir")),
            ] {
                assert_eq!(f.selection_key(), &key_for_version(&f, 7), "{pat}");
                assert_eq!(
                    decide(&f, "drop", EntryKind::Directory, None, None),
                    (false, false, false),
                    "{pat}"
                );
            }
        }
        for pat in ["[!z-*]*", "*[!z-*]", "**/[!z-a]*"] {
            let f = filter(Some("path == keep"), Some(&format!("name != '{pat}'")));
            let version = if cfg!(windows) { 7 } else { 2 };
            assert_eq!(f.selection_key(), &key_for_version(&f, version), "{pat}");
        }
    }

    #[test]
    fn partial_name_filters_still_isolate_changed_counts() {
        for pattern in ["?", "*??", "?*?", "*a*", "[!x]*", "a*", "*.txt"] {
            for (include, exclude) in [
                (format!("path == '{pattern}'"), "type == dir".to_owned()),
                (
                    "path == keep".to_owned(),
                    format!("path != '{pattern}' and type == dir"),
                ),
            ] {
                let f = filter(Some(&include), Some(&exclude));
                assert_eq!(
                    f.selection_key(),
                    &key_for_version(&f, 7),
                    "{include} {exclude}"
                );
            }
        }
    }

    const FIXED: u8 = if cfg!(windows) { 13 } else { 8 };
    const NEGATED_FIXED: u8 = if cfg!(windows) { 13 } else { 9 };

    #[test]
    fn recursive_directory_effects_preserve_unaffected_checkpoints() {
        for (include, exclude, version) in [
            ("path == '**/keep'", "type == dir", 2),
            ("path == '**/keep' or path == logs", "type == dir", 5),
            ("path == keep", "path == '**/drop'", 2),
            ("path == keep", "path == '**/drop' or type == symlink", 5),
            ("path == keep", "path == '**/drop' and type == dir", 7),
            ("path == keep", "path == '**/drop' or type == dir", 7),
            ("path == keep", "path != '**/drop'", 7),
            ("path != '*'", "path == '**/drop'", 7),
            ("path == keep", "path == 'drop/**/other'", FIXED),
        ] {
            let f = filter(Some(include), Some(exclude));
            assert_eq!(
                f.selection_key(),
                &key_for_version(&f, version),
                "{include} {exclude}"
            );
        }
    }

    #[test]
    fn prefix_versions_require_a_live_directory_branch() {
        for (include, exclude, version) in [
            ("name != skip", "type == file and path != 'keep/5'", FIXED),
            ("name != skip", "path != 'keep/5' and type == file", FIXED),
            (
                "name != skip",
                "type == file and path == keep and dir_date == 20240101",
                6,
            ),
            (
                "name != skip",
                "dir_date == 20240101 and path == keep and type != dir",
                6,
            ),
            (
                "name != skip",
                "(path != 'keep/5' and type == file) or name == a",
                FIXED,
            ),
            (
                "name != skip",
                "(type == file or type == symlink) and path != 'keep/5'",
                FIXED,
            ),
            (
                "name != skip",
                "type == dir and path != 'keep/5'",
                NEGATED_FIXED,
            ),
            (
                "name != skip",
                "type == file or path != 'keep/5'",
                NEGATED_FIXED,
            ),
            (
                "path == '/'",
                "path == '/' and dir_date == 20240101 and type == file",
                9,
            ),
        ] {
            let f = filter(Some(include), Some(exclude));
            assert_eq!(
                f.selection_key(),
                &key_for_version(&f, version),
                "{include} {exclude}"
            );
        }
    }

    #[test]
    fn directory_effects_bind_only_progress_with_different_semantics() {
        for (include, exclude, version) in [
            ("path == keep", "path != keep", 2),
            ("path == keep", "path == drop", 2),
            (
                "path == keep or path == logs",
                "path != keep or type == symlink",
                5,
            ),
            ("path == keep", "type == file or path != keep", 5),
            ("path == keep", "path != keep and type == file", 4),
            ("path == keep", "path != keep and type == dir", 7),
            ("path == keep", "type == dir and path != keep", 7),
            ("path == keep", "path != keep or type == dir", 7),
            ("path == keep", "path != '**/keep'", 7),
            ("path == keep", "type == dir or path == '/'", 5),
            ("path == keep", "path != '/' and name == drop", 4),
            ("path == '/'", "type == dir", 2),
            ("path != '*'", "path == drop", 7),
            (
                "path == '/'",
                "path == '/' and dir_date == 20240101 and name == never",
                9,
            ),
            ("path == keep", "path == keep and dir_date == 20240101", 9),
            (
                "type == dir",
                "path != 'a/x/*' and dir_date == 20240101",
                NEGATED_FIXED,
            ),
            ("type == dir", "path != '*/a'", NEGATED_FIXED),
            (
                "type == dir",
                "path == 'a/x/*' and dir_date == 20240101",
                FIXED,
            ),
            ("type == dir", "path != keep and dir_date == 20240101", 6),
            (
                "type == dir",
                "path != 'keep/**/c' and dir_date == 20240101",
                NEGATED_FIXED,
            ),
            (
                "type == dir",
                "path != '**/keep' and dir_date == 20240101",
                6,
            ),
        ] {
            let f = filter(Some(include), Some(exclude));
            assert_eq!(
                f.selection_key(),
                &key_for_version(&f, version),
                "{include} {exclude}"
            );
        }
    }

    #[test]
    fn selection_keys_follow_the_affected_expression_shapes() {
        for (include, exclude, version) in [
            (None, None, 2),
            (
                Some("path == keep"),
                Some("type == file and name == '*.tmp'"),
                2,
            ),
            (
                Some("path == keep"),
                Some("name == '*.tmp' and type == file"),
                2,
            ),
            (Some("path == keep"), Some("type != dir"), 2),
            (
                Some("path == keep or path == logs"),
                Some("type == symlink or type == file"),
                5,
            ),
            (Some("path == keep"), Some("type == dir or name == tmp"), 7),
            (
                Some("path == keep"),
                Some("type == file or path == 'keep/tmp'"),
                FIXED,
            ),
            (
                Some("path == keep"),
                Some("type == file and modified == 19700101"),
                7,
            ),
            (Some("path == '**/c'"), None, 2),
            (None, Some("path != '**/c'"), 4),
            (Some("path == 'a/b'"), None, FIXED),
            (Some("path == 'a/*/*/c' or path == x"), None, FIXED),
            (
                Some("path == 'a//b/c' or path == x"),
                Some("name == b"),
                FIXED,
            ),
            (Some("modified > 7d"), None, 2),
            (None, Some("size > 10"), 2),
            (Some("name == a or type == file"), Some("path == tmp"), 2),
            (Some("path == k and name == a"), None, 2),
            (None, Some("modified > 7d and name == '*.tmp'"), 3),
            (Some("name == k"), Some("modified > 7d"), 3),
            (Some("path == k"), Some("modified > 7d"), 7),
            (Some("modified == 00010101"), None, 7),
            (None, Some("modified != 19700101"), 7),
            (Some("modified >= 19691231"), None, 2),
            (Some("modified == 19700102"), None, 2),
            (None, Some("modified == 20240101"), 3),
            (Some("path == k"), Some("name == tmp"), 7),
            (
                Some("path == k and dir_date >= 20200101"),
                Some("name == tmp"),
                5,
            ),
            (Some("type == file"), Some("dir_date == 20240101"), 6),
            (Some("name == a and path == k"), None, 2),
            (Some("path == other or name == a"), None, 5),
            (Some("name == a or dir_date <= 20240301"), None, 5),
            (Some("dir_date <= 20240301"), None, 5),
            (None, Some("dir_date == 20240301"), 6),
            (Some("path == '[!/]*/*.rs'"), None, FIXED),
            (None, Some("path != '[!/]*/*.rs'"), NEGATED_FIXED),
            (Some("(name == a and path == k) or path == logs"), None, 6),
            (
                Some("name == a or (type == dir and (path == k or path == logs))"),
                None,
                6,
            ),
            (Some("path == k or (name == a and type == dir)"), None, 5),
            (None, Some("name == k or path == k"), 5),
            (None, Some("path != 'keep/**/c'"), FIXED),
            (None, Some("type == dir and path == keep"), 4),
            (Some("name == a or path == other"), Some("modified > 7d"), 5),
            (None, Some("modified > 7d or (name == k and path == k)"), 5),
        ] {
            let f = filter(include, exclude);
            assert_eq!(
                f.selection_key(),
                &key_for_version(&f, version),
                "{include:?} {exclude:?}"
            );
        }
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
