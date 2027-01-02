//! DSL filtering through the real Local backend and both traversal schedulers.

use std::io;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use filetime::{FileTime, set_file_mtime};

use crate::filter::parse_filter_expression;
use crate::model::{
    EntryKind, MetadataRequirements, ObservationMode, ObservationPlan, StoragePath,
};
use crate::storage::backends::local::test_traversal_storage;
use crate::time_util::now_secs;
use crate::traversal::{
    Checkpoint, Resumable, ResumeRefusal, StorageTraversalSource, TraversalCandidate,
    TraversalDecision, TraversalFilter, TraversalItem, TraversalOrder, TraversalOutcome,
    TraversalRequest, TraversalSource, TraversalTerminalFailure,
};
use crate::{AssertTestValue, DslTraversalFilter};

struct Scan {
    paths: Vec<String>,
    saved: Vec<(Vec<String>, Checkpoint)>,
    outcome: Result<TraversalOutcome, TraversalTerminalFailure>,
}

async fn scan(root: &Path, request: TraversalRequest) -> io::Result<Scan> {
    let mut traversal_completed = Vec::new();
    let (storage, _, _) = test_traversal_storage(root, "local-filter-test")
        .map_err(|error| io::Error::other(error.to_string()))?;
    let source = StorageTraversalSource::new(&storage).map_err(io::Error::other)?;
    let mut session = source.traverse(request);
    let mut paths = Vec::new();
    let mut saved = Vec::new();
    while let Some(item) = session.next_item(&mut traversal_completed).await {
        match item {
            TraversalItem::ConsumerEntry(_) | TraversalItem::SubtreeReady(_) => {
                panic!("ordinary scan emitted consumer work")
            }
            TraversalItem::Entry(entry) => paths.push(entry.path().as_str().to_owned()),
            TraversalItem::Checkpoint(checkpoint) => saved.push((paths.clone(), *checkpoint)),
            TraversalItem::DirectoryListed(_)
            | TraversalItem::DirectoryStatistics(_)
            | TraversalItem::Resumed(_) => {}
            TraversalItem::ObservationFailure(failure) => {
                panic!("unexpected observation failure: {failure:?}")
            }
            TraversalItem::Failure(failure) => panic!("unexpected failure: {failure:?}"),
        }
    }
    paths.sort();
    Ok(Scan {
        paths,
        saved,
        outcome: session.finish().await,
    })
}

fn request(order: TraversalOrder, include: &str, exclude: Option<&str>) -> TraversalRequest {
    TraversalRequest::new(StoragePath::root())
        .order(order)
        .filter(Arc::new(
            DslTraversalFilter::parse(Some(include), exclude).assert_value("filter"),
        ))
}

fn assert_completed(scan: &Scan) {
    let Ok(TraversalOutcome::Completed(completion)) = &scan.outcome else {
        panic!("{:?}", scan.outcome);
    };
    assert!(completion.totals.is_balanced());
    super::assert_session_paths(&scan.paths, completion.totals.emitted);
}

#[tokio::test]
async fn lisa3849_excluded_files_stay_excluded_under_a_matched_directory() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    std::fs::create_dir_all(root.path().join("k/sub"))?;
    for name in ["k/123.txt", "k/sub/123.txt", "k/sub/top.txt", "outside.txt"] {
        std::fs::write(root.path().join(name), b"value")?;
    }
    for order in [TraversalOrder::Blocks, TraversalOrder::Unordered] {
        let scan = scan(
            root.path(),
            request(order, "path == k", Some("name == 123.txt")),
        )
        .await?;
        assert_completed(&scan);
        assert_eq!(scan.paths, ["k", "k/sub", "k/sub/top.txt"], "{order:?}");
    }
    Ok(())
}

#[tokio::test]
async fn globstar_ancestor_matching_keeps_allowed_descendants_in_both_orders() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    std::fs::create_dir_all(root.path().join("k/a/sub"))?;
    for name in [
        "k/a/allowed",
        "k/a/blocked",
        "k/a/sub/allowed",
        "k/a/sub/blocked",
    ] {
        std::fs::write(root.path().join(name), b"value")?;
    }
    for include in ["path == 'k/**/a'", "path == 'k/**/**/a'", "path == '**/a'"] {
        for order in [TraversalOrder::Blocks, TraversalOrder::Unordered] {
            let scan = scan(
                root.path(),
                request(order, include, Some("name == blocked")),
            )
            .await?;
            assert_completed(&scan);
            assert_eq!(
                scan.paths,
                ["k/a", "k/a/allowed", "k/a/sub", "k/a/sub/allowed"],
                "{order:?}: {include}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn negative_path_rechecks_the_wildcard_suffix_in_both_orders() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    std::fs::create_dir_all(root.path().join("k/a"))?;
    for name in ["k/a/blocked", "k/a/allowed"] {
        std::fs::write(root.path().join(name), b"value")?;
    }
    for order in [TraversalOrder::Blocks, TraversalOrder::Unordered] {
        let scan = scan(root.path(), request(order, "path != 'k/**/blocked'", None)).await?;
        assert_completed(&scan);
        assert_eq!(scan.paths, ["k/a", "k/a/allowed"], "{order:?}");
    }
    Ok(())
}

#[tokio::test]
async fn mixed_or_preserves_path_inheritance_and_the_other_branch() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    std::fs::create_dir(root.path().join("k"))?;
    for name in ["k/plain.txt", "outside.pdf", "outside.txt"] {
        std::fs::write(root.path().join(name), b"value")?;
    }
    for order in [TraversalOrder::Blocks, TraversalOrder::Unordered] {
        let scan = scan(
            root.path(),
            request(order, "path == k or name == '*.pdf'", None),
        )
        .await?;
        assert_completed(&scan);
        assert_eq!(scan.paths, ["k", "k/plain.txt", "outside.pdf"], "{order:?}");
    }
    Ok(())
}

#[tokio::test]
async fn nested_date_directories_are_filtered_by_their_own_dates() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    std::fs::create_dir_all(root.path().join("20240101/20240501"))?;
    std::fs::create_dir(root.path().join("20240101/misc"))?;
    for name in [
        "20240101/20240501/blocked",
        "20240101/misc/keep",
        "20240101/readme",
    ] {
        std::fs::write(root.path().join(name), b"value")?;
    }
    for order in [TraversalOrder::Blocks, TraversalOrder::Unordered] {
        let scan = scan(root.path(), request(order, "dir_date <= 20240301", None)).await?;
        assert_completed(&scan);
        assert_eq!(
            scan.paths,
            [
                "20240101",
                "20240101/misc",
                "20240101/misc/keep",
                "20240101/readme"
            ]
        );
    }
    Ok(())
}

#[tokio::test]
async fn modified_conditions_are_applied_to_each_descendant() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    std::fs::create_dir(root.path().join("k"))?;
    std::fs::write(root.path().join("k/old"), b"old")?;
    std::fs::write(root.path().join("k/new"), b"new")?;
    let old = FileTime::from_unix_time(now_secs() - 30 * 86_400, 0);
    set_file_mtime(root.path().join("k/old"), old)?;
    set_file_mtime(root.path().join("k"), old)?;
    for order in [TraversalOrder::Blocks, TraversalOrder::Unordered] {
        let request = request(order, "path == k and modified > 7d", None).observation_plan(
            ObservationPlan::default().with_timestamps(ObservationMode::InlineOnly),
        );
        let scan = scan(root.path(), request).await?;
        assert_completed(&scan);
        assert_eq!(scan.paths, ["k", "k/old"], "{order:?}");
    }
    Ok(())
}

fn anchored_request(order: TraversalOrder, epoch: i64) -> TraversalRequest {
    request(order, "modified < 7d", None)
        .filter(Arc::new(
            DslTraversalFilter::parse(Some("modified < 7d"), None)
                .assert_value("filter")
                .with_time_anchor(epoch),
        ))
        .observation_plan(ObservationPlan::default().with_timestamps(ObservationMode::InlineOnly))
        .resumable(Resumable::On {
            every: Duration::ZERO,
        })
}

#[tokio::test]
async fn fixed_windows_select_real_files_and_refuse_checkpoints_from_another_window()
-> io::Result<()> {
    let root = tempfile::tempdir()?;
    std::fs::write(root.path().join("payload"), b"window-bound")?;
    set_file_mtime(
        root.path().join("payload"),
        FileTime::from_unix_time(10 * 86_400, 0),
    )?;
    for order in [TraversalOrder::Blocks, TraversalOrder::Unordered] {
        let first = scan(root.path(), anchored_request(order, 16 * 86_400)).await?;
        assert_completed(&first);
        assert_eq!(first.paths, ["payload"]);
        assert_ne!(first.saved, [] as [(Vec<String>, Checkpoint); 0]);
        let later = scan(root.path(), anchored_request(order, 18 * 86_400)).await?;
        assert_completed(&later);
        assert_eq!(later.paths, [] as [String; 0]);
        for (_, checkpoint) in first.saved {
            let resumed = scan(
                root.path(),
                anchored_request(order, 18 * 86_400).resume_from(checkpoint),
            )
            .await?;
            assert_eq!(resumed.paths, [] as [String; 0]);
            assert_eq!(
                resumed.outcome,
                Err(TraversalTerminalFailure::Resume(ResumeRefusal::Mismatch))
            );
        }
    }
    Ok(())
}

/// Replays the old adapter's key and path-admission behavior to create pre-fix checkpoints.
#[derive(Debug)]
struct LegacyDslFilter {
    filter: DslTraversalFilter,
    key: Vec<u8>,
}

impl LegacyDslFilter {
    fn new() -> Self {
        let include = Some(parse_filter_expression("path == k").assert_value("include"));
        let exclude = Some(parse_filter_expression("name == 123.txt").assert_value("exclude"));
        let mut hasher = blake3::Hasher::new_derive_key("data-mover DSL traversal filter");
        hasher.update(format!("{include:?}").as_bytes());
        hasher.update(&[0]);
        hasher.update(format!("{exclude:?}").as_bytes());
        Self {
            filter: DslTraversalFilter::new(include, exclude),
            key: hasher.finalize().as_bytes().to_vec(),
        }
    }
}

impl TraversalFilter for LegacyDslFilter {
    fn required_metadata(&self) -> MetadataRequirements {
        self.filter.required_metadata()
    }

    fn decide(&self, candidate: &TraversalCandidate<'_>) -> TraversalDecision {
        let mut decision = self.filter.decide(candidate);
        if candidate.kind == EntryKind::Directory && decision.emit {
            decision.filter_children = false;
        }
        decision
    }

    fn resume_key(&self) -> Option<Vec<u8>> {
        Some(self.key.clone())
    }
}

#[tokio::test]
async fn old_dsl_checkpoints_are_refused_before_their_unfiltered_frontier_is_used() -> io::Result<()>
{
    let root = tempfile::tempdir()?;
    std::fs::create_dir(root.path().join("k"))?;
    std::fs::write(root.path().join("k/123.txt"), b"excluded")?;
    for order in [TraversalOrder::Blocks, TraversalOrder::Unordered] {
        let legacy = request(order, "path == k", Some("name == 123.txt"))
            .filter(Arc::new(LegacyDslFilter::new()))
            .resumable(Resumable::On {
                every: Duration::ZERO,
            });
        let old = scan(root.path(), legacy).await?;
        assert_completed(&old);
        assert!(old.paths.iter().any(|path| path == "k/123.txt"));
        assert_ne!(old.saved, [] as [(Vec<String>, Checkpoint); 0]);
        for (_, checkpoint) in old.saved {
            let resumed = scan(
                root.path(),
                request(order, "path == k", Some("name == 123.txt")).resume_from(checkpoint),
            )
            .await?;
            assert_eq!(resumed.paths, [] as [String; 0]);
            assert_eq!(
                resumed.outcome,
                Err(TraversalTerminalFailure::Resume(ResumeRefusal::Mismatch))
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn current_dsl_checkpoints_resume_without_losing_entries_or_bypassing_excludes()
-> io::Result<()> {
    let root = tempfile::tempdir()?;
    std::fs::create_dir_all(root.path().join("k/sub"))?;
    for name in ["k/123.txt", "k/sub/123.txt", "k/sub/top.txt"] {
        std::fs::write(root.path().join(name), b"value")?;
    }
    for order in [TraversalOrder::Blocks, TraversalOrder::Unordered] {
        let make = || request(order, "path == k", Some("name == 123.txt"));
        let full = scan(
            root.path(),
            make().resumable(Resumable::On {
                every: Duration::ZERO,
            }),
        )
        .await?;
        assert_completed(&full);
        assert_eq!(full.paths, ["k", "k/sub", "k/sub/top.txt"]);
        assert_ne!(full.saved, [] as [(Vec<String>, Checkpoint); 0]);
        for (mut delivered, checkpoint) in full.saved {
            let resumed = scan(root.path(), make().resume_from(checkpoint)).await?;
            assert_completed(&resumed);
            assert!(resumed.paths.iter().all(|path| !path.ends_with("/123.txt")));
            delivered.extend(resumed.paths);
            delivered.sort();
            delivered.dedup();
            assert_eq!(delivered, full.paths, "{order:?}");
        }
    }
    Ok(())
}

fn recorded_key(hex: &str) -> [u8; 32] {
    *blake3::Hash::from_hex(hex)
        .assert_value("recorded selection key")
        .as_bytes()
}

// Independent captures from d59faa76. The last row exercises the same
// expression as the first with an intermediate, tagged d3a01187 key.
const REJECTED_KEYS: &[(&str, Option<&str>, &str)] = &[
    (
        "(name == a or path == other) and path == 'keep/a'",
        None,
        "7251e4f985e70f20d3e735aae5f2a26f02ed221d04250663171257731b1f4aeb",
    ),
    (
        "type == file and (path == keep or path == logs)",
        None,
        "599111bae55f50809b52b799b6d48285c73af3014f0f88e02cb57ed968b9506f",
    ),
    (
        "path == other or name == a",
        None,
        "77798d16ab8d0a60ea1b8378bdd3ec69f7a7c8979596d8e934cd908dbeefc42a",
    ),
    (
        "(name == a or path == other) and path != drop",
        None,
        "b8551e93e11aa711b36bfd4e4bd42ad5a2c6575707c4f72f10a5761f5eb302c5",
    ),
    (
        "path == 'a/*/*/c' or name == a",
        None,
        "408695bbee31b44d55a3fc9de1ff21059664207fd2b93fde125f329b6881e7ca",
    ),
    (
        "path == 'a//b/c' or path == 'keep/a'",
        Some("name == b"),
        "7b9aaa1de894a7edea48a4882879a78ddfea168fe68289c9684d2966132a5c4a",
    ),
    (
        "modified != 00010101 and type == file",
        None,
        "7774bac34d50e5729335d53475fc2c9b5787b310dc4308ea02f54b21629d103e",
    ),
    (
        "type == file",
        Some("modified == 19700101"),
        "d5f7f9d3841abd236af701051490600b97d1b605f5930704a643f07b8a74da90",
    ),
    (
        "(name == a and path == keep) or path == logs",
        Some("path == drop and type == dir"),
        "6d8c8986682b8f5540642c6d31cfe8ea0fead803571507b2dc471508d159df6e",
    ),
    (
        "path == other or name == a",
        Some("modified > 7d and type == dir"),
        "b21bba2c860f947cb687bcab0e58b5a2d8ad03e7c38834e2cf583dbc2d457820",
    ),
    (
        "dir_date <= 20240301 and name == a",
        Some("path == keep and type == dir"),
        "40f628fa93385be87048ad1c14bfe2bba9db85211461c9003e168254530cac6e",
    ),
    (
        "dir_date <= 20240301 and name == a",
        None,
        "fc30c59fe61a8485414bcfa2fa7e1cf4319a9ceef409d588e2c8c8384d2106e7",
    ),
    (
        "path == '[!/]*/*' or path == other",
        None,
        "43108300e38f07fb5b57cf82700a1db6ad21374a65f21c67754a21f867e0f676",
    ),
    (
        "(name == a and path == keep) or path == logs",
        None,
        "40444ada1477fb0355d16e3fdd3102bd117d9e6a600303b5a5ce147d9e6ea793",
    ),
    (
        "name == a",
        Some("name == k or (dir_date <= 20240301 and path == calendar)"),
        "bacd5b8f3e905ce9de91d9049e4b8e4d215175de1fe3ed69c86cbd30f9a4137a",
    ),
    (
        "(name == a or path == other) and path == 'keep/a'",
        None,
        "d8d6732eedf4c4683a2e703ef832b122659a29a4fadaa18b3188192cb8789c38",
    ),
];

#[tokio::test]
async fn old_checkpoints_cannot_skip_a_previously_pruned_subtree() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    std::fs::create_dir(root.path().join("keep"))?;
    std::fs::write(root.path().join("keep/a"), b"payload")?;
    for order in [TraversalOrder::Blocks, TraversalOrder::Unordered] {
        for &(include, exclude, original) in REJECTED_KEYS {
            let make = || {
                DslTraversalFilter::parse(Some(include), exclude)
                    .assert_value("filter")
                    .with_time_anchor(1_800_000_010)
            };
            let request = |filter| {
                TraversalRequest::new(StoragePath::root())
                    .order(order)
                    .filter(Arc::new(filter))
                    .observation_plan(
                        ObservationPlan::default().with_timestamps(ObservationMode::InlineOnly),
                    )
            };
            let mut old = make();
            old.selection_key = recorded_key(original);
            let scan_before = scan(
                root.path(),
                request(old).resumable(Resumable::On {
                    every: Duration::ZERO,
                }),
            )
            .await?;
            assert_completed(&scan_before);
            let (_, checkpoint) = scan_before
                .saved
                .into_iter()
                .next()
                .ok_or_else(|| io::Error::other("missing checkpoint"))?;
            let resumed = scan(root.path(), request(make()).resume_from(checkpoint)).await?;
            assert_eq!(resumed.paths, [] as [String; 0]);
            assert_eq!(
                resumed.outcome,
                Err(TraversalTerminalFailure::Resume(ResumeRefusal::Mismatch))
            );
            let fresh = scan(root.path(), request(make())).await?;
            assert_completed(&fresh);
            assert_eq!(fresh.paths, ["keep/a"]);
        }
    }
    Ok(())
}

#[tokio::test]
async fn root_inheritance_is_independent_of_date_short_circuiting() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    std::fs::create_dir_all(root.path().join("20240501/sub"))?;
    std::fs::write(root.path().join("20240501/sub/keep.txt"), b"x")?;
    std::fs::create_dir_all(root.path().join("20240501/20240101/20240601"))?;
    for order in [TraversalOrder::Blocks, TraversalOrder::Unordered] {
        for rule in [
            "path == '/' and dir_date == 20240101",
            "dir_date == 20240101 and path == '///'",
        ] {
            for (exclude, blocked) in [
                (format!("({rule}) and name == never"), false),
                (rule.to_owned(), true),
            ] {
                let make = || {
                    request(order, "path == '/'", Some(&exclude)).resumable(Resumable::On {
                        every: Duration::ZERO,
                    })
                };
                let mut expected = vec!["20240501"];
                if !blocked {
                    expected.extend([
                        "20240501/sub",
                        "20240501/20240101",
                        "20240501/20240101/20240601",
                        "20240501/sub/keep.txt",
                    ]);
                }
                expected.sort_unstable();
                let full = scan(root.path(), make()).await?;
                assert_completed(&full);
                assert_eq!(full.paths, expected, "{order:?} {exclude}");
                assert_ne!(full.saved, [] as [(Vec<String>, Checkpoint); 0]);
                for (mut prior, ck) in full.saved {
                    let rest = scan(root.path(), make().resume_from(ck)).await?;
                    assert_completed(&rest);
                    prior.extend(rest.paths);
                    prior.sort();
                    prior.dedup();
                    assert_eq!(prior, expected, "{order:?} {exclude}");
                }
            }
        }
    }
    Ok(())
}

async fn check_progress(
    root: &Path,
    order: TraversalOrder,
    before: DslTraversalFilter,
    after: DslTraversalFilter,
    expected: Option<&[&str]>,
) -> io::Result<()> {
    let request = |filter| {
        TraversalRequest::new(StoragePath::root())
            .order(order)
            .filter(filter)
    };
    let old = scan(
        root,
        request(Arc::new(before)).resumable(Resumable::On {
            every: Duration::ZERO,
        }),
    )
    .await?;
    assert_completed(&old);
    assert_ne!(old.saved, [] as [(Vec<String>, Checkpoint); 0]);
    let after = Arc::new(after);
    for (mut prefix, checkpoint) in old.saved {
        let resumed = scan(root, request(after.clone()).resume_from(checkpoint)).await?;
        if let Some(paths) = expected {
            assert_completed(&resumed);
            prefix.extend(resumed.paths);
            prefix.sort();
            prefix.dedup();
            assert_eq!(prefix, paths);
        } else {
            assert_eq!(resumed.paths, [] as [String; 0]);
            assert_eq!(
                resumed.outcome,
                Err(TraversalTerminalFailure::Resume(ResumeRefusal::Mismatch))
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn glob_separator_refuses_foreign_and_untagged_progress_in_both_directions() -> io::Result<()>
{
    let root = tempfile::tempdir()?;
    std::fs::create_dir(root.path().join("keep"))?;
    std::fs::write(root.path().join("keep/test.log"), b"1")?;
    let make = || DslTraversalFilter::parse(Some("name == '*.log'"), None).assert_value("filter");
    for order in [TraversalOrder::Blocks, TraversalOrder::Unordered] {
        // Untagged mainline, then v15 from the opposite separator model.
        let foreign = if cfg!(windows) {
            "9c13a2d085c7fb6a7dfb609bc293e2805bbda0928abe89f2602433b0415fb386"
        } else {
            "1eb8790a46a218a2f29c1768b006d1eaa108b6298f77c744bb138b6e214cb368"
        };
        for original in [super::recorded::LOG_NAMES, foreign] {
            let other = || {
                let mut f = make();
                f.selection_key = recorded_key(original);
                f
            };
            check_progress(root.path(), order, other(), make(), None).await?;
            check_progress(root.path(), order, make(), other(), None).await?;
        }
        check_progress(root.path(), order, make(), make(), Some(&["keep/test.log"])).await?;
    }
    Ok(())
}

#[tokio::test]
async fn selection_keys_follow_directory_short_circuit_across_mainline_progress() -> io::Result<()>
{
    let root = tempfile::tempdir()?;
    for name in ["keep", "drop/sub"] {
        let dir = root.path().join(name);
        std::fs::create_dir_all(&dir)?;
        std::fs::write(dir.join("pass"), b"1")?;
    }
    for order in [TraversalOrder::Blocks, TraversalOrder::Unordered] {
        let kept = &["keep/pass"][..];
        let others = &["drop", "drop/sub", "drop/sub/pass", "keep"][..];
        let under_keep = &["drop", "drop/sub", "keep", "keep/pass"][..];
        for (include, exclude, original, expected) in [
            (
                Some("path != keep"),
                "path == keep or type == dir",
                "c98dde80ca3dd09e310f49c872c0229738a44065a0f2f40aa7be2568cf262860",
                Some(&["drop/sub/pass"][..]),
            ),
            (
                Some("path == keep"),
                "path != keep or type == dir",
                "8a93ced0aab315accb9a02a05312d9d93837de7c97b514feb0a048d239fb3bc9",
                Some(kept),
            ),
            (
                Some("type == file and path == keep"),
                "type == dir",
                super::recorded::INCLUDE_FILE_THEN_KEEP,
                Some(kept),
            ),
            (
                Some("path == keep and type == file"),
                "type == dir",
                super::recorded::INCLUDE_KEEP_THEN_FILE,
                None,
            ),
            (
                None,
                "type == file and path == keep",
                super::recorded::EXCLUDE_FILES_UNDER_KEEP,
                Some(others),
            ),
            (
                None,
                "type == file and path != keep",
                super::recorded::EXCLUDE_FILES_OUTSIDE_KEEP,
                Some(under_keep),
            ),
            (
                Some("name == '' and path == keep"),
                "type == dir",
                super::recorded::INCLUDE_EMPTY_NAME_THEN_KEEP,
                Some(&[][..]),
            ),
            (
                None,
                "path == keep and type == dir",
                super::recorded::EXCLUDE_KEEP_THEN_DIR,
                None,
            ),
        ] {
            let make = || DslTraversalFilter::parse(include, Some(exclude)).assert_value("filter");
            let original_filter = || {
                let mut before = make();
                before.selection_key = recorded_key(original);
                before
            };
            check_progress(root.path(), order, original_filter(), make(), expected).await?;
            check_progress(root.path(), order, make(), original_filter(), expected).await?;
        }
    }
    Ok(())
}
