//! DSL filtering through the real Local backend and both traversal schedulers.

use std::io;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use filetime::{FileTime, set_file_atime, set_file_mtime};

use crate::filter::parse_filter_expression;
use crate::model::{
    EntryKind, MetadataRequirements, ObservationMode, ObservationPlan, StoragePath,
};
use crate::storage::backends::local::test_traversal_storage;
use crate::time_util::now_secs;
use crate::traversal::{
    Checkpoint, Resumable, ResumeRefusal, ScanTotals, StorageTraversalSource, TraversalCandidate,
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

fn assert_completed(scan: &Scan) -> ScanTotals {
    let Ok(TraversalOutcome::Completed(done)) = scan.outcome else {
        panic!("unexpected outcome: {:?}", scan.outcome);
    };
    assert!(done.totals.is_balanced());
    assert_eq!(done.totals.emitted, scan.paths.len() as u64);
    done.totals
}

fn assert_resumed_paths(
    order: TraversalOrder,
    mut prefix: Vec<String>,
    resumed: Scan,
    expected: &[String],
) {
    assert_completed(&resumed);
    prefix.extend(resumed.paths);
    prefix.sort();
    // Blocks checkpoints confirm complete blocks. Only Unordered can replay entries.
    if order == TraversalOrder::Unordered {
        prefix.dedup();
    }
    assert_eq!(prefix, expected, "{order:?}");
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
async fn negative_path_excludes_recheck_globstar_descendants_on_resume() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    let dir = root.path().join("k/a");
    std::fs::create_dir_all(&dir)?;
    let now = now_secs();
    let old = FileTime::from_unix_time(now - 60 * 86_400, 0);
    for name in ["keep", "drop"] {
        let file = dir.join(name);
        std::fs::write(&file, b"old")?;
        set_file_atime(&file, old)?;
    }
    for order in [TraversalOrder::Blocks, TraversalOrder::Unordered] {
        for exclude in [
            "accessed < 7d or path != 'k/**/keep'",
            "path != 'k/**/keep' or accessed < 7d",
            "type == dir or path != 'k/**/keep'",
            "type == dir or (path == k and path != 'k/**/keep')",
            "(path != 'k/**/keep' and path == k) or type == dir",
            "type == dir or path == 'k/a/drop'",
        ] {
            let make = || anchored_filters(order, now, None, Some(exclude));
            let full = scan(root.path(), make()).await?;
            let totals = assert_completed(&full);
            assert_eq!(full.paths, ["k/a/keep"], "{order:?}: {exclude}");
            assert_eq!((totals.listed, totals.pruned_dirs), (4, 0));
            assert!(full.saved.iter().any(|(seen, _)| seen.is_empty()));
            for (delivered, checkpoint) in full.saved {
                let resumed = scan(root.path(), make().resume_from(checkpoint)).await?;
                assert_resumed_paths(order, delivered, resumed, &full.paths);
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn path_or_prunes_disjoint_prefixes_but_keeps_possible_globstar_matches() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    std::fs::create_dir_all(root.path().join("x/y"))?;
    std::fs::write(root.path().join("x/y/recent"), b"recent")?;
    for order in [TraversalOrder::Blocks, TraversalOrder::Unordered] {
        for include in [
            "path == k or path == j",
            "path == k or path == j/p",
            "path == j/p or path == k",
            "path == k or path == 'j/**'",
            "path == 'j/**' or path == k",
        ] {
            let result = scan(root.path(), request(order, include, None)).await?;
            let totals = assert_completed(&result);
            assert_eq!(result.paths, Vec::<String>::new(), "{order:?}: {include}");
            assert_eq!(
                (totals.listed, totals.pruned_dirs),
                (1, 1),
                "{order:?}: {include}"
            );
        }
        let include = "path == k or path == '**/recent'";
        let result = scan(root.path(), request(order, include, None)).await?;
        let totals = assert_completed(&result);
        assert_eq!((totals.listed, totals.pruned_dirs), (3, 0));
        assert_eq!(result.paths, ["x/y/recent"], "{order:?}: {include}");
    }
    Ok(())
}

#[tokio::test]
async fn nested_and_preserves_the_path_constraint_when_an_or_branch_misses() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    for name in ["j", "k", "x"] {
        let dir = root.path().join(name);
        std::fs::create_dir(&dir)?;
        std::fs::write(dir.join("recent"), b"recent")?;
    }
    let now = now_secs();
    let old = FileTime::from_unix_time(now - 30 * 86_400, 0);
    for order in [TraversalOrder::Blocks, TraversalOrder::Unordered] {
        for include in [
            "path == k or (accessed < 7d and path == j)",
            "path == k or (path == j and accessed < 7d)",
            "(accessed < 7d and path == j) or path == k",
            "path == k or (path == '**/recent' and path == j)",
            "path == k or (path == j and path == '**/recent')",
        ] {
            // j must be hidden but scanned. x must be pruned, even with a recent child.
            for dir in ["j", "x"] {
                set_file_atime(root.path().join(dir), old)?;
            }
            let result = scan(root.path(), anchored_request(order, now, include)).await?;
            let totals = assert_completed(&result);
            assert_eq!(
                result.paths,
                ["j/recent", "k", "k/recent"],
                "{order:?}: {include}"
            );
            assert_eq!(
                (totals.listed, totals.pruned_dirs),
                (5, 1),
                "{order:?}: {include}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn year_zero_dates_select_the_same_tree_across_checkpoints() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    for day in ["0000-02-28", "0000-02-29", "0000-03-01"] {
        let dir = root.path().join(day);
        std::fs::create_dir(&dir)?;
        std::fs::write(dir.join("file"), b"test")?;
    }
    for order in [TraversalOrder::Blocks, TraversalOrder::Unordered] {
        for include in [
            "dir_date == '0000-02-29'",
            "name == pick or dir_date == '0000-02-29T12:00:00'",
            "dir_date > '0000-02-28' and dir_date < '0000-03-01'",
        ] {
            let make = || anchored_filters(order, 0, Some(include), None);
            let full = scan(root.path(), make()).await?;
            assert_completed(&full);
            assert_eq!(full.paths, ["0000-02-29", "0000-02-29/file"], "{include}");
            assert_ne!(full.saved, [] as [(Vec<String>, Checkpoint); 0]);
            for (prefix, checkpoint) in full.saved {
                let resumed = scan(root.path(), make().resume_from(checkpoint)).await?;
                assert_resumed_paths(order, prefix, resumed, &full.paths);
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn date_alternative_compares_ancestors_by_utc_day_before_the_epoch() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    for day in ["19691231", "19700101"] {
        let dir = root.path().join(day);
        std::fs::create_dir(&dir)?;
        for name in ["old", "pick"] {
            std::fs::write(dir.join(name), b"payload")?;
        }
    }
    for order in [TraversalOrder::Blocks, TraversalOrder::Unordered] {
        for (op, expected) in [
            (
                "==",
                ["19691231", "19691231/old", "19691231/pick", "19700101/pick"],
            ),
            (
                "!=",
                ["19691231/pick", "19700101", "19700101/old", "19700101/pick"],
            ),
        ] {
            let include = format!("dir_date {op} '1969-12-31T12:00:00' or name == pick");
            let result = scan(root.path(), request(order, &include, None)).await?;
            assert_completed(&result);
            assert_eq!(result.paths, expected, "{order:?}: {include}");
        }
    }
    Ok(())
}

// Reading a directory may refresh its atime. Keep the same tree and clock on every resume.
fn make_date_tree(root: &Path, now: i64) -> io::Result<impl Fn() -> io::Result<()>> {
    let rejected = root.join("20240501");
    let nested = rejected.join("20240101");
    std::fs::create_dir_all(&nested)?;
    let old = FileTime::from_unix_time(now - 30 * 86_400, 0);
    for dir in [&rejected, &nested] {
        std::fs::write(dir.join("old"), b"old")?;
        set_file_atime(dir.join("old"), old)?;
        std::fs::write(dir.join("pick"), b"recent")?;
    }
    Ok(move || {
        set_file_atime(&rejected, old)?;
        set_file_atime(&nested, old)
    })
}

#[tokio::test]
async fn date_branch_stays_rejected_below_a_skipped_directory_even_on_resume() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    let now = now_secs();
    let reset = make_date_tree(root.path(), now)?;
    for order in [TraversalOrder::Blocks, TraversalOrder::Unordered] {
        for include in [
            "dir_date <= 20240301 or accessed < 7d",
            "accessed < 7d or dir_date <= 20240301",
            "dir_date <= 20240301 or name == pick",
            "name == pick or dir_date <= 20240301",
        ] {
            let make = || anchored_request(order, now, include);
            reset()?;
            let full = scan(root.path(), make()).await?;
            let totals = assert_completed(&full);
            assert_eq!(
                (
                    totals.listed,
                    totals.emitted,
                    totals.filtered,
                    totals.pruned_dirs
                ),
                (6, 2, 4, 0)
            );
            assert_eq!(
                full.paths,
                ["20240501/20240101/pick", "20240501/pick"],
                "{order:?}: {include}"
            );
            assert!(
                full.saved
                    .iter()
                    .any(|(seen, _)| seen.len() < full.paths.len())
            );
            for (delivered, checkpoint) in full.saved {
                reset()?;
                let resumed = scan(root.path(), make().resume_from(checkpoint)).await?;
                assert_resumed_paths(order, delivered, resumed, &full.paths);
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn directory_pruning_keeps_outer_date_constraints_on_resume() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    let now = now_secs();
    let old = FileTime::from_unix_time(now - 30 * 86_400, 0);
    for day in ["20240101", "20240201", "20240501"] {
        let dir = root.path().join(day);
        std::fs::create_dir(&dir)?;
        std::fs::write(dir.join("recent.txt"), b"recent")?;
    }
    for order in [TraversalOrder::Blocks, TraversalOrder::Unordered] {
        for include in [
            "(path == k or accessed < 7d) and dir_date <= 20240301",
            "dir_date <= 20240301 and (path == k or accessed < 7d)",
            "accessed < 7d and dir_date <= 20240301",
        ] {
            let make = || anchored_request(order, now, include);
            let reset = || {
                set_file_atime(root.path().join("20240101"), old)?;
                set_file_atime(root.path().join("20240201"), old)?;
                set_file_atime(root.path().join("20240501"), old)
            };
            reset()?;
            let full = scan(root.path(), make()).await?;
            let totals = assert_completed(&full);
            assert_eq!(
                full.paths,
                ["20240101/recent.txt", "20240201/recent.txt"],
                "{order:?}: {include}"
            );
            assert_eq!((totals.listed, totals.pruned_dirs), (5, 1));
            if order == TraversalOrder::Blocks {
                assert!(full.saved.iter().any(|(seen, _)| seen.len() == 1));
            }
            assert!(full.saved.iter().any(|(seen, _)| seen.is_empty()));
            for (delivered, checkpoint) in full.saved {
                reset()?;
                let resumed = scan(root.path(), make().resume_from(checkpoint)).await?;
                assert_resumed_paths(order, delivered, resumed, &full.paths);
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn directory_pruning_survives_an_entry_only_exclude() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    let dir = root.path().join("20240501");
    std::fs::create_dir(&dir)?;
    std::fs::write(dir.join("recent.txt"), b"recent")?;
    for order in [TraversalOrder::Blocks, TraversalOrder::Unordered] {
        let req = request(order, "dir_date <= 20240301", Some("name == 20240501"));
        let result = scan(root.path(), req).await?;
        let totals = assert_completed(&result);
        assert!(result.paths.is_empty(), "{order:?}: {:?}", result.paths);
        assert_eq!((totals.listed, totals.pruned_dirs), (1, 1));
    }
    Ok(())
}

#[tokio::test]
async fn directory_pruning_combines_both_exclude_alternatives() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    let now = now_secs();
    let old = FileTime::from_unix_time(now - 60 * 86_400, 0);
    let recent = FileTime::from_unix_time(now - 86_400, 0);
    let logs = root.path().join("logs");
    let dir = logs.join("2024");
    std::fs::create_dir_all(&dir)?;
    let file = dir.join("old.txt");
    std::fs::write(&file, b"old")?;
    set_file_atime(&file, old)?;
    set_file_mtime(&file, old)?;
    set_file_mtime(&logs, old)?;
    set_file_mtime(&dir, recent)?;
    for order in [TraversalOrder::Blocks, TraversalOrder::Unordered] {
        for exclude in [
            "accessed < 7d or (path == 'logs/**' and modified < 30d)",
            "(path == 'logs/**' and modified < 30d) or accessed < 7d",
        ] {
            set_file_atime(&logs, old)?;
            set_file_atime(&dir, recent)?;
            let req = anchored_filters(order, now, None, Some(exclude));
            let result = scan(root.path(), req).await?;
            let totals = assert_completed(&result);
            assert_eq!(result.paths, ["logs"], "{order:?}: {exclude}");
            assert_eq!((totals.listed, totals.pruned_dirs), (2, 1));
        }
    }
    Ok(())
}

#[tokio::test]
async fn mixed_path_or_time_descends_into_old_directories_in_both_orders() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    for dir in ["x", "k"] {
        let path = root.path().join(dir);
        std::fs::create_dir(&path)?;
        std::fs::write(path.join("recent"), b"recent")?;
    }
    let old = FileTime::from_unix_time(now_secs() - 30 * 86_400, 0);
    let stale = root.path().join("x/old");
    std::fs::write(&stale, b"old")?;
    set_file_atime(&stale, old)?;
    set_file_mtime(&stale, old)?;
    for order in [TraversalOrder::Blocks, TraversalOrder::Unordered] {
        for include in [
            "path == k or accessed < 7d",
            "accessed < 7d or path == k",
            "path == k or modified < 7d",
            "modified < 7d or path == k",
        ] {
            // Listing a directory can update its atime. Restore the fixture for each scan.
            for dir in ["x", "k"] {
                set_file_atime(root.path().join(dir), old)?;
                set_file_mtime(root.path().join(dir), old)?;
            }
            let request = request(order, include, None).observation_plan(
                ObservationPlan::default().with_timestamps(ObservationMode::InlineOnly),
            );
            let result = scan(root.path(), request).await?;
            assert_completed(&result);
            assert_eq!(
                result.paths,
                ["k", "k/recent", "x/recent"],
                "{order:?}: {include}"
            );
        }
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

#[tokio::test]
async fn accessed_conditions_select_real_files_by_access_time() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    std::fs::create_dir(root.path().join("k"))?;
    std::fs::write(root.path().join("k/old"), b"old")?;
    std::fs::write(root.path().join("k/new"), b"new")?;
    let old = FileTime::from_unix_time(now_secs() - 30 * 86_400, 0);
    set_file_atime(root.path().join("k/old"), old)?;
    // `type == dir` keeps `k` admitted regardless of its own atime: listing it may refresh the
    // directory's access time between the two runs, and this test is about its children.
    for order in [TraversalOrder::Blocks, TraversalOrder::Unordered] {
        let request = request(order, "accessed > 7d or type == dir", None).observation_plan(
            ObservationPlan::default().with_timestamps(ObservationMode::InlineOnly),
        );
        let scan = scan(root.path(), request).await?;
        assert_completed(&scan);
        assert_eq!(scan.paths, ["k", "k/old"], "{order:?}");
    }
    Ok(())
}

fn anchored_request(order: TraversalOrder, epoch: i64, expression: &str) -> TraversalRequest {
    anchored_filters(order, epoch, Some(expression), None)
}

fn anchored_filters(
    order: TraversalOrder,
    epoch: i64,
    include: Option<&str>,
    exclude: Option<&str>,
) -> TraversalRequest {
    TraversalRequest::new(StoragePath::root())
        .order(order)
        .filter(Arc::new(
            DslTraversalFilter::parse(include, exclude)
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
    let file = root.path().join("payload");
    let inside = FileTime::from_unix_time(10 * 86_400, 0);
    let outside = FileTime::from_unix_time(0, 0);
    for (expression, atime, mtime) in [
        ("modified < 7d", outside, inside),
        ("accessed < 7d", inside, outside),
    ] {
        set_file_atime(&file, atime)?;
        set_file_mtime(&file, mtime)?;
        for order in [TraversalOrder::Blocks, TraversalOrder::Unordered] {
            let first = scan(
                root.path(),
                anchored_request(order, 16 * 86_400, expression),
            )
            .await?;
            assert_completed(&first);
            assert_eq!(first.paths, ["payload"]);
            assert_ne!(first.saved, [] as [(Vec<String>, Checkpoint); 0]);
            let later = scan(
                root.path(),
                anchored_request(order, 18 * 86_400, expression),
            )
            .await?;
            assert_completed(&later);
            assert_eq!(later.paths, [] as [String; 0]);
            for (_, checkpoint) in first.saved {
                let resumed = scan(
                    root.path(),
                    anchored_request(order, 18 * 86_400, expression).resume_from(checkpoint),
                )
                .await?;
                assert_eq!(resumed.paths, [] as [String; 0]);
                assert_eq!(
                    resumed.outcome,
                    Err(TraversalTerminalFailure::Resume(ResumeRefusal::Mismatch))
                );
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn traversal_refuses_checkpoints_with_old_dsl_selection_keys() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    std::fs::create_dir(root.path().join("k"))?;
    let anchor = now_secs();
    for (include, exclude, version) in [
        (Some("name == k"), None, 2),
        (Some("modified < 7d"), None, 2),
        (Some("dir_date <= 20240229"), None, 2),
        (None, Some("dir_date == 20240501"), 4),
        (None, Some("dir_date == 20240501"), 10),
        (Some("dir_date <= 20240229 or name == pick"), None, 5),
        (Some("dir_date <= 20240229"), None, 8),
        (Some("dir_date == '0000-01-01'"), None, 9),
        (Some("dir_date == '0000-01-01'"), None, 8),
        (Some("name == pick or dir_date <= '0000-02-29'"), None, 5),
        (None, Some("dir_date != '0000-03-01'"), 4),
        (Some("dir_date <= 20240301"), None, 4),
        (Some("dir_date <= 20240301 and modified < 7d"), None, 4),
        (Some("accessed < 7d and dir_date <= 20240301"), None, 6),
        (Some("dir_date <= 20240301"), Some("path != 'k/**/keep'"), 7),
        (None, Some("accessed < 7d or path != 'k/**/keep'"), 6),
        (None, Some("path != 'k/**/keep' or type == dir"), 4),
        (
            Some("(path == k or accessed < 7d) and dir_date <= 20240301"),
            None,
            5,
        ),
        (
            None,
            Some("accessed < 7d or (path == 'logs/**' and modified < 30d)"),
            4,
        ),
    ] {
        for order in [TraversalOrder::Blocks, TraversalOrder::Unordered] {
            // Keep the anchor, dependencies and expression identical. Only the key changes.
            let make = || anchored_filters(order, anchor, include, exclude);
            let mut previous = DslTraversalFilter::parse(include, exclude)
                .assert_value("filter")
                .with_time_anchor(anchor);
            previous.selection_key = super::anchor_tests::key_at_version(include, exclude, version);
            let old = scan(root.path(), make().filter(Arc::new(previous))).await?;
            assert_completed(&old);
            assert_ne!(old.saved, [] as [(Vec<String>, Checkpoint); 0]);
            for (_, checkpoint) in old.saved {
                let resumed = scan(root.path(), make().resume_from(checkpoint)).await?;
                assert_eq!(resumed.paths, [] as [String; 0]);
                assert_eq!(
                    resumed.outcome,
                    Err(TraversalTerminalFailure::Resume(ResumeRefusal::Mismatch))
                );
            }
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
        for (delivered, checkpoint) in full.saved {
            let resumed = scan(root.path(), make().resume_from(checkpoint)).await?;
            assert_resumed_paths(order, delivered, resumed, &full.paths);
        }
    }
    Ok(())
}

#[tokio::test]
async fn atime_pruning_refuses_checkpoints_but_preserves_ordinary_scans() -> io::Result<()> {
    let now = now_secs();
    let old = FileTime::from_unix_time(now - 30 * 86_400, 0);
    for order in [TraversalOrder::Blocks, TraversalOrder::Unordered] {
        let root = tempfile::tempdir()?;
        let dir = root.path().join("b");
        std::fs::create_dir(&dir)?;
        std::fs::write(dir.join("old"), b"x")?;
        set_file_atime(dir.join("old"), old)?;
        set_file_atime(&dir, old)?;
        let make = || anchored_filters(order, now, None, Some("path == b and accessed < 7d"));
        for request in [
            make(),
            make()
                .resumable(Resumable::Off)
                .resume_from(Checkpoint::from_bytes(bytes::Bytes::new())),
        ] {
            let refused = scan(root.path(), request).await?;
            assert_eq!(
                refused.outcome,
                Err(TraversalTerminalFailure::Resume(
                    ResumeRefusal::FilterNotResumable
                ))
            );
            assert!(refused.paths.is_empty() && refused.saved.is_empty());
        }
        // No listing should have refreshed b before this ordinary scan.
        let plain = || make().resumable(Resumable::Off);
        let before = scan(root.path(), plain()).await?;
        assert_eq!(assert_completed(&before).pruned_dirs, 0);
        assert_eq!(before.paths, ["b", "b/old"]);
        // Simulate a listing refresh even on a noatime mount.
        set_file_atime(&dir, FileTime::from_unix_time(now, 0))?;
        let after = scan(root.path(), plain()).await?;
        assert_eq!(assert_completed(&after).pruned_dirs, 1);
        assert_eq!(after.paths, [] as [String; 0]);
    }
    Ok(())
}

mod directory_dates;
