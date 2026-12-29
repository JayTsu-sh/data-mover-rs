//! Expected paths are literal selection examples, independent of the DSL evaluator.
use super::*;

#[tokio::test]
async fn excluded_dates_only_remove_matching_subtrees() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    let now = now_secs();
    let old = FileTime::from_unix_time(now - 30 * 86_400, 0);
    let kept = [
        "20240401",
        "20240401/old.txt",
        "plain",
        "plain/old.txt",
        "root.txt",
    ];
    let recent = "plain/recent.txt";
    for dir in ["20240401", "20240501", "plain"] {
        std::fs::create_dir(root.path().join(dir))?;
    }
    for name in [
        "root.txt",
        "20240401/old.txt",
        "20240501/old.txt",
        "plain/old.txt",
        recent,
    ] {
        std::fs::write(root.path().join(name), b"x")?;
    }
    for exclude in [
        "dir_date == 20240501",
        "dir_date == 20240501 or accessed < 7d",
        "accessed < 7d or dir_date == 20240501",
    ] {
        let mut expected = kept.map(String::from).to_vec();
        if !exclude.contains("accessed") {
            expected.push(recent.to_owned());
            expected.sort();
        }
        for order in [TraversalOrder::Blocks, TraversalOrder::Unordered] {
            let make = || {
                for path in kept.into_iter().chain(["20240501", "20240501/old.txt"]) {
                    set_file_atime(root.path().join(path), old)?;
                }
                Ok(anchored_filters(order, now, None, Some(exclude)))
            };
            let totals = check_scan_and_resume(root.path(), order, make, &expected).await?;
            assert_eq!(totals.pruned_dirs, 1, "{order:?} {exclude}");
        }
    }
    Ok(())
}

async fn check_scan_and_resume(
    root: &Path,
    order: TraversalOrder,
    make: impl Fn() -> io::Result<TraversalRequest>,
    expected: &[String],
) -> io::Result<ScanTotals> {
    let full = scan(root, make()?).await?;
    let totals = assert_completed(&full);
    assert_eq!(full.paths, expected, "{order:?}");
    assert_ne!(full.saved, [] as [(Vec<String>, Checkpoint); 0]);
    for (prefix, checkpoint) in full.saved {
        let resumed = scan(root, make()?.resume_from(checkpoint)).await?;
        assert_resumed_paths(order, prefix, resumed, expected);
    }
    Ok(totals)
}

#[tokio::test]
async fn invalid_dates_do_not_reject_descendants_or_mask_later_dates() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    let now = now_secs();
    let kept = [
        "backup_20240230",
        "backup_230229",
        "backup_2024-04-31",
        "backup_20240230_20240229",
        "backup_20240229",
    ];
    let rejected = [
        "backup_20240301",
        "backup_230229_20240301",
        "backup_2024-04-31_20240301",
    ];
    let mut expected = Vec::new();
    for dir in kept.into_iter().chain(rejected) {
        std::fs::create_dir(root.path().join(dir))?;
        for file in ["old.txt", "pick"] {
            std::fs::write(root.path().join(dir).join(file), b"x")?;
        }
        if kept.contains(&dir) {
            expected.push(dir.to_owned());
            expected.push(format!("{dir}/old.txt"));
        }
        expected.push(format!("{dir}/pick"));
    }
    expected.sort();
    for order in [TraversalOrder::Blocks, TraversalOrder::Unordered] {
        let make = || {
            Ok(anchored_request(
                order,
                now,
                "dir_date <= 20240229 or name == pick",
            ))
        };
        check_scan_and_resume(root.path(), order, make, &expected).await?;
    }
    Ok(())
}

#[tokio::test]
async fn dated_exclusion_uses_only_glob_matches_at_or_above_each_prefix() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    let kept = ["20240501/cache/20240101/c", "20240501/other/d"];
    for name in kept
        .into_iter()
        .chain(["cache/20240501/a", "a/cache/20240501/b"])
    {
        let file = root.path().join(name);
        std::fs::create_dir_all(file.parent().assert_value("parent"))?;
        std::fs::write(file, b"x")?;
    }
    let expected = kept.map(String::from);
    for rule in [
        "path == '**/cache' and dir_date > 20240301",
        "dir_date > 20240301 and path == '**/**/cache'",
    ] {
        for order in [TraversalOrder::Blocks, TraversalOrder::Unordered] {
            let make = || Ok(anchored_filters(order, 0, Some("type == file"), Some(rule)));
            let totals = check_scan_and_resume(root.path(), order, make, &expected).await?;
            assert_eq!(totals.pruned_dirs, 2, "{order:?} {rule}");
        }
    }
    Ok(())
}
