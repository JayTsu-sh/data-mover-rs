use data_mover_model::BackendKind;
use data_mover_storage_core::storage::PathLimits;

type TestResult = Result<(), Box<dyn std::error::Error>>;

#[test]
fn smb_checks_each_component_in_utf16_without_connecting() -> TestResult {
    let limits = PathLimits::new(BackendKind::Cifs, "smb://offline/share")?;
    let name = "😀".repeat(127);
    limits.validate(&format!("dir/{name}a"))?;
    for invalid in [format!("dir/{name}ab"), "a:b".into(), r"a\b".into()] {
        assert!(limits.validate(&invalid).is_err());
    }
    Ok(())
}

#[test]
fn s3_counts_decoded_prefix_and_applies_component_limits_only_to_nas() -> TestResult {
    let bucket = "s3://fixture:fixture@bucket.example.org";
    let object = PathLimits::new(BackendKind::S3, &format!("{bucket}/%61"))?;
    object.validate(&"x".repeat(1022))?;
    assert!(object.validate(&"x".repeat(1023)).is_err());
    let options = "?compat=ontap&bucket_type=nas";
    let nas = PathLimits::new(BackendKind::S3, &format!("{bucket}{options}"))?;
    let name = "名".repeat(85);
    nas.validate(&format!("dir/{name}"))?;
    assert!(nas.validate(&format!("dir/{name}x")).is_err());
    assert!(PathLimits::new(BackendKind::S3, &format!("{bucket}/{name}%61{options}")).is_err());
    Ok(())
}

#[test]
fn nfs_checks_lossless_component_encoding_and_ignores_fragments() -> TestResult {
    let url = "nfs://offline/export:?path-component-encoding=gbk";
    let nfs = PathLimits::new(BackendKind::Nfs, url)?;
    nfs.validate("dir/中文")?;
    assert!(nfs.validate("dir/😀").is_err());
    assert!(PathLimits::new(BackendKind::Nfs, &format!("{url}bad")).is_err());
    PathLimits::new(
        BackendKind::Nfs,
        "nfs://offline/export#?path-component-encoding=gbk",
    )?
    .validate("😀")?;
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn linux_counts_the_root_separator_and_each_component_in_bytes() -> TestResult {
    let root = "dir/".repeat(960);
    let local = PathLimits::new(BackendKind::Local, &root)?;
    local.validate(&"名".repeat(85))?;
    assert!(local.validate(&"x".repeat(256)).is_err());
    assert!(local.validate(&format!("d/{}", "x".repeat(254))).is_err());
    assert!(
        PathLimits::new(BackendKind::Local, ".")?
            .validate(&"x".repeat(256))
            .is_err()
    );
    Ok(())
}
