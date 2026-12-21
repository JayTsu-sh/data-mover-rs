//! The upload on the final key in a versioned bucket (ADR-0006 C17): pointers are deleted by the
//! version their write or read reported, and a lock on one is a warning.

use super::*;
use crate::storage::backends::s3::tests::Versioning;

fn versioned() -> Arc<MemoryS3> {
    let protocol = Arc::new(MemoryS3::default());
    protocol.set_versioning(Versioning::Enabled);
    protocol
}

/// The version ids stored under `key`, newest first, and whether each is a delete marker.
async fn listed(protocol: &MemoryS3, key: &str) -> TestResult<Vec<(String, bool)>> {
    Ok(protocol
        .list_versions(key)
        .await
        .map_err(|failure| format!("{failure:?}"))?
        .into_iter()
        .map(|entry| (entry.version_id, entry.delete_marker))
        .collect())
}

/// Writes a pointer of `binding` through the fake's `PutObject`, so it gets a version.
async fn put_pointer(protocol: &MemoryS3, binding: [u8; 32], extension: Bytes) -> TestResult {
    let bytes = Bytes::from(
        DestinationPointer {
            binding,
            transfer_identity: IDENTITY,
            durable_prefix: None,
            checkpoint: None,
            extension,
        }
        .encode()
        .map_err(|_| "encode")?,
    );
    let md5 = content_md5(&bytes);
    protocol
        .put_object(&pointer_key(), bytes.into(), &md5)
        .await
        .map_err(|failure| format!("{failure:?}"))?;
    Ok(())
}

/// A pointer whose `PutObject` stored it but lost the reply learns its version from the read-back
/// and is still deleted by it at publication; the final key gets one version.
#[tokio::test]
async fn a_lost_pointer_reply_still_deletes_the_pointer_by_version() -> TestResult {
    let protocol = versioned();
    let destination = destination(&protocol);
    let data = payload(3 * PART);
    *protocol.put_commits_then_fails.lock().await = true;
    let request = request(data.len(), BINDING, ResumeMode::Discover, true)?;
    let stage = destination.prepare_at_destination(request).await?;
    let written = listed(&protocol, &pointer_key()).await?;
    assert_eq!(written.len(), 1);
    destination.write(&stage, chunks(&data)).await?;
    let evidence = publish_and_verify(&destination, &stage, &data).await?;
    assert_eq!(
        listed(&protocol, &pointer_key()).await?,
        [] as [(String, bool); 0]
    );
    assert_eq!(
        protocol.version_deletes(),
        [(pointer_key(), written[0].0.clone())]
    );
    let finals = listed(&protocol, FINAL).await?;
    assert_eq!(evidence.version, Some(finals[0].0.clone()));
    assert_eq!(finals.len(), 1);
    Ok(())
}

/// A discard deletes the pointer by its version and aborts the upload: nothing is left.
#[tokio::test]
async fn a_discard_deletes_the_pointer_by_version() -> TestResult {
    let protocol = versioned();
    let destination = destination(&protocol);
    let data = payload(3 * PART);
    let request = request(data.len(), BINDING, ResumeMode::Discover, true)?;
    let stage = destination.prepare_at_destination(request).await?;
    destination.write(&stage, chunks(&data)).await?;
    destination.discard(stage).await?;
    assert_eq!(protocol.keys_with_versions(), [] as [String; 0]);
    assert_eq!(uploads(&protocol).await?, [] as [String; 0]);
    assert_eq!(protocol.plain_deletes_of_final_keys(), [] as [String; 0]);
    Ok(())
}

/// A leftover pointer — beside a large object, where discovery cleans it, and beside a small one,
/// where only the pointer is looked at — is deleted by the version discovery read: no delete
/// marker, and only the new upload's pointer (then nothing) is left.
#[tokio::test]
async fn a_leftover_pointer_is_deleted_by_the_version_discovery_read() -> TestResult {
    for size in [3 * PART, MIB] {
        let protocol = versioned();
        let destination = destination(&protocol);
        let old = seed_upload(&protocol, &[(1, &payload(PART))]).await?;
        put_pointer(&protocol, [9; 32], record(&old)?).await?;
        let leftover = listed(&protocol, &pointer_key()).await?;
        let data = payload(size);
        let request = request(data.len(), BINDING, ResumeMode::Discover, true)?;
        let stage = destination.prepare_at_destination(request).await?;
        assert_eq!(
            stage.prepare_fact(),
            PrepareFact::Restarted {
                reason: RestartReason::BindingChanged
            }
        );
        assert_eq!(
            protocol.version_deletes().first(),
            Some(&(pointer_key(), leftover[0].0.clone())),
            "{size}"
        );
        destination.write(&stage, chunks(&data)).await?;
        publish_and_verify(&destination, &stage, &data).await?;
        assert!(
            listed(&protocol, &pointer_key()).await?.is_empty(),
            "{size}"
        );
        assert_eq!(listed(&protocol, FINAL).await?.len(), 1, "{size}");
    }
    Ok(())
}

/// A resume writes its own pointer over the killed writer's, then deletes the replaced version:
/// once its own is deleted at publication, the old one cannot come back.
#[tokio::test]
async fn a_resume_deletes_the_pointer_version_it_replaced() -> TestResult {
    let protocol = versioned();
    let destination = destination(&protocol);
    let data = payload(4 * PART);
    let request = || request(data.len(), BINDING, ResumeMode::Discover, true);
    let stage = destination.prepare_at_destination(request()?).await?;
    let cut = destination
        .write(&stage, failing_after(&data[..2 * PART])?)
        .await;
    assert!(cut.is_err());
    drop(stage);
    let killed = listed(&protocol, &pointer_key()).await?;
    let stage = destination.prepare_at_destination(request()?).await?;
    assert!(matches!(stage.prepare_fact(), PrepareFact::Resumed { .. }));
    let taken = listed(&protocol, &pointer_key()).await?;
    assert_eq!(taken.len(), 1, "only the resume's pointer");
    assert_ne!(taken[0].0, killed[0].0);
    destination.write(&stage, chunks(&data[2 * PART..])).await?;
    publish_and_verify(&destination, &stage, &data).await?;
    assert_eq!(
        listed(&protocol, &pointer_key()).await?,
        [] as [(String, bool); 0]
    );
    assert_eq!(listed(&protocol, FINAL).await?.len(), 1);
    Ok(())
}

/// A resume that cannot delete the pointer version it replaced (a legal hold on that one version)
/// must not delete its own by version at publication — the held one would become current again —
/// but hide both behind a delete marker.
#[tokio::test]
async fn a_held_replaced_pointer_stays_hidden_after_a_resume() -> TestResult {
    let protocol = versioned();
    let destination = destination(&protocol);
    let data = payload(4 * PART);
    let request = || request(data.len(), BINDING, ResumeMode::Discover, true);
    let stage = destination.prepare_at_destination(request()?).await?;
    let cut = destination
        .write(&stage, failing_after(&data[..2 * PART])?)
        .await;
    assert!(cut.is_err());
    drop(stage);
    let killed = listed(&protocol, &pointer_key()).await?;
    protocol.lock_version(&pointer_key(), &killed[0].0);
    let stage = destination.prepare_at_destination(request()?).await?;
    destination.write(&stage, chunks(&data[2 * PART..])).await?;
    publish_and_verify(&destination, &stage, &data).await?;
    assert!(
        pointer(&protocol).await.is_none(),
        "the held pointer came back"
    );
    let kept: Vec<bool> = listed(&protocol, &pointer_key())
        .await?
        .into_iter()
        .map(|entry| entry.1)
        .collect();
    assert_eq!(
        kept,
        [true, false, false],
        "a marker over ours and the held one"
    );
    Ok(())
}

/// The SDK re-sent a pointer `PutObject` whose first attempt committed but lost its reply: two
/// byte-identical versions, of which the write knows only the second. Deleting it makes the first
/// current, so the deletion sweeps it too — at publication, and when the next prepare cleans up a
/// duplicated leftover (beside a large object and beside a small one).
#[tokio::test]
async fn a_duplicated_pointer_version_does_not_come_back() -> TestResult {
    let protocol = versioned();
    let destination = destination(&protocol);
    let data = payload(3 * PART);
    *protocol.put_stored_twice.lock().await = true;
    let request = |size: usize| request(size, BINDING, ResumeMode::Discover, true);
    let stage = destination
        .prepare_at_destination(request(data.len())?)
        .await?;
    assert_eq!(listed(&protocol, &pointer_key()).await?.len(), 2);
    destination.write(&stage, chunks(&data)).await?;
    publish_and_verify(&destination, &stage, &data).await?;
    assert_eq!(
        listed(&protocol, &pointer_key()).await?,
        [] as [(String, bool); 0]
    );
    for size in [3 * PART, MIB] {
        *protocol.put_stored_twice.lock().await = true;
        put_pointer(&protocol, [9; 32], record("gone")?).await?;
        let stage = destination.prepare_at_destination(request(size)?).await?;
        assert!(matches!(
            stage.prepare_fact(),
            PrepareFact::Restarted { .. }
        ));
        let left = listed(&protocol, &pointer_key()).await?.len();
        assert_eq!(
            left,
            usize::from(size > MIB),
            "only the new upload's pointer ({size})"
        );
        destination.discard(stage).await?;
        assert!(
            listed(&protocol, &pointer_key()).await?.is_empty(),
            "{size}"
        );
    }
    Ok(())
}

/// A killed writer whose pointer PUT was stored twice: the resume deletes the version it read and
/// replaced, and its publication sweeps the duplicate below — no pointer comes back.
#[tokio::test]
async fn a_resume_over_a_duplicated_pointer_leaves_none() -> TestResult {
    let protocol = versioned();
    let destination = destination(&protocol);
    let data = payload(4 * PART);
    let request = || request(data.len(), BINDING, ResumeMode::Discover, true);
    *protocol.put_stored_twice.lock().await = true;
    let stage = destination.prepare_at_destination(request()?).await?;
    let cut = destination
        .write(&stage, failing_after(&data[..2 * PART])?)
        .await;
    assert!(cut.is_err());
    drop(stage);
    let stage = destination.prepare_at_destination(request()?).await?;
    assert!(matches!(stage.prepare_fact(), PrepareFact::Resumed { .. }));
    destination.write(&stage, chunks(&data[2 * PART..])).await?;
    publish_and_verify(&destination, &stage, &data).await?;
    assert!(
        pointer(&protocol).await.is_none(),
        "a stale pointer came back"
    );
    assert_eq!(
        listed(&protocol, &pointer_key()).await?,
        [] as [(String, bool); 0]
    );
    Ok(())
}

/// With versioning suspended, on a store whose `PutObject` reply names no version: discovery read
/// the killed writer's pointer as `"null"`, and the resume's own write replaced that one `"null"`
/// version — the resume must not delete `"null"` (its own pointer) as the replaced version, or its
/// publication finds the pointer gone and refuses as taken over.
#[tokio::test]
async fn a_resume_does_not_delete_its_own_null_pointer() -> TestResult {
    let protocol = Arc::new(MemoryS3::default());
    protocol.set_versioning(Versioning::Suspended);
    *protocol.put_omits_version.lock().await = true;
    let destination = destination(&protocol);
    let data = payload(4 * PART);
    let request = || request(data.len(), BINDING, ResumeMode::Discover, true);
    let stage = destination.prepare_at_destination(request()?).await?;
    let cut = destination
        .write(&stage, failing_after(&data[..2 * PART])?)
        .await;
    assert!(cut.is_err());
    drop(stage);
    let stage = destination.prepare_at_destination(request()?).await?;
    assert!(matches!(stage.prepare_fact(), PrepareFact::Resumed { .. }));
    assert!(pointer(&protocol).await.is_some(), "the resume's pointer");
    destination.write(&stage, chunks(&data[2 * PART..])).await?;
    publish_and_verify(&destination, &stage, &data).await?;
    assert!(pointer(&protocol).await.is_none());
    Ok(())
}

/// A pointer version Object Lock holds is hidden behind a delete marker instead of failing — at
/// discovery, which then starts afresh, and at publication.
#[tokio::test]
async fn a_locked_pointer_is_hidden_behind_a_delete_marker() -> TestResult {
    let protocol = versioned();
    let destination = destination(&protocol);
    protocol.lock_versions(&pointer_key());
    put_pointer(&protocol, [9; 32], record("gone")?).await?;
    let data = payload(3 * PART);
    let request = request(data.len(), BINDING, ResumeMode::Discover, true)?;
    let stage = destination.prepare_at_destination(request).await?;
    assert!(matches!(
        stage.prepare_fact(),
        PrepareFact::Restarted { .. }
    ));
    destination.write(&stage, chunks(&data)).await?;
    let evidence = publish_and_verify(&destination, &stage, &data).await?;
    assert!(evidence.version.is_some());
    assert!(pointer(&protocol).await.is_none());
    let kept: Vec<bool> = listed(&protocol, &pointer_key())
        .await?
        .into_iter()
        .map(|entry| entry.1)
        .collect();
    // Discovery hid the leftover, prepare wrote ours over the marker, publication hid ours.
    assert_eq!(kept, [true, false, true, false]);
    assert_eq!(protocol.plain_deletes_of_final_keys(), [] as [String; 0]);
    Ok(())
}

/// Ceph RGW (DXN) under a legal hold refuses both the delete by version and the delete marker.
/// Our pointer's version held so: publication still succeeds and reports the version it made,
/// leaving the pointer (a warning). The key's next transfer finds that pointer without its upload,
/// leaves it in place, and publishes on top of it: every later transfer of the key still works.
#[tokio::test]
async fn a_pointer_held_against_markers_does_not_fail_publication() -> TestResult {
    let protocol = versioned();
    protocol.lock_refuses_delete_markers();
    let destination = destination(&protocol);
    let data = payload(3 * PART);
    let request = || request(data.len(), BINDING, ResumeMode::Discover, true);
    let stage = destination.prepare_at_destination(request()?).await?;
    let ours = listed(&protocol, &pointer_key()).await?;
    assert_eq!(ours.len(), 1);
    protocol.lock_version(&pointer_key(), &ours[0].0);
    destination.write(&stage, chunks(&data)).await?;
    let evidence = publish_and_verify(&destination, &stage, &data).await?;
    let finals = listed(&protocol, FINAL).await?;
    assert_eq!(evidence.version, Some(finals[0].0.clone()));
    assert_eq!(
        listed(&protocol, &pointer_key()).await?,
        ours,
        "held, no marker"
    );
    assert_eq!(uploads(&protocol).await?, [] as [String; 0]);

    let stage = destination.prepare_at_destination(request()?).await?;
    assert_eq!(
        stage.prepare_fact(),
        PrepareFact::Restarted {
            reason: RestartReason::PointerWithoutStage
        }
    );
    destination.write(&stage, chunks(&data)).await?;
    let evidence = publish_and_verify(&destination, &stage, &data).await?;
    let finals = listed(&protocol, FINAL).await?;
    assert_eq!(finals.len(), 2);
    assert_eq!(evidence.version, Some(finals[0].0.clone()));
    // Ours went by version; the held leftover is current again, and nothing else is there.
    assert_eq!(listed(&protocol, &pointer_key()).await?, ours);
    assert_eq!(uploads(&protocol).await?, [] as [String; 0]);
    assert_eq!(protocol.plain_deletes_of_final_keys(), [] as [String; 0]);
    Ok(())
}

/// Once the upload completed, any failure to delete the pointer (here a dropped connection) is a
/// warning: the transfer reports the version it made, and the key's next prepare cleans up the
/// pointer left without its upload.
#[tokio::test]
async fn a_pointer_that_cannot_be_deleted_after_completion_is_a_warning() -> TestResult {
    let protocol = versioned();
    let destination = destination(&protocol);
    let data = payload(3 * PART);
    let request = || request(data.len(), BINDING, ResumeMode::Discover, true);
    let stage = destination.prepare_at_destination(request()?).await?;
    destination.write(&stage, chunks(&data)).await?;
    let reset =
        S3ProtocolFailure::session(FailureClass::Connectivity, Transience::Transient, "reset");
    *protocol.delete_failure.lock().await = Some((pointer_key(), reset));
    let evidence = publish_and_verify(&destination, &stage, &data).await?;
    assert_eq!(
        evidence.version,
        Some(listed(&protocol, FINAL).await?[0].0.clone())
    );
    assert!(pointer(&protocol).await.is_some(), "left behind");
    *protocol.delete_failure.lock().await = None;
    let stage = destination.prepare_at_destination(request()?).await?;
    assert_eq!(
        stage.prepare_fact(),
        PrepareFact::Restarted {
            reason: RestartReason::PointerWithoutStage
        }
    );
    destination.discard(stage).await?;
    assert_eq!(protocol.keys_with_versions(), [FINAL.to_string()]);
    Ok(())
}

/// A held leftover pointer that cannot be removed is not another writer's: a new upload that
/// writes no pointer of its own (a restart, not recoverable) still publishes over it, and a
/// discard whose own pointer is held too still aborts its upload.
#[tokio::test]
async fn a_held_leftover_pointer_fences_as_no_pointer() -> TestResult {
    let protocol = versioned();
    protocol.lock_refuses_delete_markers();
    protocol.lock_versions(&pointer_key());
    put_pointer(&protocol, [9; 32], record("gone")?).await?;
    let leftover = listed(&protocol, &pointer_key()).await?;
    let destination = destination(&protocol);
    let data = payload(3 * PART);
    let restart = request(data.len(), BINDING, ResumeMode::Restart, false)?;
    let stage = destination.prepare_at_destination(restart).await?;
    destination.write(&stage, chunks(&data)).await?;
    let evidence = publish_and_verify(&destination, &stage, &data).await?;
    assert_eq!(
        evidence.version,
        Some(listed(&protocol, FINAL).await?[0].0.clone())
    );
    assert_eq!(listed(&protocol, &pointer_key()).await?, leftover);

    let resumable = request(data.len(), BINDING, ResumeMode::Discover, true)?;
    let stage = destination.prepare_at_destination(resumable).await?;
    assert_eq!(
        listed(&protocol, &pointer_key()).await?.len(),
        2,
        "ours on top"
    );
    destination.write(&stage, chunks(&data)).await?;
    destination.discard(stage).await?;
    assert_eq!(uploads(&protocol).await?, [] as [String; 0]);
    assert_eq!(listed(&protocol, FINAL).await?.len(), 1);
    assert_eq!(protocol.plain_deletes_of_final_keys(), [] as [String; 0]);
    Ok(())
}

/// The held leftover is excused only as exactly itself and only before this stage writes its
/// own pointer: another writer's pointer written over it, or the held leftover current again
/// after ours was written (ours deleted by someone else), is a take-over — `Conflict`, the final
/// key untouched.
#[tokio::test]
async fn a_held_leftover_excuses_no_take_over() -> TestResult {
    for ours_first in [false, true] {
        let protocol = versioned();
        protocol.lock_refuses_delete_markers();
        put_pointer(&protocol, [9; 32], record("gone")?).await?;
        let leftover = listed(&protocol, &pointer_key()).await?;
        protocol.lock_version(&pointer_key(), &leftover[0].0);
        let destination = destination(&protocol);
        let data = payload(3 * PART);
        let request = request(data.len(), BINDING, ResumeMode::Restart, ours_first)?;
        let stage = destination.prepare_at_destination(request).await?;
        if ours_first {
            let written = listed(&protocol, &pointer_key()).await?;
            assert_eq!(written.len(), 2, "ours on top of the held one");
            protocol
                .delete_version(&pointer_key(), &written[0].0)
                .await
                .map_err(|failure| format!("{failure:?}"))?;
        } else {
            put_pointer(&protocol, [8; 32], record("other")?).await?;
        }
        destination.write(&stage, chunks(&data)).await?;
        let failure = publish(&destination, &stage, &data)
            .await
            .err()
            .ok_or("a take-over must refuse publication")?;
        assert_eq!(
            class(&failure.error),
            Some(FailureClass::Conflict),
            "{ours_first}"
        );
        assert!(!failure.final_destination_changed, "{ours_first}");
        assert!(listed(&protocol, FINAL).await?.is_empty(), "{ours_first}");
    }
    Ok(())
}

/// A completion whose reply was lost while a later write replaced our object (a writer the caller
/// contract excludes): the latest version is not ours, so nothing is claimed — a `Conflict` with
/// the final key changed.
#[tokio::test]
async fn an_ambiguous_completion_replaced_since_is_a_changed_conflict() -> TestResult {
    let protocol = versioned();
    let data = payload(3 * PART);
    let (destination, stage) = written_stage(&protocol, &data).await?;
    *protocol.complete_commits_then_fails.lock().await = true;
    *protocol.written_after_lost_completion.lock().await = Some(Bytes::from_static(b"later"));
    let failure = publish(&destination, &stage, &data)
        .await
        .err()
        .ok_or("the settlement must refuse a replaced object")?;
    assert_eq!(class(&failure.error), Some(FailureClass::Conflict));
    assert!(failure.final_destination_changed);
    assert_eq!(listed(&protocol, FINAL).await?.len(), 2);
    Ok(())
}

/// The fake records an unversioned `DeleteObject` of a final key, which the tests above assert
/// never happens; a transfer artifact may be deleted so.
#[tokio::test]
async fn the_fake_records_plain_deletes_of_final_keys() -> TestResult {
    let protocol = versioned();
    protocol
        .delete_object(&pointer_key())
        .await
        .map_err(|failure| format!("{failure:?}"))?;
    assert_eq!(protocol.plain_deletes_of_final_keys(), [] as [String; 0]);
    protocol
        .delete_object(FINAL)
        .await
        .map_err(|failure| format!("{failure:?}"))?;
    assert_eq!(protocol.plain_deletes_of_final_keys(), [FINAL.to_string()]);
    assert_eq!(listed(&protocol, FINAL).await?.len(), 1, "a delete marker");
    Ok(())
}
