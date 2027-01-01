//! The same field-only filter must follow the connected role's capabilities on every path.

use bytes::Bytes;

use super::*;
use crate::model::{TimestampField, TimestampFields};
use crate::storage::backends::{hdfs, s3};

#[derive(Debug)]
struct HasAccessTime(AtomicUsize);

impl TraversalFilter for HasAccessTime {
    fn required_metadata(&self) -> MetadataRequirements {
        MetadataRequirements::NONE
    }

    fn required_timestamp_fields(&self) -> TimestampFields {
        TimestampFields::ACCESSED
    }

    fn decide(&self, candidate: &TraversalCandidate<'_>) -> TraversalDecision {
        self.0.fetch_add(1, Ordering::SeqCst);
        TraversalDecision {
            emit: candidate
                .metadata
                .timestamps()
                .value()
                .and_then(|t| t.accessed)
                .is_some(),
            ..TraversalDecision::unfiltered(candidate.kind)
        }
    }
}

fn request(filter: &Arc<HasAccessTime>, order: TraversalOrder, mode: M) -> TraversalRequest {
    TraversalRequest::new(StoragePath::root())
        .order(order)
        .filter(filter.clone())
        .observation_plan(ObservationPlan::default().with_timestamps(mode))
}

#[tokio::test]
async fn accessed_filter_uses_hdfs_listing_but_refuses_s3_before_io()
-> Result<(), Box<dyn std::error::Error>> {
    let hdfs = Arc::new(hdfs::contract_tests::MemoryHdfs::default());
    hdfs.insert("file", Bytes::from_static(b"x")).await;
    let files = hdfs::connect(hdfs.clone(), hdfs::test_identity("timestamps")?)?;
    let s3 = Arc::new(s3::tests::MemoryS3::default());
    let objects = s3::connect(s3.clone(), s3::tests::identity(), None)?;
    let supported = StorageTraversalSource::new(&files)?;
    let unsupported = StorageTraversalSource::new(&objects)?;
    for order in [TraversalOrder::Blocks, TraversalOrder::Unordered] {
        let filter = Arc::new(HasAccessTime(AtomicUsize::new(0)));
        let request = request(&filter, order, M::InlineOnly);
        let (items, outcome) = run(&unsupported, request.clone()).await;
        assert_eq!(items, [] as [TraversalItem; 0]);
        assert_eq!(
            outcome,
            Err(TraversalTerminalFailure::Configuration(
                TraversalConfigurationError::UnsupportedTimestampField(TimestampField::Accessed)
            ))
        );
        assert_eq!(filter.0.load(Ordering::SeqCst), 0);

        let (items, outcome) = run(&supported, request).await;
        assert!(matches!(outcome, Ok(TraversalOutcome::Completed(_))));
        assert!(items.iter().any(
            |item| matches!(item, TraversalItem::Entry(entry) if entry.path().as_str() == "file")
        ));
        assert_eq!(filter.0.load(Ordering::SeqCst), 1);
    }
    assert_eq!(s3.listing().calls, [] as [String; 0]);
    assert!(s3.head_versions.lock().await.is_empty());
    assert_eq!(hdfs.stat_calls(), 0);
    Ok(())
}

#[tokio::test]
async fn unknown_accessed_is_refused_before_listing_even_for_consumer_completion() {
    let fixture = fixture(true, S::Supported, Reply::Value, None);
    let filter = Arc::new(HasAccessTime(AtomicUsize::new(0)));
    for budget in [None, Some(NonZeroUsize::MIN)] {
        for mode in [M::Omit, M::InlineOnly, M::BestEffort, M::Required] {
            let mut request = request(&filter, TraversalOrder::Unordered, mode);
            request.consumer_completion_budget = budget;
            let (items, outcome) = run(&fixture.source, request).await;
            let error = if mode == M::Omit {
                TraversalConfigurationError::OmittedFilterMetadata(F::Timestamps)
            } else {
                TraversalConfigurationError::UnsupportedTimestampField(TimestampField::Accessed)
            };
            assert_eq!(items, [] as [TraversalItem; 0]);
            assert_eq!(outcome, Err(TraversalTerminalFailure::Configuration(error)));
        }
    }
    assert_eq!(fixture.listings.load(Ordering::SeqCst), 0);
    assert!(
        fixture
            .observations
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
    );
    assert_eq!(filter.0.load(Ordering::SeqCst), 0);
}
