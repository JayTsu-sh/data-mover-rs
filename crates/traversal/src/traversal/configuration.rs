use std::fmt;

use crate::model::{
    MetadataCapabilities, MetadataFamily, MetadataRequirements, ObservationMode,
    ObservationSupport, TimestampField, TimestampFields,
};

use super::TraversalRequest;

/// A traversal configuration refused before listing or metadata I/O.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum TraversalConfigurationError {
    /// Consumer-completed traversal is not implemented by this source.
    ConsumerCompletionUnsupported,
    /// Consumer-completed subtrees do not use scan block ordering.
    ConsumerOrderUnsupported,
    /// Released consumer subtrees cannot be replayed from scan checkpoints.
    ConsumerResumeUnsupported,
    /// The filter reads a family omitted by the caller's observation plan.
    OmittedFilterMetadata(MetadataFamily),
    /// The caller requires a family this connected backend cannot observe.
    UnsupportedMetadata(MetadataFamily),
    /// The filter reads a timestamp field this connected backend cannot observe.
    UnsupportedTimestampField(TimestampField),
}

impl fmt::Display for TraversalConfigurationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ConsumerCompletionUnsupported => {
                formatter.write_str("consumer completion is unsupported by this traversal source")
            }
            Self::ConsumerOrderUnsupported => {
                formatter.write_str("consumer completion requires unordered traversal")
            }
            Self::ConsumerResumeUnsupported => formatter
                .write_str("consumer completion cannot use scan checkpoints or automatic replay"),
            Self::OmittedFilterMetadata(family) => {
                write!(
                    formatter,
                    "the filter requires omitted metadata: {family:?}"
                )
            }
            Self::UnsupportedMetadata(family) => {
                write!(formatter, "required metadata is unsupported: {family:?}")
            }
            Self::UnsupportedTimestampField(field) => {
                write!(
                    formatter,
                    "required timestamp field is unsupported: {field:?}"
                )
            }
        }
    }
}

impl std::error::Error for TraversalConfigurationError {}

/// Admission and checkpointing must agree on which observations can change a decision.
pub(super) fn filter_dependencies(
    request: &TraversalRequest,
) -> (MetadataRequirements, TimestampFields) {
    let Some(filter) = &request.filter else {
        return (MetadataRequirements::NONE, TimestampFields::NONE);
    };
    let fields = filter.required_timestamp_fields();
    let mut families = filter.required_metadata();
    if fields != TimestampFields::NONE {
        families = families.with(MetadataFamily::Timestamps);
    }
    (families, fields)
}

pub(super) fn validate(
    request: &TraversalRequest,
    capabilities: MetadataCapabilities,
) -> Result<(MetadataRequirements, TimestampFields), TraversalConfigurationError> {
    let (requirements, fields) = filter_dependencies(request);
    for family in requirements.iter() {
        if request.observation_plan.mode(family) == ObservationMode::Omit {
            return Err(TraversalConfigurationError::OmittedFilterMetadata(family));
        }
    }
    if let Err(field) = capabilities.validate_timestamp_fields(fields) {
        return Err(TraversalConfigurationError::UnsupportedTimestampField(
            field,
        ));
    }
    for family in MetadataFamily::ALL {
        if request.observation_plan.mode(family) == ObservationMode::Required
            && capabilities.support(family) == ObservationSupport::Unsupported
        {
            return Err(TraversalConfigurationError::UnsupportedMetadata(family));
        }
    }
    Ok((requirements, fields))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crate::DslTraversalFilter;
    use crate::model::{
        MetadataCapabilities, MetadataFamily, MetadataRequirements, ObservationMode,
        ObservationPlan, ObservationSupport, StoragePath, TimestampField, TimestampFields,
    };
    use crate::traversal::{
        TraversalCandidate, TraversalDecision, TraversalFilter, TraversalRequest,
    };

    use super::{TraversalConfigurationError, validate};

    fn s3_capabilities() -> MetadataCapabilities {
        MetadataCapabilities::default()
            .with(MetadataFamily::Timestamps, ObservationSupport::Supported)
            .with_timestamp_field(TimestampField::Accessed, ObservationSupport::NotApplicable)
            .with_timestamp_field(TimestampField::Changed, ObservationSupport::NotApplicable)
            .with_timestamp_field(TimestampField::Created, ObservationSupport::NotApplicable)
    }

    fn required_timestamps_request(filter: Arc<dyn TraversalFilter>) -> TraversalRequest {
        TraversalRequest::new(StoragePath::root())
            .observation_plan(ObservationPlan::default().with_timestamps(ObservationMode::Required))
            .filter(filter)
    }

    #[derive(Debug)]
    struct ForwardingFilter {
        inner: DslTraversalFilter,
    }

    impl TraversalFilter for ForwardingFilter {
        fn required_metadata(&self) -> MetadataRequirements {
            self.inner.required_metadata()
        }

        fn required_timestamp_fields(&self) -> TimestampFields {
            self.inner.required_timestamp_fields()
        }

        fn decide(&self, candidate: &TraversalCandidate<'_>) -> TraversalDecision {
            self.inner.decide(candidate)
        }
    }

    #[test]
    fn unsupported_filter_field_precedes_required_family_but_not_omission()
    -> Result<(), Box<dyn std::error::Error>> {
        let caps = MetadataCapabilities::default()
            .with(MetadataFamily::Timestamps, ObservationSupport::Unsupported);
        let filter = Arc::new(DslTraversalFilter::parse(Some("accessed > 7d"), None)?);
        let request = required_timestamps_request(filter);
        assert_eq!(
            validate(&request, caps),
            Err(TraversalConfigurationError::UnsupportedTimestampField(
                TimestampField::Accessed
            ))
        );
        let omitted = request
            .observation_plan(ObservationPlan::default().with_timestamps(ObservationMode::Omit));
        assert_eq!(
            validate(&omitted, caps),
            Err(TraversalConfigurationError::OmittedFilterMetadata(
                MetadataFamily::Timestamps
            ))
        );
        let unfiltered = TraversalRequest::new(StoragePath::root()).observation_plan(
            ObservationPlan::default().with_timestamps(ObservationMode::Required),
        );
        assert_eq!(
            validate(&unfiltered, caps),
            Err(TraversalConfigurationError::UnsupportedMetadata(
                MetadataFamily::Timestamps
            ))
        );
        Ok(())
    }

    #[test]
    fn validate_time_conditions_on_both_sides_and_through_wrappers()
    -> Result<(), Box<dyn std::error::Error>> {
        for (include, exclude, expected) in [
            (Some("accessed > 7d"), None, TimestampFields::ACCESSED),
            (None, Some("accessed > 7d"), TimestampFields::ACCESSED),
            (
                Some(r#"accessed > 7d or name == "*.tmp""#),
                None,
                TimestampFields::ACCESSED,
            ),
            (Some("modified > 7d"), None, TimestampFields::MODIFIED),
            (
                Some("modified > 7d"),
                Some("accessed < 2d"),
                TimestampFields::MODIFIED.with(TimestampField::Accessed),
            ),
        ] {
            for wrapped in [false, true] {
                let inner = DslTraversalFilter::parse(include, exclude)?;
                let filter: Arc<dyn TraversalFilter> = if wrapped {
                    Arc::new(ForwardingFilter { inner })
                } else {
                    Arc::new(inner)
                };
                let family = MetadataRequirements::NONE.with(MetadataFamily::Timestamps);
                assert_eq!(filter.required_timestamp_fields(), expected);
                assert_eq!(filter.required_metadata(), family);
                let result = validate(&required_timestamps_request(filter), s3_capabilities());
                if expected.contains(TimestampField::Accessed) {
                    assert_eq!(
                        result,
                        Err(TraversalConfigurationError::UnsupportedTimestampField(
                            TimestampField::Accessed
                        ))
                    );
                } else {
                    assert_eq!(result, Ok((family, expected)));
                }
            }
        }
        Ok(())
    }
}
