use std::fmt;

use crate::model::{
    MetadataCapabilities, MetadataFamily, MetadataRequirements, ObservationMode,
    ObservationSupport, TimestampField, TimestampFields,
};

use super::TraversalRequest;

/// A request the traversal source cannot satisfy.
///
/// Initial admission runs before listing or metadata I/O. During ordinary recovery,
/// the traversal checks each replacement connection before probing the failed read
/// and again after a successful probe. A refusal can therefore follow earlier item
/// delivery or a probe read. The rejected connection contributes no `Resumed` event
/// or successful recovery.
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

/// Keep policy construction on the same capability snapshot that passed admission.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct MetadataAdmission {
    pub(super) requirements: MetadataRequirements,
    pub(super) capabilities: MetadataCapabilities,
}

pub(super) fn validate(
    request: &TraversalRequest,
    capabilities: MetadataCapabilities,
) -> Result<MetadataAdmission, TraversalConfigurationError> {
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
    Ok(MetadataAdmission {
        requirements,
        capabilities,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crate::DslTraversalFilter;
    use crate::model::{
        MetadataCapabilities, MetadataFamily, ObservationMode, ObservationPlan, ObservationSupport,
        StoragePath, TimestampField,
    };
    use crate::traversal::{TraversalFilter, TraversalRequest};

    use super::{TraversalConfigurationError, validate};

    fn required_timestamps_request(filter: Arc<dyn TraversalFilter>) -> TraversalRequest {
        TraversalRequest::new(StoragePath::root())
            .observation_plan(ObservationPlan::default().with_timestamps(ObservationMode::Required))
            .filter(filter)
    }

    #[test]
    fn unsupported_filter_field_precedes_required_family_but_not_omission()
    -> Result<(), Box<dyn std::error::Error>> {
        let caps = MetadataCapabilities::default()
            .with(MetadataFamily::Timestamps, ObservationSupport::Unsupported);
        let filter = Arc::new(DslTraversalFilter::parse(Some("modified > 7d"), None)?);
        let request = required_timestamps_request(filter);
        assert_eq!(
            validate(&request, caps),
            Err(TraversalConfigurationError::UnsupportedTimestampField(
                TimestampField::Modified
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
    fn modified_filter_checks_field_support_before_listing()
    -> Result<(), Box<dyn std::error::Error>> {
        let caps = MetadataCapabilities::default()
            .with(MetadataFamily::Timestamps, ObservationSupport::Supported)
            .with_timestamp_field(TimestampField::Modified, ObservationSupport::NotApplicable);
        let filter = Arc::new(DslTraversalFilter::parse(None, Some("modified < 7d"))?);
        assert_eq!(
            validate(&required_timestamps_request(filter), caps),
            Err(TraversalConfigurationError::UnsupportedTimestampField(
                TimestampField::Modified
            ))
        );
        Ok(())
    }
}
