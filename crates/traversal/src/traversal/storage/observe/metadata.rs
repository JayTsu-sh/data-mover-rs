//! Reuse listed observations, authorize additional calls, and validate required results.

use super::{ObservationError, ObservationFailure, ReadPlan, entry_failure};

use crate::model::{
    EntryOperationFailure, FailureClass, MetadataCapabilities, MetadataFamily as F,
    MetadataObservation as O, MetadataObservationParts, MetadataObservations, MetadataProvenance,
    ObservationMode as M, ObservationPlan, ObservationSupport as S, Operation, StorageTimestamp,
    TimestampField, TimestampFields, TimestampMetadata, Transience,
};
use crate::storage::{Metadata, SourceDescriptor, StorageRoleFailure};

fn known<T>(mode: M, support: S, value: O<T>) -> O<T> {
    if mode == M::Omit {
        O::NotRequested
    } else if matches!(value, O::Value { .. } | O::NotApplicable | O::Failed { .. }) {
        value
    } else {
        O::unavailable(mode, support)
    }
}

fn apply_support(
    metadata: MetadataObservations,
    plan: ObservationPlan,
    capabilities: MetadataCapabilities,
) -> MetadataObservations {
    let metadata = MetadataObservationParts::from(metadata);
    MetadataObservationParts {
        retained_failures: metadata.retained_failures,
        acl: known(plan.acl(), capabilities.support(F::Acl), metadata.acl),
        xattrs: known(
            plan.xattrs(),
            capabilities.support(F::Xattrs),
            metadata.xattrs,
        ),
        tags: known(plan.tags(), capabilities.support(F::Tags), metadata.tags),
        ownership_mode: known(
            plan.ownership_mode(),
            capabilities.support(F::OwnershipMode),
            metadata.ownership_mode,
        ),
        timestamps: known(
            plan.timestamps(),
            capabilities.support(F::Timestamps),
            metadata.timestamps,
        ),
    }
    .build()
    .unwrap_or_else(|_| unreachable!("bounded observation projection"))
}

/// Version listings carry a modification time, but no per-version optional families.
pub(super) fn record_inline(
    modified: Option<StorageTimestamp>,
    plan: ObservationPlan,
    capabilities: MetadataCapabilities,
) -> MetadataObservations {
    let timestamps = match (plan.timestamps(), modified) {
        (M::Omit, _) => O::NotRequested,
        (_, Some(modified)) => O::Value {
            value: TimestampMetadata {
                accessed: None,
                modified: Some(modified),
                changed: None,
                created: None,
            },
            provenance: MetadataProvenance::Inline,
        },
        _ => O::Unsupported,
    };
    MetadataObservationParts {
        retained_failures: None,
        acl: O::unavailable(plan.acl(), capabilities.support(F::Acl)),
        xattrs: O::unavailable(plan.xattrs(), capabilities.support(F::Xattrs)),
        tags: O::unavailable(plan.tags(), capabilities.support(F::Tags)),
        ownership_mode: O::unavailable(
            plan.ownership_mode(),
            capabilities.support(F::OwnershipMode),
        ),
        timestamps,
    }
    .build()
    .unwrap_or_else(|_| unreachable!("bounded observation projection"))
}

/// A completed snapshot of only information that can be obtained without another call.
pub(super) fn inline(
    role: &dyn Metadata,
    descriptor: &SourceDescriptor,
    plan: ObservationPlan,
) -> Result<MetadataObservations, StorageRoleFailure> {
    let capabilities = role.observation_capabilities();
    if !descriptor.listing.listing_only {
        // The role declined the full plan. Asking for an absent owner as
        // InlineOnly can turn a pending lookup into a terminal failure. Leave
        // it to io_plan, but still ask the role to validate listed timestamps.
        let defer_owner =
            plan.ownership_mode().permits_io() && descriptor.inline_ownership.is_none();
        let inline_plan = F::ALL
            .into_iter()
            .fold(ObservationPlan::default(), |p, family| {
                if plan.mode(family) == M::Omit || (family == F::OwnershipMode && defer_owner) {
                    p
                } else if family == F::Timestamps && plan.timestamps() == M::Required {
                    // observe_listed is always I/O-free. A role may expose partial
                    // time fields for optional filters but reject them when required.
                    p.with_timestamps(M::Required)
                } else {
                    p.with(family, M::InlineOnly)
                }
            });
        if let Some(answer) = role.observe_listed(descriptor, inline_plan) {
            return answer.map(|metadata| apply_support(metadata, plan, capabilities));
        }
    }
    Ok(descriptor.inline_observations(plan, capabilities))
}

fn reusable<T>(value: &O<T>) -> bool {
    matches!(value, O::Value { .. } | O::NotApplicable | O::Failed { .. })
}

fn family_reusable(metadata: &MetadataObservations, family: F, fields: TimestampFields) -> bool {
    match family {
        F::Acl => reusable(metadata.acl()),
        F::Xattrs => reusable(metadata.xattrs()),
        F::Tags => reusable(metadata.tags()),
        F::OwnershipMode => reusable(metadata.ownership_mode()),
        F::Timestamps => match metadata.timestamps() {
            O::Value { value, .. } => fields.iter().all(|field| match field {
                TimestampField::Modified => value.modified.is_some(),
                TimestampField::Accessed => value.accessed.is_some(),
                TimestampField::Created => value.created.is_some(),
                TimestampField::Changed => value.changed.is_some(),
            }),
            other => reusable(other),
        },
    }
}

/// Only requested, still missing, potentially supported families may cause I/O.
pub(super) fn io_plan(
    ReadPlan { plan, fields }: ReadPlan,
    metadata: &MetadataObservations,
    capabilities: MetadataCapabilities,
) -> ObservationPlan {
    F::ALL
        .into_iter()
        .fold(ObservationPlan::default(), |result, family| {
            if plan.mode(family).permits_io()
                && !family_reusable(metadata, family, fields)
                && !matches!(
                    capabilities.support(family),
                    S::Unsupported | S::NotApplicable
                )
            {
                result.with(family, plan.mode(family))
            } else {
                result
            }
        })
}

pub(super) fn merge(
    inline: MetadataObservations,
    observed: MetadataObservations,
    requested: ObservationPlan,
) -> MetadataObservationParts {
    let mut inline = MetadataObservationParts::from(inline);
    let observed = MetadataObservationParts::from(observed);
    for failure in observed.retained_failures.as_deref().unwrap_or_default() {
        if requested.mode(failure.family) != M::Omit {
            inline.retain_failure_summary(*failure);
        }
    }
    if requested.acl() != M::Omit {
        inline.acl = observed.acl;
    }
    if requested.xattrs() != M::Omit {
        inline.xattrs = observed.xattrs;
    }
    if requested.tags() != M::Omit {
        inline.tags = observed.tags;
    }
    if requested.ownership_mode() != M::Omit {
        inline.ownership_mode = observed.ownership_mode;
    }
    if requested.timestamps() != M::Omit {
        match (&inline.timestamps, observed.timestamps) {
            (
                O::Value { value: listed, .. },
                O::Value {
                    mut value,
                    provenance,
                },
            ) => {
                value.accessed = value.accessed.or(listed.accessed);
                value.modified = value.modified.or(listed.modified);
                value.changed = value.changed.or(listed.changed);
                value.created = value.created.or(listed.created);
                inline.timestamps = O::Value { value, provenance };
            }
            (O::Value { .. }, other) if requested.timestamps() == M::BestEffort => {
                if let O::Failed { class, transience } = other {
                    inline.retain_failure_summary(crate::model::MetadataObservationFailure {
                        family: F::Timestamps,
                        class,
                        transience,
                    });
                }
            }
            (_, other) => inline.timestamps = other,
        }
    }
    inline
}

fn missing<T>(observation: &O<T>) -> Option<(FailureClass, Transience)> {
    match observation {
        O::Value { .. } | O::NotApplicable => None,
        O::Failed { class, transience } => Some((*class, *transience)),
        O::Unsupported | O::NotRequested => {
            Some((FailureClass::Unsupported, Transience::Permanent))
        }
    }
}

fn required_record<T>(mode: M, value: &mut O<T>) {
    if mode == M::Required && matches!(value, O::NotRequested | O::Unsupported) {
        *value = O::Failed {
            class: FailureClass::Unsupported,
            transience: Transience::Permanent,
        };
    }
}

/// History records keep individual failures without discarding successfully observed families.
pub(super) fn validate_history(
    descriptor: &SourceDescriptor,
    plan: ObservationPlan,
    metadata: impl Into<MetadataObservationParts>,
) -> Result<MetadataObservations, StorageRoleFailure> {
    let mut metadata = metadata.into();
    required_record(plan.acl(), &mut metadata.acl);
    required_record(plan.xattrs(), &mut metadata.xattrs);
    required_record(plan.tags(), &mut metadata.tags);
    required_record(plan.ownership_mode(), &mut metadata.ownership_mode);
    required_record(plan.timestamps(), &mut metadata.timestamps);
    let relaxed = F::ALL.into_iter().fold(plan, |plan, family| {
        if plan.mode(family) == M::Required {
            plan.with(family, M::BestEffort)
        } else {
            plan
        }
    });
    validate(descriptor, relaxed, metadata).map_err(|error| error.failure)
}

/// The required failure belongs to the child. Report independent optional
/// failures from the latest available snapshot exactly once before that child.
pub(super) fn rejection(
    descriptor: &SourceDescriptor,
    plan: ObservationPlan,
    metadata: &MetadataObservations,
    failure: StorageRoleFailure,
) -> ObservationError {
    ObservationError {
        failure,
        observations: optional_failures(descriptor, plan, metadata),
    }
}

pub(super) fn optional_failures(
    descriptor: &SourceDescriptor,
    plan: ObservationPlan,
    metadata: &MetadataObservations,
) -> Vec<ObservationFailure> {
    let mut observations =
        super::super::output::metadata_failures(&descriptor.path, descriptor.version(), metadata);
    observations.retain(|f| matches!(plan.mode(f.family), M::InlineOnly | M::BestEffort));
    observations
}

// A role may reject a required family before returning any facts (e.g.
// unmapped NFS ownership). Recover only independent, listed evidence. Never
// request a lookup or downgrade the rejection into an optional failure.
fn listed_rejection(
    role: &dyn Metadata,
    descriptor: &SourceDescriptor,
    plan: ObservationPlan,
    failure: StorageRoleFailure,
) -> ObservationError {
    let observations = if F::ALL.into_iter().any(|f| plan.mode(f) == M::Required) {
        listed_failures(role, descriptor, plan, ObservationPlan::default())
    } else {
        Vec::new()
    };
    ObservationError {
        failure,
        observations,
    }
}

/// A failed dependency may have short-circuited the full plan. Recover only
/// independent optional families that have not already been projected.
pub(in crate::traversal::storage) fn listed_failures(
    role: &dyn Metadata,
    descriptor: &SourceDescriptor,
    plan: ObservationPlan,
    projected: ObservationPlan,
) -> Vec<ObservationFailure> {
    let optional = F::ALL
        .into_iter()
        .fold(ObservationPlan::default(), |p, family| {
            if projected.mode(family) == M::Omit
                && matches!(plan.mode(family), M::InlineOnly | M::BestEffort)
            {
                p.with(family, plan.mode(family))
            } else {
                p
            }
        });
    if optional != ObservationPlan::default()
        && let Ok(metadata) = inline(role, descriptor, optional)
    {
        return optional_failures(descriptor, optional, &metadata);
    }
    Vec::new()
}

pub(super) fn validate(
    descriptor: &SourceDescriptor,
    plan: ObservationPlan,
    metadata: impl Into<MetadataObservationParts>,
) -> Result<MetadataObservations, ObservationError> {
    let metadata = metadata
        .into()
        .build()
        .map_err(|_| entry_failure(&descriptor.path, FailureClass::Protocol))
        .map_err(StorageRoleFailure::Entry)?;
    validate_required(descriptor, plan, &metadata, ObservationPlan::default())?;
    Ok(metadata)
}

fn validate_required(
    descriptor: &SourceDescriptor,
    plan: ObservationPlan,
    metadata: &MetadataObservations,
    pending: ObservationPlan,
) -> Result<(), ObservationError> {
    for family in F::ALL {
        if plan.mode(family) != M::Required || pending.mode(family).permits_io() {
            continue;
        }
        let failure = match family {
            F::Acl => missing(metadata.acl()),
            F::Xattrs => missing(metadata.xattrs()),
            F::Tags => missing(metadata.tags()),
            F::OwnershipMode => missing(metadata.ownership_mode()),
            F::Timestamps => missing(metadata.timestamps()),
        };
        if let Some((class, transience)) = failure {
            return Err(rejection(
                descriptor,
                plan,
                metadata,
                StorageRoleFailure::Entry(
                    EntryOperationFailure::new(
                        descriptor.path.clone(),
                        Operation::Observe,
                        class,
                        transience,
                        format!("required metadata was not obtained: {family:?}"),
                    )
                    .unwrap_or_else(|_| unreachable!("static metadata diagnostic")),
                ),
            ));
        }
    }
    Ok(())
}

pub(in crate::traversal::storage) fn without_io(
    role: &dyn Metadata,
    read: ReadPlan,
    descriptor: &SourceDescriptor,
) -> Option<Result<MetadataObservations, ObservationError>> {
    let plan = read.plan;
    if plan == ObservationPlan::default() {
        return Some(Ok(MetadataObservations::default()));
    }
    if descriptor
        .listing
        .history
        .as_deref()
        .is_some_and(|history| {
            history
                .records()
                .iter()
                .any(|record| super::record_needs_role(read, record))
        })
    {
        return None;
    }
    listed_without_io(role, read, descriptor, Purpose::Output)
}

#[derive(Clone, Copy)]
enum Purpose {
    Filter,
    Output,
}

/// A filter reads the key's current metadata. Older versions needed only for output must not
/// delay its decision when the listing already answers those dependencies.
pub(in crate::traversal::storage) fn dependency_without_io(
    role: &dyn Metadata,
    read: ReadPlan,
    descriptor: &SourceDescriptor,
) -> Option<Result<MetadataObservations, ObservationError>> {
    listed_without_io(role, read, descriptor, Purpose::Filter)
}

fn listed_without_io(
    role: &dyn Metadata,
    read: ReadPlan,
    descriptor: &SourceDescriptor,
    purpose: Purpose,
) -> Option<Result<MetadataObservations, ObservationError>> {
    let plan = read.plan;
    if plan == ObservationPlan::default() {
        return Some(Ok(MetadataObservations::default()));
    }
    if !descriptor.listing.listing_only
        && let Some(answer) = role.observe_listed(descriptor, plan)
    {
        return Some(
            answer
                .map_err(|failure| listed_rejection(role, descriptor, plan, failure))
                .and_then(|metadata| {
                    validate(
                        descriptor,
                        plan,
                        apply_support(metadata, plan, role.observation_capabilities()),
                    )
                }),
        );
    }
    let metadata = match inline(role, descriptor, plan) {
        Ok(metadata) => metadata,
        Err(error) => return Some(Err(listed_rejection(role, descriptor, plan, error))),
    };
    let pending = io_plan(read, &metadata, role.observation_capabilities());
    if !descriptor.listing.listing_only && pending.permits_io() {
        // A settled required failure rejects the filter even if another dependency
        // needs I/O. Full output still collects independent lookup diagnostics.
        if matches!(purpose, Purpose::Filter)
            && let Err(error) = validate_required(descriptor, plan, &metadata, pending)
        {
            return Some(Err(error));
        }
        return None;
    }
    Some(validate(descriptor, plan, metadata))
}
