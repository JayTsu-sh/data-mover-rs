//! Compiling a metadata plan: which families a copy carries, exactly or with which loss, and the
//! mutations that carry them — decided before any write is issued.

use super::acl_mapping;
use super::{
    AclTarget, FamilyMapping, LossReport, MappingDecision, MetadataFamily, MetadataPlan,
    MetadataPlanError, MetadataPlanRequest, MetadataPolicies, MetadataPolicy, OwnershipTarget,
    RefusalCause, SemanticLoss, SkippedFamily, TimestampTargetCapability, ValueTarget,
};
use crate::model::{
    EntryKind, FailureClass, MetadataObservation, StorageTimestamp, TimePrecision,
    TimestampMetadata, Transience, without_unowned_set_id,
};
use crate::storage::MetadataMutation;

/// Compiles captured copy facts without fabricating numeric owner/group IDs.
/// A partial timestamp observation must include mtime when the copy requires it and the
/// target stores it. Scans and explicit metadata updates may still use individual fields.
/// Directory setgid controls inheritance; file set-id requires the corresponding owner.
///
/// # Errors
/// Returns a planning error when requested metadata cannot be safely mapped to the target.
pub fn compile_copied_metadata_plan(
    request: &MetadataPlanRequest<'_>,
    mode_without_ownership: Option<u32>,
    owner_names_unmapped: bool,
    auto_acl_mapping: bool,
    entry_kind: EntryKind,
) -> Result<MetadataPlan, MetadataPlanError> {
    let policy = request.policies.get(MetadataFamily::Timestamps);
    if policy != MetadataPolicy::Omit
        && let TimestampTargetCapability::Supported(target) = request.target.timestamps
        && target.modified
        && let Some(times) = request.observations.timestamps().value()
        && times.modified.is_none()
    {
        // A usable atime/ctime can coexist with the failure to obtain mtime.
        // Preserve its cause just as for a failed family without a partial value.
        let failure = request
            .observations
            .failures()
            .find(|failure| failure.family == MetadataFamily::Timestamps)
            .map(|failure| (failure.class, failure.transience))
            .or_else(|| {
                (policy != MetadataPolicy::BestEffort && *times != NO_TIMES)
                    .then_some((FailureClass::Protocol, Transience::Permanent))
            });
        if let Some((class, transience)) = failure {
            return Err(MetadataPlanError::new(
                MetadataFamily::Timestamps,
                policy,
                RefusalCause::SourceObservationFailed { class, transience },
            ));
        }
    }
    let mut plan = compile_copied_observations(
        request,
        mode_without_ownership,
        auto_acl_mapping,
        entry_kind,
    )?;
    if let Some(mode) = mode_without_ownership
        .filter(|_| request.policies.get(MetadataFamily::OwnershipMode) != MetadataPolicy::Omit)
    {
        let family = MetadataFamily::OwnershipMode;
        // This alternative observation replaces the absent numeric ownership family.
        plan.mappings.retain(|value| value.family != family);
        plan.mutations.retain(|(value, _)| *value != family);
        plan.losses.0.retain(|(value, _)| *value != family);
        plan.skipped.retain(|value| value.family != family);
        let supported = matches!(
            request.target.ownership_mode,
            OwnershipTarget::Numeric | OwnershipTarget::ModeOnly | OwnershipTarget::NotPermitted
        );
        drop_with_loss(
            &mut plan,
            family,
            request.policies.get(family),
            match (supported, owner_names_unmapped) {
                (true, true) => SemanticLoss::OwnerAndGroupUnmapped,
                (true, false) => SemanticLoss::OwnerAndGroupDropped,
                (false, _) => SemanticLoss::OwnershipModeDropped,
            },
        )?;
        if supported {
            // The ownership mutation was just retained away, so every mutation left is one that
            // has to observe the new mode: the ACL is recomputed by it, and the timestamps have
            // to be stamped after it. Front of the queue is the only correct place.
            plan.mutations.insert(
                0,
                (family, MetadataMutation::Mode(mode_only(mode, entry_kind))),
            );
        }
    }
    Ok(plan)
}

/// Compiles all mappings before a target mutation can be issued.
///
/// # Errors
/// Returns the first policy, observation, capability, or principal-mapping refusal.
pub fn compile_metadata_plan(
    request: &MetadataPlanRequest<'_>,
) -> Result<MetadataPlan, MetadataPlanError> {
    compile_metadata_plan_inner(request, false, None, EntryKind::File)
}

fn compile_metadata_plan_inner(
    request: &MetadataPlanRequest<'_>,
    auto_acl_mapping: bool,
    mode_hint: Option<u32>,
    entry_kind: EntryKind,
) -> Result<MetadataPlan, MetadataPlanError> {
    let mut plan = MetadataPlan {
        mappings: Vec::with_capacity(5),
        mutations: Vec::with_capacity(5),
        losses: LossReport::default(),
        skipped: Vec::new(),
        acl_copy: None,
        acl_source_binding: None,
    };
    // Ownership first, and mode with it: writing permission bits recomputes the ACL — the POSIX
    // mask entry, and on most NFSv4 servers (ONTAP among them) the whole ACL. Compiling the ACL
    // first would put it earlier in `mutations`, which is also the order they are applied in, so
    // the copied ACL would be silently overwritten by the mode that follows it and the report
    // would still say it was applied.
    compile_ownership(request, &mut plan, entry_kind)?;
    compile_acl(request, &mut plan, auto_acl_mapping, mode_hint)?;
    compile_value(
        MetadataFamily::Xattrs,
        request.observations.xattrs(),
        request.target.xattrs,
        request.policies,
        &mut plan,
        |value| MetadataMutation::Xattrs(value.clone()),
    )?;
    compile_value(
        MetadataFamily::Tags,
        request.observations.tags(),
        request.target.tags,
        request.policies,
        &mut plan,
        |value| MetadataMutation::Tags(value.clone()),
    )?;
    compile_timestamps(request, &mut plan)?;
    Ok(plan)
}

/// The mode a copy writes when it does not carry owner and group: the file ends up owned by
/// whoever writes it, so executable set-id bits cannot go with it (`model::without_unowned_set_id`). The copy
/// path also restores directory metadata: its setgid bit controls group inheritance.
const fn mode_only(mode: u32, entry_kind: EntryKind) -> u32 {
    without_unowned_set_id(
        mode & 0o7777,
        false,
        false,
        matches!(entry_kind, EntryKind::Directory),
    )
}

fn compile_copied_observations(
    request: &MetadataPlanRequest<'_>,
    mode_without_ownership: Option<u32>,
    auto_acl_mapping: bool,
    entry_kind: EntryKind,
) -> Result<MetadataPlan, MetadataPlanError> {
    // A copy never fetches object tags that its destination cannot store. Keep that known
    // destination refusal distinct from a source that was simply not observed.
    let tags_unstored = request.target.tags == ValueTarget::Unsupported
        && request.policies.get(MetadataFamily::Tags) != MetadataPolicy::Omit;
    let policies = if tags_unstored {
        request.policies.with_tags(MetadataPolicy::Omit)
    } else {
        request.policies
    };
    let projected = MetadataPlanRequest {
        observations: request.observations,
        target: request.target,
        policies: if mode_without_ownership.is_some() {
            policies.with_ownership_mode(MetadataPolicy::Omit)
        } else {
            policies
        },
        principal_mapper: request.principal_mapper,
    };
    let mut plan = compile_metadata_plan_inner(
        &projected,
        auto_acl_mapping,
        mode_without_ownership,
        entry_kind,
    )?;
    if tags_unstored {
        plan.mappings
            .retain(|mapping| mapping.family != MetadataFamily::Tags);
        unavailable(
            &mut plan,
            MetadataFamily::Tags,
            request.policies.get(MetadataFamily::Tags),
            MappingDecision::Unsupported,
            RefusalCause::DestinationCannotStore,
        )?;
    }
    Ok(plan)
}

/// Plans explicit refusal or omission outcomes without observing source data.
/// 目标完全不能存储时传入 DestinationCannotStore；所有非 Omit 类别记为跳过，
/// 不读取源端，也不把 `RequireExact` 转为严格编译失败。
#[must_use]
pub fn compile_unavailable_plan(policies: MetadataPolicies, reason: RefusalCause) -> MetadataPlan {
    let mut plan = MetadataPlan {
        mappings: Vec::with_capacity(5),
        mutations: Vec::new(),
        losses: LossReport::default(),
        skipped: Vec::new(),
        acl_copy: None,
        acl_source_binding: None,
    };
    for family in [
        MetadataFamily::OwnershipMode,
        MetadataFamily::Acl,
        MetadataFamily::Xattrs,
        MetadataFamily::Tags,
        MetadataFamily::Timestamps,
    ] {
        if policies.get(family) == MetadataPolicy::Omit {
            plan.mappings.push(FamilyMapping {
                family,
                decision: MappingDecision::OmittedByPolicy,
            });
            continue;
        }
        plan.mappings.push(FamilyMapping {
            family,
            decision: MappingDecision::Unsupported,
        });
        plan.skipped.push(SkippedFamily { family, reason });
    }
    plan
}

fn compile_acl(
    request: &MetadataPlanRequest<'_>,
    plan: &mut MetadataPlan,
    auto_acl_mapping: bool,
    mode_hint: Option<u32>,
) -> Result<(), MetadataPlanError> {
    let family = MetadataFamily::Acl;
    let policy = request.policies.get(family);
    if auto_acl_mapping && policy != MetadataPolicy::Omit {
        return acl_mapping::compile(request, plan, mode_hint);
    }
    if policy == MetadataPolicy::RequireExact
        && matches!(
            request.observations.acl(),
            MetadataObservation::NotApplicable
        )
    {
        return Err(MetadataPlanError::new(
            family,
            policy,
            RefusalCause::SourceCannotObserve,
        ));
    }
    let Some(value) = observed_value(request.observations.acl(), family, policy, plan)? else {
        return Ok(());
    };
    match request.target.acl {
        AclTarget::Encoding(encoding) if encoding == value.encoding() => {
            exact(plan, family, MetadataMutation::Acl(value.clone()));
            Ok(())
        }
        // Not a downgrade: without an external mapping the destination cannot hold this ACL at
        // all, so `AllowKnownLoss`, which requires the family to be carried, refuses too.
        AclTarget::Encoding(destination) => unavailable(
            plan,
            family,
            policy,
            MappingDecision::RequiresExternalMapping,
            RefusalCause::EncodingsDiffer {
                source: value.encoding(),
                destination,
            },
        ),
        AclTarget::Unsupported => unavailable(
            plan,
            family,
            policy,
            MappingDecision::Unsupported,
            RefusalCause::DestinationCannotStore,
        ),
        AclTarget::NotApplicable => drop_with_loss(plan, family, policy, SemanticLoss::AclDropped),
    }
}

fn compile_value<T>(
    family: MetadataFamily,
    observation: &MetadataObservation<T>,
    target: ValueTarget,
    policies: MetadataPolicies,
    plan: &mut MetadataPlan,
    mutation: impl FnOnce(&T) -> MetadataMutation,
) -> Result<(), MetadataPlanError> {
    let policy = policies.get(family);
    let Some(value) = observed_value(observation, family, policy, plan)? else {
        return Ok(());
    };
    match target {
        ValueTarget::Supported => {
            exact(plan, family, mutation(value));
            Ok(())
        }
        ValueTarget::Unsupported => unavailable(
            plan,
            family,
            policy,
            MappingDecision::Unsupported,
            RefusalCause::DestinationCannotStore,
        ),
        ValueTarget::NotApplicable => {
            let loss = match family {
                MetadataFamily::Xattrs => SemanticLoss::XattrsDropped,
                MetadataFamily::Tags => SemanticLoss::TagsDropped,
                _ => unreachable!("value metadata is xattrs or tags"),
            };
            drop_with_loss(plan, family, policy, loss)
        }
    }
}

fn compile_ownership(
    request: &MetadataPlanRequest<'_>,
    plan: &mut MetadataPlan,
    entry_kind: EntryKind,
) -> Result<(), MetadataPlanError> {
    let family = MetadataFamily::OwnershipMode;
    let policy = request.policies.get(family);
    let Some(value) = observed_value(request.observations.ownership_mode(), family, policy, plan)?
    else {
        return Ok(());
    };
    match request.target.ownership_mode {
        OwnershipTarget::Numeric => {
            exact(plan, family, MetadataMutation::NumericOwnership(*value));
            Ok(())
        }
        OwnershipTarget::ExternalMapping => {
            let Some(mapper) = request.principal_mapper else {
                return if policy == MetadataPolicy::AllowKnownLoss {
                    drop_with_loss(plan, family, policy, SemanticLoss::OwnershipModeDropped)
                } else {
                    unavailable(
                        plan,
                        family,
                        policy,
                        MappingDecision::RequiresExternalMapping,
                        RefusalCause::PrincipalMapperMissing,
                    )
                };
            };
            let ownership = mapper.map(*value).map_err(|_| {
                MetadataPlanError::new(family, policy, RefusalCause::PrincipalMappingFailed)
            })?;
            exact(plan, family, MetadataMutation::MappedOwnership(ownership));
            Ok(())
        }
        OwnershipTarget::ModeOnly => carry_mode_only(
            plan,
            policy,
            SemanticLoss::OwnerAndGroupDropped,
            value.mode & 0o7777,
        ),
        OwnershipTarget::NotPermitted => carry_mode_only(
            plan,
            policy,
            SemanticLoss::OwnerAndGroupNotPermitted,
            mode_only(value.mode, entry_kind),
        ),
        OwnershipTarget::Unsupported => unavailable(
            plan,
            family,
            policy,
            MappingDecision::Unsupported,
            RefusalCause::DestinationCannotStore,
        ),
        OwnershipTarget::NotApplicable => {
            drop_with_loss(plan, family, policy, SemanticLoss::OwnershipModeDropped)
        }
    }
}

const NO_TIMES: TimestampMetadata = TimestampMetadata {
    accessed: None,
    modified: None,
    changed: None,
    created: None,
};

/// Carries the mode without owner and group, naming why they are not carried.
fn carry_mode_only(
    plan: &mut MetadataPlan,
    policy: MetadataPolicy,
    loss: SemanticLoss,
    mode: u32,
) -> Result<(), MetadataPlanError> {
    let family = MetadataFamily::OwnershipMode;
    if matches!(policy, MetadataPolicy::RequireExact) {
        return Err(MetadataPlanError::new(
            family,
            policy,
            RefusalCause::LossRejected(loss),
        ));
    }
    plan.losses.0.push((family, loss));
    plan.mappings.push(FamilyMapping {
        family,
        decision: MappingDecision::Lossy(vec![loss]),
    });
    plan.mutations.push((family, MetadataMutation::Mode(mode)));
    Ok(())
}

fn compile_timestamps(
    request: &MetadataPlanRequest<'_>,
    plan: &mut MetadataPlan,
) -> Result<(), MetadataPlanError> {
    let family = MetadataFamily::Timestamps;
    let policy = request.policies.get(family);
    let Some(value) = observed_value(request.observations.timestamps(), family, policy, plan)?
    else {
        return Ok(());
    };
    let target = match request.target.timestamps {
        TimestampTargetCapability::Supported(target) => target,
        TimestampTargetCapability::Unsupported => {
            return unavailable(
                plan,
                family,
                policy,
                MappingDecision::Unsupported,
                RefusalCause::DestinationCannotStore,
            );
        }
        TimestampTargetCapability::NotApplicable => {
            let mut losses = Vec::new();
            if value.accessed.is_some() {
                losses.push(SemanticLoss::AccessedTimestampDropped);
            }
            if value.modified.is_some() {
                losses.push(SemanticLoss::ModifiedTimestampDropped);
            }
            if value.created.is_some() {
                losses.push(SemanticLoss::CreatedTimestampDropped);
            }
            return drop_with_losses(plan, family, policy, losses);
        }
    };
    let mut losses = Vec::new();
    let mapped = TimestampMetadata {
        accessed: map_timestamp(
            value.accessed,
            target.accessed,
            target.precision,
            SemanticLoss::AccessedTimestampDropped,
            &mut losses,
        ),
        modified: map_timestamp(
            value.modified,
            target.modified,
            target.precision,
            SemanticLoss::ModifiedTimestampDropped,
            &mut losses,
        ),
        changed: None,
        created: map_timestamp(
            value.created,
            target.created,
            target.precision,
            SemanticLoss::CreatedTimestampDropped,
            &mut losses,
        ),
    };
    if mapped == NO_TIMES {
        return drop_with_losses(plan, family, policy, losses);
    }
    if losses.is_empty() {
        exact(plan, family, MetadataMutation::Timestamps(mapped));
        return Ok(());
    }
    if matches!(policy, MetadataPolicy::RequireExact) {
        return Err(MetadataPlanError::new(
            family,
            policy,
            RefusalCause::LossRejected(losses[0]),
        ));
    }
    for loss in &losses {
        plan.losses.0.push((family, *loss));
    }
    plan.mappings.push(FamilyMapping {
        family,
        decision: MappingDecision::Lossy(losses),
    });
    plan.mutations
        .push((family, MetadataMutation::Timestamps(mapped)));
    Ok(())
}

fn map_timestamp(
    value: Option<StorageTimestamp>,
    supported: bool,
    precision: TimePrecision,
    dropped: SemanticLoss,
    losses: &mut Vec<SemanticLoss>,
) -> Option<StorageTimestamp> {
    let value = value?;
    if !supported {
        losses.push(dropped);
        return None;
    }
    if value.precision() > precision {
        losses.push(SemanticLoss::TimestampPrecisionReduced);
        let step = precision_step(precision);
        let nanos = value.unix_nanos().div_euclid(step) * step;
        return StorageTimestamp::new(nanos, precision).ok();
    }
    Some(value)
}

const fn precision_step(precision: TimePrecision) -> i128 {
    match precision {
        TimePrecision::Seconds => 1_000_000_000,
        TimePrecision::Milliseconds => 1_000_000,
        TimePrecision::Microseconds => 1_000,
        TimePrecision::HundredNanoseconds => 100,
        TimePrecision::Nanoseconds => 1,
    }
}

fn observed_value<'a, T>(
    observation: &'a MetadataObservation<T>,
    family: MetadataFamily,
    policy: MetadataPolicy,
    plan: &mut MetadataPlan,
) -> Result<Option<&'a T>, MetadataPlanError> {
    if policy == MetadataPolicy::Omit {
        plan.mappings.push(FamilyMapping {
            family,
            decision: MappingDecision::OmittedByPolicy,
        });
        return Ok(None);
    }
    match observation {
        MetadataObservation::Value { value, .. } => Ok(Some(value)),
        MetadataObservation::NotRequested => {
            if policy != MetadataPolicy::BestEffort {
                return Err(MetadataPlanError::new(
                    family,
                    policy,
                    RefusalCause::SourceDidNotObserve,
                ));
            }
            plan.mappings.push(FamilyMapping {
                family,
                decision: MappingDecision::NotObserved,
            });
            Ok(None)
        }
        MetadataObservation::NotApplicable => {
            plan.mappings.push(FamilyMapping {
                family,
                decision: MappingDecision::NotApplicable,
            });
            Ok(None)
        }
        MetadataObservation::Unsupported => unavailable(
            plan,
            family,
            policy,
            MappingDecision::Unsupported,
            RefusalCause::SourceCannotObserve,
        )
        .map(|()| None),
        MetadataObservation::Failed { class, transience } => Err(MetadataPlanError::new(
            family,
            policy,
            RefusalCause::SourceObservationFailed {
                class: *class,
                transience: *transience,
            },
        )),
    }
}

fn drop_with_loss(
    plan: &mut MetadataPlan,
    family: MetadataFamily,
    policy: MetadataPolicy,
    loss: SemanticLoss,
) -> Result<(), MetadataPlanError> {
    drop_with_losses(plan, family, policy, vec![loss])
}

fn drop_with_losses(
    plan: &mut MetadataPlan,
    family: MetadataFamily,
    policy: MetadataPolicy,
    losses: Vec<SemanticLoss>,
) -> Result<(), MetadataPlanError> {
    match policy {
        // Nothing to lose — no value was there to drop — so nothing for a policy to refuse, and
        // "lossy" or "omitted" would both misreport it.
        _ if losses.is_empty() => {
            plan.mappings.push(FamilyMapping {
                family,
                decision: MappingDecision::NotApplicable,
            });
            Ok(())
        }
        MetadataPolicy::AllowKnownLoss | MetadataPolicy::BestEffort => {
            plan.losses
                .0
                .extend(losses.iter().map(|loss| (family, *loss)));
            plan.mappings.push(FamilyMapping {
                family,
                decision: MappingDecision::Lossy(losses),
            });
            Ok(())
        }
        MetadataPolicy::RequireExact | MetadataPolicy::Omit => Err(MetadataPlanError::new(
            family,
            policy,
            RefusalCause::LossRejected(losses[0]),
        )),
    }
}

fn exact(plan: &mut MetadataPlan, family: MetadataFamily, mutation: MetadataMutation) {
    plan.mappings.push(FamilyMapping {
        family,
        decision: MappingDecision::Exact,
    });
    plan.mutations.push((family, mutation));
}

fn unavailable(
    plan: &mut MetadataPlan,
    family: MetadataFamily,
    policy: MetadataPolicy,
    decision: MappingDecision,
    cause: RefusalCause,
) -> Result<(), MetadataPlanError> {
    if policy == MetadataPolicy::BestEffort {
        plan.mappings.push(FamilyMapping { family, decision });
        plan.skipped.push(SkippedFamily {
            family,
            reason: cause,
        });
        return Ok(());
    }
    Err(MetadataPlanError::new(family, policy, cause))
}
