//! Classify listed children before spending an observation permit.
use super::{ObservationError, assemble, marker, metadata, metadata_without_io};
use crate::model::{EntryKind, FailureClass, ObservationPlan, ObservedEntry};
use crate::storage::{Metadata, SourceDescriptor, StorageRoleFailure};

impl ObservationError {
    pub(in crate::traversal::storage) fn needs_confirmation(&self) -> bool {
        matches!(&self.failure, StorageRoleFailure::Entry(f) if f.class() == FailureClass::NotFound)
    }
}

/// A rejected observation needs only a namespace confirmation. Preserve the
/// listed cause and avoid re-running the filter or any unrelated metadata I/O.
#[derive(Clone)]
pub(in crate::traversal::storage) struct Pending {
    pub(in crate::traversal::storage) descriptor: SourceDescriptor,
    pub(in crate::traversal::storage) rejection: Option<Box<ObservationError>>,
}

/// What the listing's task made of one child.
pub(in crate::traversal::storage) enum Listed {
    /// Observed already: nothing about it needed backend I/O.
    Observed(Result<Box<ObservedEntry>, ObservationError>),
    /// Needs backend I/O (a symlink's target, metadata the listing did not carry), which starts
    /// once the child is admitted.
    Unobserved(Box<Pending>),
}

impl Listed {
    pub(in crate::traversal::storage) fn pending(descriptor: SourceDescriptor) -> Self {
        Self::Unobserved(Box::new(Pending {
            descriptor,
            rejection: None,
        }))
    }

    pub(in crate::traversal::storage) fn rejected(
        descriptor: SourceDescriptor,
        error: ObservationError,
    ) -> Self {
        if error.needs_confirmation() {
            Self::Unobserved(Box::new(Pending {
                descriptor,
                rejection: Some(Box::new(error)),
            }))
        } else {
            Self::Observed(Err(error))
        }
    }

    /// Bytes of the path the child is known by, for the residency probe.
    #[cfg(test)]
    pub(in crate::traversal::storage) fn path_len(&self) -> usize {
        match self {
            Self::Observed(Ok(entry)) => entry.path().as_str().len(),
            Self::Observed(Err(error)) => match &error.failure {
                StorageRoleFailure::Entry(failure) => failure.path().as_str().len(),
                StorageRoleFailure::Session(_) => 0,
            },
            Self::Unobserved(pending) => pending.descriptor.path.as_str().len(),
        }
    }
}

/// Observes `descriptor` without I/O, inside the listing's task, when nothing about it needs
/// any.
pub(in crate::traversal::storage) fn observe_listed(
    metadata_role: &dyn Metadata,
    mut descriptor: SourceDescriptor,
    read: super::ReadPlan,
) -> Listed {
    if let Some(marker) = descriptor.listing.directory_marker.take() {
        return marker::listed(metadata_role, descriptor, *marker, read);
    }
    if descriptor.kind == EntryKind::Symlink {
        return Listed::pending(descriptor);
    }
    let plan = read.plan;
    match metadata_without_io(metadata_role, read, &descriptor) {
        Some(Ok(metadata)) => {
            if plan != ObservationPlan::default()
                && let Some(history) = descriptor.listing.history.as_deref_mut()
            {
                let capabilities = metadata_role.observation_capabilities();
                for record in history.records_mut() {
                    if !record.is_delete_marker() {
                        record.set_metadata(metadata::record_inline(
                            record.modified(),
                            plan,
                            capabilities,
                        ));
                    }
                }
            }
            Listed::Observed(assemble(descriptor, metadata, None).map(Box::new))
        }
        Some(Err(failure)) => Listed::rejected(descriptor, failure),
        None => Listed::pending(descriptor),
    }
}
