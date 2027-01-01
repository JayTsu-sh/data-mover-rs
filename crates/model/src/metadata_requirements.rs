//! Metadata dependencies and instance-specific observation capabilities.

use super::{ObservationMode, ObservationPlan};

/// One independently requested metadata family.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
#[repr(u8)]
pub enum MetadataFamily {
    Acl = 0,
    Xattrs = 1,
    Tags = 2,
    OwnershipMode = 3,
    Timestamps = 4,
}

impl MetadataFamily {
    /// Families in their stable declaration order.
    pub const ALL: [Self; 5] = [
        Self::Acl,
        Self::Xattrs,
        Self::Tags,
        Self::OwnershipMode,
        Self::Timestamps,
    ];
}

/// Families a filter reads. This declares dependencies without requesting any I/O.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct MetadataRequirements(u8);

impl MetadataRequirements {
    /// No metadata dependencies.
    pub const NONE: Self = Self(0);

    /// Adds a family, preserving the existing dependencies.
    #[must_use]
    pub const fn with(self, family: MetadataFamily) -> Self {
        Self(self.0 | (1 << family as u8))
    }

    /// Whether this set contains the family.
    #[must_use]
    pub const fn contains(self, family: MetadataFamily) -> bool {
        self.0 & (1 << family as u8) != 0
    }

    /// Iterates over dependencies in [`MetadataFamily::ALL`] order.
    pub fn iter(self) -> impl Iterator<Item = MetadataFamily> {
        MetadataFamily::ALL
            .into_iter()
            .filter(move |family| self.contains(*family))
    }
}

impl FromIterator<MetadataFamily> for MetadataRequirements {
    fn from_iter<T: IntoIterator<Item = MetadataFamily>>(families: T) -> Self {
        families.into_iter().fold(Self::NONE, Self::with)
    }
}

/// What a connected metadata role can establish without probing individual entries.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ObservationSupport {
    /// This instance can observe the family; individual calls may still fail.
    Supported,
    /// This family has no meaning for any entry on this backend.
    NotApplicable,
    /// This instance cannot obtain the family through additional calls.
    Unsupported,
    /// An implementation must determine support while observing an entry.
    #[default]
    Unknown,
}

/// One field of [`crate::TimestampMetadata`] a backend may report independently of the others.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum TimestampField {
    Accessed,
    Modified,
    Created,
}

impl TimestampField {
    /// Timestamp fields in their stable declaration order.
    pub const ALL: [Self; 3] = [Self::Accessed, Self::Modified, Self::Created];
}

/// Timestamp fields read by a filter or required by a caller. This declares dependencies without
/// requesting any I/O.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct TimestampFields(u8);

impl TimestampFields {
    /// No timestamp dependencies.
    pub const NONE: Self = Self(0);
    /// Last access time (atime).
    pub const ACCESSED: Self = Self(1 << TimestampField::Accessed as u8);
    /// Last content modification time (mtime).
    pub const MODIFIED: Self = Self(1 << TimestampField::Modified as u8);
    /// Birth time (SMB `CreationTime` or filesystem btime).
    pub const CREATED: Self = Self(1 << TimestampField::Created as u8);

    /// Adds a field, preserving the existing dependencies.
    #[must_use]
    pub const fn with(self, field: TimestampField) -> Self {
        Self(self.0 | (1 << field as u8))
    }

    /// Whether this set contains the field.
    #[must_use]
    pub const fn contains(self, field: TimestampField) -> bool {
        self.0 & (1 << field as u8) != 0
    }

    /// Iterates over dependencies in [`TimestampField::ALL`] order.
    pub fn iter(self) -> impl Iterator<Item = TimestampField> {
        TimestampField::ALL
            .into_iter()
            .filter(move |field| self.contains(*field))
    }
}

impl FromIterator<TimestampField> for TimestampFields {
    fn from_iter<T: IntoIterator<Item = TimestampField>>(fields: T) -> Self {
        fields.into_iter().fold(Self::NONE, Self::with)
    }
}

/// No-I/O facts about the five metadata families of one connected backend.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct MetadataCapabilities {
    families: [ObservationSupport; 5],
    timestamp_fields: [Option<ObservationSupport>; TimestampField::ALL.len()],
}

impl MetadataCapabilities {
    /// Records support for one family; all other families retain their values.
    #[must_use]
    pub const fn with(mut self, family: MetadataFamily, support: ObservationSupport) -> Self {
        self.families[family as usize] = support;
        self
    }

    /// Returns effective family support. A backend that can fetch any timestamp
    /// field can observe the family. Other fields still inherit the declared default.
    #[must_use]
    pub const fn support(self, family: MetadataFamily) -> ObservationSupport {
        let declared = self.families[family as usize];
        if matches!(family, MetadataFamily::Timestamps)
            && !matches!(declared, ObservationSupport::Supported)
        {
            let mut index = 0;
            while index < self.timestamp_fields.len() {
                if matches!(
                    self.timestamp_fields[index],
                    Some(ObservationSupport::Supported)
                ) {
                    return ObservationSupport::Supported;
                }
                index += 1;
            }
        }
        declared
    }

    /// Records support for one timestamp field, e.g. a backend that reports mtime but no atime.
    /// Explicitly declared `Unknown` is distinct from an undeclared field and does not inherit
    /// the family support. Prefer declaring individual fields on a default capability set:
    /// fields added later then remain `Unknown` until the adapter opts in. Declaring
    /// `Timestamps` as `Supported` opts into every field without an explicit override.
    #[must_use]
    pub const fn with_timestamp_field(
        mut self,
        field: TimestampField,
        support: ObservationSupport,
    ) -> Self {
        self.timestamp_fields[field as usize] = Some(support);
        self
    }

    /// Returns support for one timestamp field. Only an undeclared field inherits the
    /// `Timestamps` family support, so a family-wide `Unsupported` covers every field unless a
    /// field declares its own support. A supported field can still be missing on an entry.
    /// Use [`TimestampField::ALL`] to enumerate the current backend's capabilities.
    #[must_use]
    pub const fn timestamp_field_support(self, field: TimestampField) -> ObservationSupport {
        match self.timestamp_fields[field as usize] {
            Some(support) => support,
            None => self.families[MetadataFamily::Timestamps as usize],
        }
    }

    /// Decides whether this backend can observe every required timestamp field. Only
    /// `Supported` is sufficient: `Unsupported`, `NotApplicable` and `Unknown` all mean the field
    /// cannot be relied on. Returns the first offending field so callers can report a precise
    /// configuration error without re-implementing the support rules.
    ///
    /// # Errors
    ///
    /// Returns the first required [`TimestampField`] whose support is not `Supported`.
    pub const fn validate_timestamp_fields(
        self,
        required: TimestampFields,
    ) -> Result<(), TimestampField> {
        let mut index = 0;
        while index < TimestampField::ALL.len() {
            let field = TimestampField::ALL[index];
            if required.contains(field)
                && !matches!(
                    self.timestamp_field_support(field),
                    ObservationSupport::Supported
                )
            {
                return Err(field);
            }
            index += 1;
        }
        Ok(())
    }
}

impl ObservationPlan {
    /// Returns the requested observation mode for one family.
    #[must_use]
    pub const fn mode(self, family: MetadataFamily) -> ObservationMode {
        match family {
            MetadataFamily::Acl => self.acl(),
            MetadataFamily::Xattrs => self.xattrs(),
            MetadataFamily::Tags => self.tags(),
            MetadataFamily::OwnershipMode => self.ownership_mode(),
            MetadataFamily::Timestamps => self.timestamps(),
        }
    }

    /// Replaces one family's mode, preserving the other requested modes.
    #[must_use]
    pub const fn with(mut self, family: MetadataFamily, mode: ObservationMode) -> Self {
        self = match family {
            MetadataFamily::Acl => self.with_acl(mode),
            MetadataFamily::Xattrs => self.with_xattrs(mode),
            MetadataFamily::Tags => self.with_tags(mode),
            MetadataFamily::OwnershipMode => self.with_ownership_mode(mode),
            MetadataFamily::Timestamps => self.with_timestamps(mode),
        };
        self
    }

    #[doc(hidden)]
    #[must_use]
    pub fn only(self, requirements: MetadataRequirements) -> Self {
        requirements.iter().fold(Self::default(), |plan, family| {
            plan.with(family, self.mode(family))
        })
    }

    #[doc(hidden)]
    #[must_use]
    pub fn permits_io(self) -> bool {
        MetadataFamily::ALL
            .into_iter()
            .any(|family| self.mode(family).permits_io())
    }
}

impl ObservationMode {
    #[doc(hidden)]
    #[must_use]
    pub const fn permits_io(self) -> bool {
        matches!(self, Self::BestEffort | Self::Required)
    }
}

#[cfg(test)]
mod tests {
    use super::{
        MetadataCapabilities, MetadataFamily, ObservationSupport, TimestampField, TimestampFields,
    };

    #[test]
    fn undeclared_timestamp_field_inherits_the_family_support() {
        let unknown = MetadataCapabilities::default();
        assert_eq!(
            unknown.timestamp_field_support(TimestampField::Accessed),
            ObservationSupport::Unknown
        );
        let unsupported = MetadataCapabilities::default()
            .with(MetadataFamily::Timestamps, ObservationSupport::Unsupported);
        assert_eq!(
            unsupported.timestamp_field_support(TimestampField::Modified),
            ObservationSupport::Unsupported
        );
    }

    #[test]
    fn timestamp_field_support_overrides_only_that_field() {
        let capabilities = MetadataCapabilities::default()
            .with(MetadataFamily::Timestamps, ObservationSupport::Supported)
            .with_timestamp_field(TimestampField::Accessed, ObservationSupport::NotApplicable);
        assert_eq!(
            capabilities.timestamp_field_support(TimestampField::Accessed),
            ObservationSupport::NotApplicable
        );
        assert_eq!(
            capabilities.timestamp_field_support(TimestampField::Modified),
            ObservationSupport::Supported
        );
        assert_eq!(
            capabilities.support(MetadataFamily::Timestamps),
            ObservationSupport::Supported
        );
    }

    #[test]
    fn supported_field_enables_the_family_without_enabling_sibling_fields() {
        use ObservationSupport::{NotApplicable, Supported, Unknown, Unsupported};
        for default in [Unsupported, NotApplicable, Unknown] {
            let capabilities = MetadataCapabilities::default()
                .with_timestamp_field(TimestampField::Accessed, Supported)
                .with(MetadataFamily::Timestamps, default);
            assert_eq!(capabilities.support(MetadataFamily::Timestamps), Supported);
            assert_eq!(
                capabilities.validate_timestamp_fields(TimestampFields::ACCESSED),
                Ok(())
            );
            assert_eq!(
                capabilities.timestamp_field_support(TimestampField::Modified),
                default
            );
            assert_eq!(
                capabilities.validate_timestamp_fields(TimestampFields::MODIFIED),
                Err(TimestampField::Modified)
            );
            assert_eq!(
                capabilities
                    .with_timestamp_field(TimestampField::Accessed, Unknown)
                    .support(MetadataFamily::Timestamps),
                default
            );
        }
    }

    #[test]
    fn explicit_unknown_timestamp_field_does_not_inherit_family_support() {
        let capabilities = MetadataCapabilities::default()
            .with(MetadataFamily::Timestamps, ObservationSupport::Supported)
            .with_timestamp_field(TimestampField::Accessed, ObservationSupport::Unknown);
        assert_eq!(
            capabilities.timestamp_field_support(TimestampField::Accessed),
            ObservationSupport::Unknown
        );
        assert_eq!(
            capabilities.timestamp_field_support(TimestampField::Modified),
            ObservationSupport::Supported
        );
        assert_eq!(
            capabilities.validate_timestamp_fields(TimestampFields::ACCESSED),
            Err(TimestampField::Accessed)
        );
        assert!(
            capabilities
                .validate_timestamp_fields(TimestampFields::MODIFIED)
                .is_ok()
        );
    }

    #[test]
    fn timestamp_field_validation_returns_first_unsupported_field() {
        let s3 = MetadataCapabilities::default()
            .with(MetadataFamily::Timestamps, ObservationSupport::Supported)
            .with_timestamp_field(TimestampField::Accessed, ObservationSupport::NotApplicable)
            .with_timestamp_field(TimestampField::Created, ObservationSupport::NotApplicable);
        assert_eq!(
            s3.validate_timestamp_fields(TimestampFields::MODIFIED),
            Ok(())
        );
        assert_eq!(
            s3.validate_timestamp_fields(TimestampFields::MODIFIED.with(TimestampField::Accessed)),
            Err(TimestampField::Accessed)
        );
        assert_eq!(
            s3.validate_timestamp_fields(TimestampFields::CREATED),
            Err(TimestampField::Created)
        );
        assert_eq!(s3.validate_timestamp_fields(TimestampFields::NONE), Ok(()));

        let unknown = MetadataCapabilities::default();
        assert_eq!(
            unknown.validate_timestamp_fields(TimestampFields::MODIFIED),
            Err(TimestampField::Modified)
        );
    }
}
