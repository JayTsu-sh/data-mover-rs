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

/// One timestamp field a backend may report independently of the other two.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum TimestampField {
    Accessed,
    Modified,
    Created,
}

/// No-I/O facts about the five metadata families of one connected backend.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct MetadataCapabilities {
    families: [ObservationSupport; 5],
    timestamp_fields: [ObservationSupport; 3],
}

impl MetadataCapabilities {
    /// Records support for one family; all other families retain their values.
    #[must_use]
    pub const fn with(mut self, family: MetadataFamily, support: ObservationSupport) -> Self {
        self.families[family as usize] = support;
        self
    }

    /// Returns support for one family; unspecified families default to `Unknown`.
    #[must_use]
    pub const fn support(self, family: MetadataFamily) -> ObservationSupport {
        self.families[family as usize]
    }

    /// Records support for one timestamp field, e.g. a backend that reports mtime but no atime.
    #[must_use]
    pub const fn with_timestamp_field(
        mut self,
        field: TimestampField,
        support: ObservationSupport,
    ) -> Self {
        self.timestamp_fields[field as usize] = support;
        self
    }

    /// Returns support for one timestamp field. An undeclared field inherits the `Timestamps`
    /// family support, so a family-wide `Unsupported` covers every field.
    #[must_use]
    pub const fn timestamp_field_support(self, field: TimestampField) -> ObservationSupport {
        match self.timestamp_fields[field as usize] {
            ObservationSupport::Unknown => self.families[MetadataFamily::Timestamps as usize],
            support => support,
        }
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
    use super::{MetadataCapabilities, MetadataFamily, ObservationSupport, TimestampField};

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
}
