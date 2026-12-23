//! Single-use physical handoffs. Only the private authorization owner can finish them.

use super::state::contracts::{CheckpointWrite, StateError, StateStore};
use serde_json::{Map, Value};

mod authorization;

type PublicationError = Box<dyn std::error::Error>;
type Successor = Box<dyn StateStore + Send + Sync>;
pub(in crate::executor) type FamilyScan<'a> =
    Box<dyn Iterator<Item = (String, Map<String, Value>, bool)> + 'a>;

#[async_trait::async_trait]
pub(in crate::executor) trait SuccessorPlacement: Send {
    async fn promote(self: Box<Self>) -> Result<Successor, PublicationError>;
}

pub(in crate::executor) trait DurablePlacement {
    fn install(self: Box<Self>) -> Result<CheckpointWrite, StateError>;
}

type SuccessorFactory<'a> = Box<
    dyn FnOnce() -> Result<(Box<dyn SuccessorPlacement + 'a>, FamilyScan<'a>), PublicationError>
        + Send
        + 'a,
>;
type DurableScan<'a> = Box<dyn FnOnce() -> Result<Option<FamilyScan<'a>>, StateError> + 'a>;

/// Protected successor inputs and their inseparable physical continuation.
/// Dropping this handoff releases protection without publishing.
pub struct SuccessorPublication<'a>(SuccessorSource<'a>);

enum SuccessorSource<'a> {
    #[cfg(test)]
    Direct(Box<dyn SuccessorPlacement + 'a>),
    Numbered {
        family: String,
        raw: Map<String, Value>,
        leaf: String,
        factory: SuccessorFactory<'a>,
    },
}

impl<'a> SuccessorPublication<'a> {
    #[cfg(test)]
    pub(in crate::executor) fn direct(placement: Box<dyn SuccessorPlacement + 'a>) -> Self {
        Self(SuccessorSource::Direct(placement))
    }

    pub(in crate::executor) fn numbered(
        family: String,
        raw: Map<String, Value>,
        leaf: String,
        factory: impl FnOnce() -> Result<(Box<dyn SuccessorPlacement + 'a>, FamilyScan<'a>), PublicationError>
            + Send
            + 'a,
    ) -> Self {
        Self(SuccessorSource::Numbered {
            family,
            raw,
            leaf,
            factory: Box::new(factory),
        })
    }
}

/// Locked durable replacement, with no publicly accessible installer or observations.
pub struct DurablePublication<'a>(DurableSource<'a>);

enum DurableSource<'a> {
    Conflict,
    Direct(Box<dyn DurablePlacement + 'a>),
    Numbered {
        family: String,
        raw: Map<String, Value>,
        placement: Box<dyn DurablePlacement + 'a>,
        scan: DurableScan<'a>,
    },
}

impl<'a> DurablePublication<'a> {
    pub(in crate::executor) fn conflict() -> Self {
        Self(DurableSource::Conflict)
    }

    pub(in crate::executor) fn direct(placement: Box<dyn DurablePlacement + 'a>) -> Self {
        Self(DurableSource::Direct(placement))
    }

    pub(in crate::executor) fn numbered(
        family: String,
        raw: Map<String, Value>,
        placement: Box<dyn DurablePlacement + 'a>,
        scan: impl FnOnce() -> Result<Option<FamilyScan<'a>>, StateError> + 'a,
    ) -> Self {
        Self(DurableSource::Numbered {
            family,
            raw,
            placement,
            scan: Box::new(scan),
        })
    }
}
