//! Single-use physical handoffs. Only the private authorization owner can finish them.

use super::state::contracts::{CheckpointWrite, LockedNamespace, StateError, StateStore};
use serde_json::{Map, Value};

mod authorization;
pub(in crate::executor) use authorization::{VersionedPredecessor, PUBLICATION_ID};

/// Original Gremlin selection; storage cannot inspect its deferred logical result.
pub(in crate::executor) struct SealedPredecessor {
    requirement: Result<Option<String>, String>,
}

impl std::fmt::Debug for SealedPredecessor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SealedPredecessor")
    }
}

/// Minted only after family authorization; resolving it consumes the handoff.
pub(in crate::executor) struct PlacementAuthorization {
    _private: (),
}

/// Physical evidence from the placement's original protected backing.
pub(in crate::executor) enum AliasEvidence {
    Observed(bool),
    DeferredProbe,
}

pub(in crate::executor) enum PredecessorDecision<'a> {
    Probe(PendingProbe<'a>),
    Archive(ArchiveRequest<'a>),
    Accepted(CheckedPredecessor<'a>),
}

pub(in crate::executor) struct PendingProbe<'a> {
    input: &'a SealedPredecessor,
}

pub(in crate::executor) struct ArchiveRequest<'a> {
    input: &'a SealedPredecessor,
    key: &'a str,
}

pub(in crate::executor) struct CheckedPredecessor<'a> {
    input: &'a SealedPredecessor,
}

/// Recovery evidence remains inseparable from its lock keeper until settlement.
/// Dropping this opaque handoff performs no physical operation.
pub struct ProtectedRecovery<'a> {
    packet: Result<RecoveryPacket<'a>, StateError>,
    _keeper: Box<dyn RecoveryKeeper + Send + 'a>,
}

trait RecoveryKeeper {}
impl<T> RecoveryKeeper for T {}

impl<'a> ProtectedRecovery<'a> {
    pub(in crate::executor) fn new(
        packet: Result<RecoveryPacket<'a>, StateError>,
        keeper: impl Send + 'a,
    ) -> Self {
        Self {
            packet,
            _keeper: Box::new(keeper),
        }
    }

    #[cfg(test)]
    pub(in crate::executor) fn clean() -> Self {
        Self::new(Ok(RecoveryPacket::clean()), ())
    }
}

type NamespaceCapture<'a> =
    Box<dyn FnOnce() -> Result<Box<dyn LockedNamespace + 'a>, StateError> + Send + 'a>;

/// Sealed recovery evidence paired with post-settlement capture on the same backing.
/// The capture retains physical protection even if settlement fails.
pub struct ProtectedNamespace<'a> {
    packet: RecoveryPacket<'a>,
    capture: NamespaceCapture<'a>,
}

impl<'a> ProtectedNamespace<'a> {
    pub(in crate::executor) fn new(
        packet: RecoveryPacket<'a>,
        capture: impl FnOnce() -> Result<Box<dyn LockedNamespace + 'a>, StateError> + Send + 'a,
    ) -> Self {
        Self {
            packet,
            capture: Box::new(capture),
        }
    }

    #[cfg(test)]
    pub(in crate::executor) fn ready(namespace: Box<dyn LockedNamespace + 'a>) -> Self {
        Self::new(RecoveryPacket::clean(), move || Ok(namespace))
    }
}

pub(in crate::executor) struct RecoveryPacket<'a>(RecoveryEvidence<'a>);

enum RecoveryEvidence<'a> {
    Clean,
    Pending {
        target: String,
        current: Option<Vec<u8>>,
        unmatched: Box<dyn FnOnce() -> Result<(), StateError> + Send + 'a>,
        committed: Box<dyn FnOnce() -> Result<RecoveryRepair<'a>, StateError> + Send + 'a>,
    },
}

impl<'a> RecoveryPacket<'a> {
    pub(in crate::executor) fn clean() -> Self {
        Self(RecoveryEvidence::Clean)
    }

    pub(in crate::executor) fn pending(
        target: String,
        current: Option<Vec<u8>>,
        unmatched: impl FnOnce() -> Result<(), StateError> + Send + 'a,
        committed: impl FnOnce() -> Result<RecoveryRepair<'a>, StateError> + Send + 'a,
    ) -> Self {
        Self(RecoveryEvidence::Pending {
            target,
            current,
            unmatched: Box::new(unmatched),
            committed: Box::new(committed),
        })
    }
}

pub(in crate::executor) struct RecoveryRepair<'a>(
    Box<dyn FnOnce(Option<String>) -> Result<(), StateError> + Send + 'a>,
);

impl<'a> RecoveryRepair<'a> {
    pub(in crate::executor) fn new(
        repair: impl FnOnce(Option<String>) -> Result<(), StateError> + Send + 'a,
    ) -> Self {
        Self(Box::new(repair))
    }
}

type PublicationError = Box<dyn std::error::Error>;
type Successor = Box<dyn StateStore + Send + Sync>;
pub(in crate::executor) type FamilyScan<'a> =
    Box<dyn Iterator<Item = (String, Map<String, Value>, bool)> + 'a>;

#[async_trait::async_trait]
pub(in crate::executor) trait SuccessorPlacement: Send {
    async fn promote(
        self: Box<Self>,
        authorization: PlacementAuthorization,
    ) -> Result<Successor, PublicationError>;
}

pub(in crate::executor) trait DurablePlacement<'a> {
    fn install(
        self: Box<Self>,
        authorization: PlacementAuthorization,
    ) -> Result<DurableInstall<'a>, StateError>;
}

pub(in crate::executor) enum DurableInstall<'a> {
    Written(CheckpointWrite),
    FailedPrecommit {
        error: String,
        recovery: ProtectedRecovery<'a>,
    },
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
    Direct(Box<dyn DurablePlacement<'a> + 'a>),
    Numbered {
        family: String,
        raw: Map<String, Value>,
        placement: Box<dyn DurablePlacement<'a> + 'a>,
        scan: DurableScan<'a>,
    },
}

impl<'a> DurablePublication<'a> {
    pub(in crate::executor) fn conflict() -> Self {
        Self(DurableSource::Conflict)
    }

    pub(in crate::executor) fn direct(placement: Box<dyn DurablePlacement<'a> + 'a>) -> Self {
        Self(DurableSource::Direct(placement))
    }

    pub(in crate::executor) fn numbered(
        family: String,
        raw: Map<String, Value>,
        placement: Box<dyn DurablePlacement<'a> + 'a>,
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
