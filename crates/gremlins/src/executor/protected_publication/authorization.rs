use super::*;
use crate::executor::gremlin::{
    protected_source_id, protected_winner, DefinitionReadError, Gremlin,
};
use crate::executor::state::contracts::{CheckpointSnapshot, CheckpointVersion};

pub(in crate::executor) const PUBLICATION_ID: &str = "resume_publication_id";

#[derive(Debug)]
pub(in crate::executor) struct VersionedPredecessor {
    expected: CheckpointVersion,
    sealed: SealedPredecessor,
}

impl VersionedPredecessor {
    pub(in crate::executor) fn expected(&self) -> &CheckpointVersion {
        &self.expected
    }

    pub(in crate::executor) fn sealed(&self) -> &SealedPredecessor {
        &self.sealed
    }
}

impl Gremlin {
    pub(in crate::executor) fn decode_live_predecessor(
        snapshot: &CheckpointSnapshot,
    ) -> Result<(Map<String, Value>, VersionedPredecessor), StateError> {
        let raw = snapshot.decode_object()?;
        let predecessor = VersionedPredecessor {
            expected: snapshot.version().clone(),
            sealed: SealedPredecessor {
                requirement: Self::select_predecessor(&raw).and_then(|input| input.requirement),
            },
        };
        Ok((raw, predecessor))
    }

    pub(in crate::executor) fn select_predecessor(
        raw: &Map<String, Value>,
    ) -> Result<SealedPredecessor, String> {
        let selected = match raw.get("definition_revision") {
            Some(Value::String(id)) => Some(id.clone()),
            Some(_) => return Err(DefinitionReadError::InvalidRevision.to_string()),
            None => None,
        };
        Ok(SealedPredecessor {
            requirement: Ok(selected),
        })
    }
}

impl PlacementAuthorization {
    pub(in crate::executor) fn decide<'a>(
        self,
        input: &'a SealedPredecessor,
        evidence: AliasEvidence,
    ) -> Result<PredecessorDecision<'a>, String> {
        match input.requirement.as_ref().map_err(Clone::clone)? {
            Some(key) => Ok(PredecessorDecision::Archive(ArchiveRequest { input, key })),
            None => match evidence {
                AliasEvidence::DeferredProbe => {
                    Ok(PredecessorDecision::Probe(PendingProbe { input }))
                }
                AliasEvidence::Observed(present) => PendingProbe { input }
                    .observe(present)
                    .map(PredecessorDecision::Accepted),
            },
        }
    }
}

impl<'a> PendingProbe<'a> {
    pub(in crate::executor) fn observe(
        self,
        present: bool,
    ) -> Result<CheckedPredecessor<'a>, String> {
        if present {
            return Err(DefinitionReadError::MissingRevision.to_string());
        }
        Ok(CheckedPredecessor { input: self.input })
    }
}

impl<'a> ArchiveRequest<'a> {
    pub(in crate::executor) fn key(&self) -> &str {
        self.key
    }

    pub(in crate::executor) fn checked<T, E>(
        self,
        lookup: Result<T, E>,
    ) -> Result<(CheckedPredecessor<'a>, T), E> {
        let value = lookup?;
        Ok((CheckedPredecessor { input: self.input }, value))
    }
}

impl CheckedPredecessor<'_> {
    pub(in crate::executor) fn consume(self, input: &SealedPredecessor) -> Result<(), String> {
        if std::ptr::eq(self.input, input) {
            Ok(())
        } else {
            Err("predecessor authorization input mismatch".into())
        }
    }
}

impl Gremlin {
    pub(in crate::executor) async fn publish_successor(
        publication: SuccessorPublication<'_>,
    ) -> Result<Successor, PublicationError> {
        let placement = authorize_successor(publication)?;
        placement
            .promote(PlacementAuthorization { _private: () })
            .await
    }

    pub(in crate::executor) fn publish_durable(
        publication: DurablePublication<'_>,
    ) -> Result<CheckpointWrite, StateError> {
        let placement = match publication.0 {
            DurableSource::Conflict => return Ok(CheckpointWrite::Conflict),
            DurableSource::Direct(placement) => placement,
            DurableSource::Numbered {
                family,
                raw,
                placement,
                scan,
            } => {
                if protected_source_id(&raw) == Some(family.as_str()) {
                    if let Some(observations) = scan()? {
                        let same = protected_winner(&family, observations)
                            .map_err(|error| StateError::Other(error.to_string()))?;
                        if !same {
                            return Ok(CheckpointWrite::Conflict);
                        }
                    }
                }
                placement
            }
        };
        match placement.install(PlacementAuthorization { _private: () })? {
            DurableInstall::Written(outcome) => Ok(outcome),
            DurableInstall::FailedPrecommit { error, recovery } => {
                let ProtectedRecovery { packet, _keeper } = recovery;
                let settlement = packet.and_then(settle_recovery);
                let result = Err(StateError::Other(match settlement {
                    Ok(_) => format!("failed to publish resume state: {error}"),
                    Err(recovery) => format!(
                        "failed to publish resume state: {error}; recovery failed: {recovery}"
                    ),
                }));
                drop(_keeper);
                result
            }
        }
    }
}

impl Gremlin {
    pub(in crate::executor) fn recover_checkpoint(
        store: &dyn StateStore,
    ) -> Result<crate::executor::state::contracts::CheckpointRecovery, StateError> {
        let ProtectedRecovery { packet, _keeper } = store.begin_checkpoint_recovery()?;
        let result = packet.and_then(settle_recovery);
        drop(_keeper);
        result
    }

    pub(in crate::executor) async fn acquire_namespace(
        store: &dyn StateStore,
    ) -> Result<Box<dyn LockedNamespace + '_>, StateError> {
        let ProtectedNamespace { packet, capture } = store.begin_namespace().await?;
        let settlement = settle_recovery(packet);
        match settlement {
            Ok(_) => capture(),
            Err(error) => {
                drop(capture);
                Err(error)
            }
        }
    }
}

fn indeterminate(evidence: &str, cause: impl std::fmt::Display) -> StateError {
    StateError::Other(format!(
        "resume recovery indeterminate: {evidence}: {cause}"
    ))
}

fn compared_target(current: &[u8], target: &str) -> Result<Option<Map<String, Value>>, StateError> {
    let current: Map<String, Value> = serde_json::from_slice(current)
        .map_err(|error| indeterminate("invalid current checkpoint object", error))?;
    let target: Map<String, Value> = serde_json::from_str(target)
        .map_err(|error| indeterminate("invalid journal target object", error))?;
    let target_id = target
        .get(PUBLICATION_ID)
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .ok_or_else(|| {
            indeterminate(
                "invalid journal target publication ID",
                "expected a nonempty string",
            )
        })?;
    let matched = match current.get(PUBLICATION_ID) {
        None => false,
        Some(Value::String(id)) if !id.is_empty() => id == target_id,
        Some(_) => {
            return Err(indeterminate(
                "invalid current checkpoint publication ID",
                "expected a nonempty string",
            ))
        }
    };
    Ok(matched.then_some(target))
}

fn recovery_revision(target: &Map<String, Value>) -> Result<Option<String>, StateError> {
    match target.get("definition_revision") {
        None => Ok(None),
        Some(Value::String(id))
            if id.len() == 32 && id.bytes().all(|byte| byte.is_ascii_hexdigit()) =>
        {
            Ok(Some(id.clone()))
        }
        Some(_) => Err(StateError::Other(
            "invalid definition revision in recovery journal".into(),
        )),
    }
}

fn settle_recovery(
    packet: RecoveryPacket<'_>,
) -> Result<crate::executor::state::contracts::CheckpointRecovery, StateError> {
    use crate::executor::state::contracts::CheckpointRecovery;
    let RecoveryEvidence::Pending {
        target,
        current,
        unmatched,
        committed,
    } = packet.0
    else {
        return Ok(CheckpointRecovery::Clean);
    };
    let compared = match current {
        None => None,
        Some(current) => match compared_target(&current, &target)? {
            Some(target) => Some(target),
            None => {
                unmatched()?;
                return Ok(CheckpointRecovery::Recovered);
            }
        },
    };
    let repair = committed()?;
    let target = match compared {
        Some(target) => target,
        None => {
            serde_json::from_str(&target).map_err(|error| StateError::Other(error.to_string()))?
        }
    };
    (repair.0)(recovery_revision(&target)?)?;
    Ok(CheckpointRecovery::Recovered)
}

fn authorize_successor(
    publication: SuccessorPublication<'_>,
) -> Result<Box<dyn SuccessorPlacement + '_>, PublicationError> {
    match publication.0 {
        #[cfg(test)]
        SuccessorSource::Direct(placement) => Ok(placement),
        SuccessorSource::Numbered {
            family,
            raw,
            leaf,
            factory,
        } => {
            let recorded_id = protected_source_id(&raw);
            if recorded_id != Some(family.as_str()) {
                return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, format!(
                    "directory {leaf:?} appears to be attempt {family:?}-* but the recorded gremlin id is {recorded_id:?}"
                )).into());
            }
            let (placement, observations) = factory()?;
            if !protected_winner(&family, observations)? {
                return Err("resume conflict: a newer attempt exists".into());
            }
            Ok(placement)
        }
    }
}
