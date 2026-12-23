use super::*;
use crate::executor::gremlin::{protected_source_id, protected_winner, Gremlin};

impl Gremlin {
    pub(in crate::executor) async fn publish_successor(
        publication: SuccessorPublication<'_>,
    ) -> Result<Successor, PublicationError> {
        let placement = authorize_successor(publication)?;
        placement.promote().await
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
        placement.install()
    }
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
