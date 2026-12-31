use std::collections::HashMap;
use std::path::Path;

use super::Gremlin;
use crate::executor::checkout::Checkout;
use crate::executor::state::Uri;
use crate::executor::RunError;

pub(in crate::executor) struct BootstrapOutputs {
    checkout: Checkout,
    outputs: Vec<(String, String)>,
}

fn output_failed(name: &str, error: String) -> RunError {
    RunError::BootstrapFailed {
        exit_code: 1,
        stderr: format!("bootstrap output {name:?}: {error}"),
    }
}

impl Gremlin {
    pub(in crate::executor) async fn prepare_bootstrap_outputs(
        &self,
        outputs: &HashMap<String, String>,
        values: &mut HashMap<String, String>,
    ) -> Result<BootstrapOutputs, RunError> {
        let keys = outputs
            .iter()
            .map(|(name, uri)| {
                Uri::parse(uri)
                    .map(|uri| uri.to_string())
                    .map_err(|error| output_failed(name, error.to_string()))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let checkout = Checkout::new(
            &crate::executor::gremlin::ArtifactReader::new(self.state.as_ref()),
            &keys,
        )
        .await
        .map_err(|error| RunError::BootstrapFailed {
            exit_code: 1,
            stderr: format!(
                "bootstrap outputs {:?}: {error}",
                outputs.keys().collect::<Vec<_>>()
            ),
        })?;
        for (name, uri) in outputs {
            let uri = Uri::parse(uri).map_err(|error| output_failed(name, error.to_string()))?;
            let path = checkout
                .path_for_uri(&uri)
                .await
                .map_err(|error| output_failed(name, error.to_string()))?;
            let name = name.strip_suffix('?').unwrap_or(name);
            values.insert(name.to_owned(), path.clone());
            values.insert(name.replace('-', "_"), path.clone());
            values.insert(name.replace('_', "-"), path);
        }
        Ok(BootstrapOutputs {
            checkout,
            outputs: outputs
                .iter()
                .map(|(name, uri)| (name.clone(), uri.clone()))
                .collect(),
        })
    }

    pub(in crate::executor) async fn import_bootstrap_outputs(
        &self,
        prepared: &BootstrapOutputs,
    ) -> Result<(), RunError> {
        for (name, uri_str) in &prepared.outputs {
            let failed = |error: String| output_failed(name, error);
            let uri = Uri::parse(uri_str).map_err(|e| failed(e.to_string()))?;
            let path = prepared
                .checkout
                .path_for_uri(&uri)
                .await
                .map_err(|e| failed(e.to_string()))?;
            match std::fs::metadata(&path) {
                Ok(metadata) if metadata.is_file() => {}
                Ok(_) => {
                    return Err(failed(format!(
                        "artifact {uri_str:?} at {path} is not a file"
                    )))
                }
                Err(error)
                    if error.kind() == std::io::ErrorKind::NotFound && name.ends_with('?') =>
                {
                    continue
                }
                Err(error) => {
                    return Err(failed(format!(
                        "cannot inspect artifact {uri_str:?} at {path}: {error}"
                    )))
                }
            }
            crate::executor::gremlin::publish_file(self.state.as_ref(), &uri, Path::new(&path))
                .await
                .map_err(|e| failed(e.to_string()))?;
        }
        Ok(())
    }
}
