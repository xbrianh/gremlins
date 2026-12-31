//! Shared leaf-output resolution against published artifacts and a local checkout.

use std::collections::{HashMap, HashSet};

use crate::artifacts::loop_refs::replace_loop_references;
use crate::executor::checkout::Checkout;
use crate::executor::state::contracts::ArtifactRead;
use crate::executor::state::Uri;
use crate::executor::vars;

#[derive(Debug, Clone)]
pub(super) struct PreparedOutput {
    pub key: String,
    pub uri: String,
    pub path: String,
    pub optional: bool,
}

pub(super) async fn resolve_outputs(
    outputs_map: &HashMap<String, String>,
    main_state: &(impl ArtifactRead + ?Sized),
    local_state: &Checkout,
    loop_iter: &str,
    options: &HashMap<String, String>,
    interpolation: &HashMap<String, String>,
    framework: &HashMap<String, String>,
) -> Result<(Vec<PreparedOutput>, HashMap<String, String>), String> {
    let mut keys = HashSet::new();
    let mut outputs = Vec::new();
    for (raw_key, raw_uri) in outputs_map {
        let resolved_key = vars::substitute_vars(raw_key, options, interpolation, framework);
        let optional = resolved_key.ends_with('?');
        let key = resolved_key.trim_end_matches('?').to_string();
        if !keys.insert(key.clone()) {
            return Err(format!("multiple outputs resolve to the same key {key:?}"));
        }
        let uri = vars::substitute_vars(raw_uri, options, interpolation, framework);
        let uri = replace_loop_references(&uri, loop_iter).ok_or_else(|| {
            format!("output {key:?}: loop reference in {uri:?} has no pass in scope {loop_iter:?}")
        })?;
        let parsed = Uri::parse(&uri).map_err(|error| error.to_string())?;
        // Optional outputs may name a URI already published by a sibling.
        if !optional
            && main_state
                .contains(&uri)
                .await
                .map_err(|error| error.to_string())?
        {
            return Err(format!(
                "artifact {uri:?} is already produced — duplicate producer"
            ));
        }
        let path = local_state
            .path_for_uri(&parsed)
            .await
            .map_err(|error| error.to_string())?;
        outputs.push(PreparedOutput {
            key,
            uri,
            path,
            optional,
        });
    }
    // Output paths shadow interpolation values on collision.
    let mut substitutions = interpolation.clone();
    substitutions.extend(
        outputs
            .iter()
            .map(|output| (output.key.clone(), output.path.clone())),
    );
    Ok((outputs, substitutions))
}
