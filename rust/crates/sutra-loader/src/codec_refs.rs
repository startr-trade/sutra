//! Where a package names a codec — the one list the package check and the engine read.

use std::collections::BTreeSet;

use sutra_bpmn::model::Node;

use crate::scanner::LoadedDeployment;

/// The folder of the schema bundle a store's `structure.schema` names, for a bundle whose
/// manifest declares `urn` or `aliases`: by any of its references, or `urn:<folder>`. The folder
/// is a key of [`LoadedDeployment::codecs`] when it holds XSDs. `None` for every other
/// reference, which names a schema folder by its path as `urn:<folder>`.
pub fn structure_schema_bundle(deployment: &LoadedDeployment, reference: &str) -> Option<String> {
    let manifests = deployment
        .schema_files
        .iter()
        .filter(|(path, _)| path.ends_with("codec-manifest.yaml"))
        .map(|(path, artifact)| (path.clone(), artifact.content.clone().into_bytes()))
        .collect();
    let reference = reference.trim();
    let logical = sutra_executor::logical_of("codec", reference);
    sutra_codec_schema::declared_bundles(&manifests)
        .into_iter()
        .filter(|bundle| bundle.urn.is_some() || !bundle.aliases.is_empty())
        .find(|bundle| {
            reference.strip_prefix("urn:") == Some(bundle.local_id.as_str())
                || bundle
                    .references()
                    .iter()
                    .any(|(r, _)| sutra_executor::logical_of("codec", r) == logical)
        })
        .map(|bundle| bundle.local_id)
}

/// Every codec reference a package makes, with the file it is in: a channel's `codec`
/// (channels.yaml), the `codec` of `q:send`, `q:reply` and `q:decode` (bpmn), and a store's
/// `structure.schema` (datastores.yaml). References are as written; a file that does not parse
/// contributes nothing, since its own check reports it. A `template-manifest.yaml` names no
/// codec.
pub fn codec_references(deployment: &LoadedDeployment) -> Vec<(String, String)> {
    let mut found: BTreeSet<(String, String)> = BTreeSet::new();
    let mut add = |reference: &str, file: &str| {
        let reference = reference.trim();
        if !reference.is_empty() {
            found.insert((reference.to_string(), file.to_string()));
        }
    };

    if let Some(yaml) = &deployment.channels_yaml {
        let definitions = sutra_channels::load_channel_definitions(
            yaml.as_bytes(),
            &deployment.tenant,
            &deployment.module,
            &deployment.version,
            "channels.yaml",
        )
        .unwrap_or_default();
        for definition in &definitions {
            add(&definition.binding.codec, "channels.yaml");
        }
    }

    if let Some(yaml) = &deployment.datastores_yaml {
        for store in sutra_datastore::parse_datastores(yaml).unwrap_or_default() {
            if let Some(structure) = &store.structure {
                add(&structure.schema, "datastores.yaml");
            }
        }
    }

    for (path, file) in &deployment.process_files {
        let path = format!("bpmn/{path}");
        for process in file.module.processes() {
            crate::lint::visit_nodes(process, &mut |owner, node| {
                let bindings = owner.bindings_for(node.id());
                if let Some(codec) = bindings.send.as_ref().and_then(|s| s.codec.as_deref()) {
                    add(codec, &path);
                }
                if let Some(codec) = bindings.reply.as_ref().and_then(|r| r.codec.as_deref()) {
                    add(codec, &path);
                }
                if let Node::ServiceTask { data_mapping, .. }
                | Node::DataTask { data_mapping, .. } = node
                {
                    for decode in &data_mapping.message_decodes {
                        add(&decode.codec, &path);
                    }
                }
            });
        }
    }

    found.into_iter().collect()
}
