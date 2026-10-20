//! Connectors haul ships. They are compiled into the binary, so a project
//! names one (`connector: clerk`) instead of copying a manifest, and a machine
//! that installed haul already has them.
//!
//! A project that needs a change keeps its own copy: `haul connector eject
//! clerk` writes the manifest out, and `manifest:` points at it from then on.

use crate::manifest::Manifest;
use crate::manifest::docs::ConnectorDocs;
use haul_core::error::{HaulError, Result};
use haul_core::suggest;

/// A connector that ships with haul.
#[derive(Debug)]
pub struct Builtin {
    /// What a project writes in `connector:`.
    pub name: &'static str,
    /// The manifest YAML, as written in the repository.
    pub manifest: &'static str,
    /// Table and column meanings, when the connector has them.
    pub docs: Option<&'static str>,
}

const BUILTINS: &[Builtin] = &[
    Builtin {
        name: "clerk",
        manifest: include_str!("../../../connectors/clerk.yaml"),
        docs: Some(include_str!("../../../connectors/clerk.docs.yaml")),
    },
    Builtin {
        name: "pokeapi",
        manifest: include_str!("../../../connectors/pokeapi.yaml"),
        docs: Some(include_str!("../../../connectors/pokeapi.docs.yaml")),
    },
    Builtin {
        name: "autumn",
        manifest: include_str!("../../../connectors/autumn.yaml"),
        docs: Some(include_str!("../../../connectors/autumn.docs.yaml")),
    },
];

/// Every connector haul ships, in name order.
pub fn all() -> &'static [Builtin] {
    BUILTINS
}

/// One connector by name, with a suggestion when the name is close.
pub fn get(name: &str) -> Result<&'static Builtin> {
    BUILTINS.iter().find(|builtin| builtin.name == name).ok_or_else(|| {
        let names: Vec<&str> = BUILTINS.iter().map(|builtin| builtin.name).collect();
        let error = HaulError::config(format!("haul ships no connector named {name}"));
        match suggest::closest(name, names.iter().copied()) {
            Some(near) => error.with_fix(format!("Did you mean {near}? See haul connector list.")),
            None => error.with_fix(format!(
                "It ships {}. Or point `manifest:` at your own.",
                names.join(", ")
            )),
        }
    })
}

impl Builtin {
    /// The manifest, parsed. A built-in that does not parse is a bug in haul,
    /// and the tests below catch it before a release does.
    pub fn parsed(&self) -> Result<Manifest> {
        Manifest::parse(self.manifest).map_err(|issue| {
            HaulError::internal(format!(
                "the built-in {} connector does not parse: {}",
                self.name, issue.message
            ))
        })
    }

    /// The docs, parsed; empty when the connector has none.
    pub fn parsed_docs(&self) -> Result<ConnectorDocs> {
        match self.docs {
            Some(text) => haul_core::yaml::from_str(text).map_err(|e| {
                HaulError::internal(format!(
                    "the built-in {} connector's docs do not parse: {}",
                    self.name,
                    haul_core::yaml::describe(&e)
                ))
            }),
            None => Ok(ConnectorDocs::default()),
        }
    }

    /// The secrets it reads, as `${env:NAME}` and `${secret:NAME}` name them.
    pub fn secrets(&self) -> Vec<String> {
        let mut names = Vec::new();
        let mut rest = self.manifest;
        while let Some(start) = rest.find("${") {
            rest = &rest[start + 2..];
            let Some(end) = rest.find('}') else { break };
            let inside = &rest[..end];
            rest = &rest[end + 1..];
            if let Some((kind, name)) = inside.split_once(':')
                && (kind == "env" || kind == "secret")
                && !names.contains(&name.to_string())
            {
                names.push(name.to_string());
            }
        }
        names
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::manifest::compile;

    #[test]
    fn every_built_in_connector_compiles_and_names_its_secrets() {
        assert!(!all().is_empty());
        for builtin in all() {
            let manifest = builtin.parsed().expect(builtin.name);
            let (connector, validation) = compile(&manifest);
            assert!(
                connector.is_some(),
                "{} does not compile: {:?}",
                builtin.name,
                validation.errors
            );
            assert!(
                validation.errors.is_empty(),
                "{}: {:?}",
                builtin.name,
                validation.errors
            );
            builtin.parsed_docs().expect("docs");
            // A connector that authenticates names the variable its credential
            // comes from; one over an open API needs none.
            assert_eq!(
                !builtin.secrets().is_empty(),
                manifest.auth.is_some(),
                "{}: a connector with auth names a secret, one without needs none",
                builtin.name
            );
        }
    }

    #[test]
    fn an_unknown_name_suggests_the_closest_one() {
        let error = get("clerc").expect_err("no such connector");
        assert!(error.fix.as_deref().unwrap_or_default().contains("clerk"), "{error:?}");
    }
}
