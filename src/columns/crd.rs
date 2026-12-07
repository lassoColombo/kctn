//! A custom resource's CRD, as much of it as nuke reads (every served
//! version's `additionalPrinterColumns`, and the shape its schema compiles
//! to, [`schema::of_crd`]), kept under nuke's cache directory next to
//! discovery:
//! `<cache root>/crd/<percent-encoded cluster URL>/<plural>.<group>.json`.
//!
//! The file also holds the `uid` and `generation` of the CRD it was read
//! from. Every `nuke get` of a resource nuke has no definitions for asks the
//! apiserver for the CRD's metadata alone, alongside the list, and serves
//! the file only while both still match: the apiserver bumps the generation
//! on every change to a CRD's spec, and a CRD deleted and created again has
//! a new uid, so an operator upgrade shows at the next call. Otherwise the
//! CRD is read and the file written anew.
//!
//! A resource without a CRD (a built-in nuke has no definitions for, an
//! aggregated API) answers 404, and a CRD nuke may not read answers 403:
//! the rows read the apiserver's cells, and nothing is stored, so a role
//! granted since is used at the next call.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::Result;
use http::Uri;
use kube::Client;
use kube::core::Request;
use kube::core::params::GetParams;
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;

use super::PrinterColumn;
use super::schema::{self, Shape};
use crate::cache;
use crate::kube_env::KubeEnv;
use crate::values::{json_array, json_i64, json_str};

const CRDS: &str = "/apis/apiextensions.k8s.io/v1/customresourcedefinitions";

/// `<root>/crd/<cluster>/<plural>.<group>.json`.
pub fn file(root: &Path, cluster_url: &Uri, group: &str, plural: &str) -> PathBuf {
    root.join("crd")
        .join(cache::cluster_name(cluster_url))
        .join(format!("{plural}.{group}.json"))
}

/// What nuke keeps of a CRD: which CRD and which change of it was read,
/// and every version's printer columns and shape.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Crd {
    #[serde(flatten)]
    generation: Generation,
    versions: BTreeMap<String, Version>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Version {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    columns: Vec<PrinterColumn>,
    shape: Shape,
}

/// A CRD's `metadata.uid` and `metadata.generation`: equal, the spec nuke
/// read is the spec the apiserver serves.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Generation {
    uid: String,
    generation: i64,
}

impl Generation {
    fn of(crd: &Json) -> Self {
        Self {
            uid: json_str(crd, &["metadata", "uid"])
                .unwrap_or_default()
                .to_string(),
            generation: json_i64(crd, &["metadata", "generation"]).unwrap_or_default(),
        }
    }
}

impl Crd {
    /// What nuke keeps of `crd`, the CRD as the apiserver serves it: each
    /// version's printer columns, as the CRD declares them, and the shape
    /// its schema compiles to.
    pub fn of(crd: &Json) -> Self {
        let versions = json_array(crd, &["spec", "versions"])
            .iter()
            .filter_map(|v| {
                let name = v.get("name")?.as_str()?.to_string();
                let columns = json_array(v, &["additionalPrinterColumns"])
                    .iter()
                    .filter_map(|c| serde_json::from_value(c.clone()).ok())
                    .collect();
                let shape = schema::of_crd(&v["schema"]["openAPIV3Schema"]);
                Some((name, Version { columns, shape }))
            })
            .collect();
        Self {
            generation: Generation::of(crd),
            versions,
        }
    }

    /// The printer columns of `version`; `None` for a version the CRD does
    /// not have.
    pub fn columns(&self, version: &str) -> Option<&[PrinterColumn]> {
        self.versions.get(version).map(|v| v.columns.as_slice())
    }

    /// The shape of `version`'s schema; `None` for a version the CRD does
    /// not have.
    pub fn shape(&self, version: &str) -> Option<&Shape> {
        self.versions.get(version).map(|v| &v.shape)
    }
}

/// The CRD of the custom resource `plural.group`: the stored one while its
/// uid and generation are the apiserver's, else read and stored anew.
/// `None` when the resource has no CRD or nuke may not read it.
pub async fn read(
    env: &KubeEnv,
    client: &Client,
    cluster_url: &Uri,
    group: &str,
    plural: &str,
) -> Result<Option<Crd>> {
    // The core group has no CRDs; the caller spares the built-ins.
    if group.is_empty() {
        return Ok(None);
    }
    let name = format!("{plural}.{group}");
    let Some(metadata) = get(client, &name, true).await? else {
        return Ok(None);
    };
    let path = env
        .cache_root()
        .map(|root| file(&root, cluster_url, group, plural));
    let current = Generation::of(&metadata);
    if let Some(stored) = path
        .as_deref()
        .and_then(stored)
        .filter(|crd| crd.generation == current)
    {
        return Ok(Some(stored));
    }
    let Some(crd) = get(client, &name, false).await? else {
        return Ok(None);
    };
    // What the CRD itself says, should it have changed since the metadata.
    let crd = Crd::of(&crd);
    if let Some(path) = &path {
        // A failed write only costs the next call a read of the CRD.
        let _ = write(path, &crd);
    }
    Ok(Some(crd))
}

/// The CRD `name`, or its metadata alone; `None` for a 404 (no such CRD)
/// or a 403 (nuke may not read it).
async fn get(client: &Client, name: &str, metadata_only: bool) -> Result<Option<Json>> {
    let crds = Request::new(CRDS);
    let request = match metadata_only {
        true => crds.get_metadata(name, &GetParams::default())?,
        false => crds.get(name, &GetParams::default())?,
    };
    match client.request::<Json>(request).await {
        Ok(json) => Ok(Some(json)),
        Err(kube::Error::Api(status)) if matches!(status.code, 403 | 404) => Ok(None),
        Err(e) => Err(anyhow::Error::new(e).context(format!("reading the CRD {name}"))),
    }
}

/// The CRD stored at `path`; `None` for no file, or one nuke did not write.
fn stored(path: &Path) -> Option<Crd> {
    serde_json::from_slice(&std::fs::read(path).ok()?).ok()
}

/// Store `crd` at `path`, atomically.
fn write(path: &Path, crd: &Crd) -> Result<()> {
    cache::write_atomic(path, &serde_json::to_vec(crd)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn crd(uid: &str, generation: i64) -> Json {
        json!({
            "metadata": {"name": "widgets.example.io", "uid": uid, "generation": generation},
            "spec": {"versions": [
                {"name": "v1", "additionalPrinterColumns": [
                    {"name": "Ready", "type": "string", "jsonPath": ".status.ready"},
                    {"name": "Age", "type": "date", "jsonPath": ".metadata.creationTimestamp", "priority": 1}
                ]},
                {"name": "v1beta1", "schema": {"openAPIV3Schema": {"type": "object", "properties": {
                    "status": {"type": "object", "properties": {"at": {"type": "string", "format": "date-time"}}}
                }}}}
            ]}
        })
    }

    #[test]
    fn reads_the_columns_and_shape_of_every_version() {
        let crd = Crd::of(&crd("u", 1));
        let v1 = crd.columns("v1").unwrap();
        assert_eq!(v1.len(), 2);
        assert_eq!(v1[1].priority, 1);
        assert_eq!(crd.columns("v1beta1"), Some(&[][..]));
        assert_eq!(crd.columns("v2"), None);
        let typed = |version: &str, path: &str| {
            let path = super::super::jsonpath::Path::parse(path).unwrap();
            crd.shape(version).unwrap().at(&path).is_typed()
        };
        assert!(typed("v1", ".metadata.creationTimestamp"));
        assert!(!typed("v1", ".status.at"));
        assert!(typed("v1beta1", ".status.at"));
        assert_eq!(crd.shape("v2"), None);
    }

    /// A stored CRD is the apiserver's only while its uid and generation
    /// are; what is stored reads back, and a file nuke did not write is
    /// none.
    #[test]
    fn a_stored_crd_serves_its_generation_only() {
        let read = Crd::of(&crd("u", 2));
        let metadata = |uid: &str, generation: i64| json!({"metadata": {"uid": uid, "generation": generation}});
        assert_eq!(read.generation, Generation::of(&metadata("u", 2)));
        // The spec changed since: the generation moved.
        assert_ne!(read.generation, Generation::of(&metadata("u", 3)));
        // Deleted and created again: a new uid, whatever the generation.
        assert_ne!(read.generation, Generation::of(&metadata("w", 2)));

        let dir = std::env::temp_dir().join(format!("nuke-crd-test-{}", std::process::id()));
        let url: Uri = "https://127.0.0.1:6443".parse().unwrap();
        let path = file(&dir, &url, "example.io", "widgets");
        assert!(path.ends_with("crd/https%3A%2F%2F127.0.0.1%3A6443/widgets.example.io.json"));
        assert_eq!(stored(&path), None);
        write(&path, &read).unwrap();
        assert_eq!(stored(&path), Some(read));
        // The form an older nuke wrote, or anything else, is no CRD.
        cache::write_atomic(&path, b"\"forbidden\"").unwrap();
        assert_eq!(stored(&path), None);
        cache::write_atomic(
            &path,
            br#"{"uid": "u", "generation": 2, "versions": {"v1": []}}"#,
        )
        .unwrap();
        assert_eq!(stored(&path), None);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
