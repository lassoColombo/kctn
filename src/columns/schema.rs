//! The types the cluster's own schema gives a resource's fields.
//!
//! The apiserver publishes the OpenAPI v3 schema of every group-version it
//! serves, built-in and custom alike (`/openapi/v3/apis/<group>/<version>`,
//! `/openapi/v3/api/v1` for the core group). Two things in it say more than
//! the JSON does: a timestamp (`format: date-time`) and a quantity (a
//! reference to `resource.Quantity`, or, in a CRD, the int-or-string that
//! carries the quantity pattern). nuke keeps only those: a document compiles
//! to one [`Shape`] per kind, the tree of the paths that lead to a
//! timestamp or a quantity, everything else pruned, kept under nuke's cache
//! directory next to discovery,
//! `<cache root>/schema/<cluster>/<group>/<version>.json` (`core` for the
//! core group), for [`cache::TTL`].
//!
//! A custom resource's schema is its CRD's, which the document publishes
//! with a delay after every change: nuke compiles it from the CRD instead
//! ([`of_crd`]), and keeps it with the CRD's printer columns, checked on
//! every call ([`super::crd`]). The document serves the rest: built-ins,
//! aggregated APIs, and the CRDs nuke may not read.
//!
//! A shape types an object all the way down ([`value`]): a timestamp is a
//! `date`; a quantity is typed by the key it sits under, since the schema
//! knows no unit: `cpu` is an `int` of millicores, `memory`, `storage`,
//! `ephemeral-storage` and `hugepages-*` a `filesize`, a `ResourceQuota`'s
//! `requests.`/`limits.` prefixes included. Any other quantity (a count of
//! pods, an extended resource), a string that is not the timestamp or the
//! quantity the schema promised, and every field the schema says nothing
//! of, stay as the JSON has them. Durations are left alone: no schema marks
//! one.
//!
//! A cluster that serves no schema for a group-version (a 404), or one nuke
//! may not read (a 403), is stored as such ([`cache::Stored`]); the objects
//! are then typed as their JSON is.

use std::collections::BTreeMap;
use std::path::{Path as FsPath, PathBuf};

use anyhow::Result;
use http::Uri;
use kube::Client;
use nu_protocol::{IntoValue, Span, Value};
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;

use super::jsonpath::{Path, Step};
use crate::cache::{self, Stored};
use crate::kube_env::KubeEnv;
use crate::values::{parse_cpu, parse_date, parse_memory, quantity_text};

/// What the schema says of a node, when it leads to something typed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Shape {
    /// An RFC 3339 timestamp.
    Date,
    /// A quantity, typed by the key it sits under.
    Quantity,
    /// An object: its typed properties, and what any other key holds (a
    /// map's `additionalProperties`).
    Object {
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        fields: BTreeMap<String, Shape>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        rest: Option<Box<Shape>>,
    },
    /// A list of these.
    List(Box<Shape>),
}

/// The shapes of one group-version, by kind. A kind without a timestamp or
/// a quantity anywhere has none.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Shapes(BTreeMap<String, Shape>);

impl Shapes {
    pub fn kind(&self, kind: &str) -> Option<&Shape> {
        self.0.get(kind)
    }
}

/// What the schema says of the node a column's path reaches: its shape, and
/// the member it was reached through, which names a quantity's unit.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Leaf {
    shape: Option<Shape>,
    key: Option<String>,
}

impl Leaf {
    /// Whether the schema types the node at all.
    pub fn is_typed(&self) -> bool {
        self.shape.is_some()
    }

    /// `json`, the node, typed.
    pub fn value(&self, json: Json, span: Span) -> Value {
        value(self.shape.as_ref(), json, self.key.as_deref(), span)
    }

    /// The leaf of the node's elements, when the node is a list.
    pub fn element(&self) -> Leaf {
        match &self.shape {
            Some(Shape::List(item)) => Leaf {
                shape: Some((**item).clone()),
                key: self.key.clone(),
            },
            _ => self.clone(),
        }
    }
}

impl Shape {
    /// The leaf `path` reaches from here. A step the schema cannot follow
    /// (a recursive descent, a member of something that is no object) ends
    /// at an untyped leaf.
    pub fn at(&self, path: &Path) -> Leaf {
        let mut shape = Some(self);
        let mut key = None;
        for step in path.steps() {
            shape = match (step, shape) {
                (Step::Member(name), Some(Shape::Object { fields, rest })) => {
                    key = Some(name);
                    fields.get(name).or(rest.as_deref())
                }
                (Step::Element | Step::Any, Some(Shape::List(item))) => Some(&**item),
                // Every value of a map: the keys, and so the units, vary.
                (Step::Any, Some(Shape::Object { fields, rest })) if fields.is_empty() => {
                    key = None;
                    rest.as_deref()
                }
                _ => None,
            };
        }
        Leaf {
            shape: shape.cloned(),
            key: key.map(String::from),
        }
    }
}

/// `json` as a nushell value, typed by `shape` all the way down; `key` is
/// the member `json` sits under. Without a shape, and wherever the JSON is
/// not what the shape promised, the JSON's own form.
pub fn value(shape: Option<&Shape>, json: Json, key: Option<&str>, span: Span) -> Value {
    match (shape, json) {
        (Some(Shape::Date), Json::String(s)) => match parse_date(&s) {
            Some(date) => date.into_value(span),
            None => Value::string(s, span),
        },
        (Some(Shape::Quantity), json @ (Json::String(_) | Json::Number(_))) => {
            let typed = quantity_text(&json).and_then(|text| match key.and_then(unit)? {
                Unit::Cpu => parse_cpu(&text).map(|millis| Value::int(millis, span)),
                Unit::Bytes => parse_memory(&text).map(|size| size.into_value(span)),
            });
            typed.unwrap_or_else(|| json.into_value(span))
        }
        (Some(Shape::Object { fields, rest }), Json::Object(map)) => {
            let record = map
                .into_iter()
                .map(|(k, v)| {
                    let shape = fields.get(&k).or(rest.as_deref());
                    let v = value(shape, v, Some(&k), span);
                    (k, v)
                })
                .collect();
            Value::record(record, span)
        }
        (Some(Shape::List(item)), Json::Array(items)) => Value::list(
            items
                .into_iter()
                .map(|v| value(Some(item), v, key, span))
                .collect(),
            span,
        ),
        (_, json) => json.into_value(span),
    }
}

enum Unit {
    Cpu,
    Bytes,
}

/// The unit of the quantity under `key`: a resource name, bare (`cpu`,
/// `hugepages-2Mi`) or behind a quota's prefix (`limits.memory`,
/// `requests.storage`, `<class>.storageclass.storage.k8s.io/requests.storage`).
/// `None` for a count or a resource nuke does not know.
fn unit(key: &str) -> Option<Unit> {
    let name = key.rsplit('.').next().unwrap_or(key);
    match name {
        "cpu" => Some(Unit::Cpu),
        "memory" | "storage" | "ephemeral-storage" => Some(Unit::Bytes),
        _ if name.starts_with("hugepages-") => Some(Unit::Bytes),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// Compiling an OpenAPI v3 document
// ---------------------------------------------------------------------------

/// The schema every built-in quantity refers to.
const QUANTITY_SCHEMA: &str = "io.k8s.apimachinery.pkg.api.resource.Quantity";

/// The pattern controller-gen gives a CRD's quantity (`resource.Quantity`
/// in the Go type), which is otherwise a plain int-or-string.
const QUANTITY_PATTERN: &str = r"^(\+|-)?(([0-9]+(\.[0-9]*)?)|(\.[0-9]+))(([KMGTPE]i)|[numkMGTPE]|([eE](\+|-)?(([0-9]+(\.[0-9]*)?)|(\.[0-9]+))))?$";

/// The shapes of every kind of `group/version` in `doc`, the OpenAPI v3
/// document of that group-version. A document also holds the schemas its
/// kinds refer to from other groups (`ObjectMeta`, a `PodTemplateSpec`),
/// and the list of every kind, which is its items.
pub fn compile(doc: &Json, group: &str, version: &str) -> Shapes {
    let Some(schemas) = doc.pointer("/components/schemas").and_then(Json::as_object) else {
        return Shapes::default();
    };
    let mut compiler = Compiler {
        schemas,
        open: Vec::new(),
    };
    let mut shapes = BTreeMap::new();
    for (name, schema) in schemas {
        let kinds = schema
            .get("x-kubernetes-group-version-kind")
            .and_then(Json::as_array)
            .into_iter()
            .flatten()
            .filter(|gvk| gvk["group"] == group && gvk["version"] == version)
            .filter_map(|gvk| gvk["kind"].as_str());
        for kind in kinds {
            let is_list = kind.ends_with("List") && schema.pointer("/properties/items").is_some();
            if is_list {
                continue;
            }
            compiler.open.push(name);
            if let Some(shape) = compiler.shape(schema) {
                shapes.insert(kind.to_string(), shape);
            }
            compiler.open.pop();
        }
    }
    Shapes(shapes)
}

/// The shape of a custom resource's version, from its CRD's
/// `openAPIV3Schema`: the shape the apiserver's published document gives
/// the kind, which is that schema with `metadata` an `ObjectMeta`, an
/// embedded resource's included, read without waiting for the document to
/// catch up with a change to the CRD.
pub fn of_crd(schema: &Json) -> Shape {
    let schemas = serde_json::Map::new();
    let mut compiler = Compiler {
        schemas: &schemas,
        open: Vec::new(),
    };
    let (mut fields, rest) = match compiler.shape(schema) {
        Some(Shape::Object { fields, rest }) => (fields, rest),
        _ => (BTreeMap::new(), None),
    };
    fields.insert("metadata".into(), object_meta());
    Shape::Object { fields, rest }
}

/// The shape of an `ObjectMeta`, which a CRD's schema leaves an untyped
/// object: its timestamps, and the time of each managed-fields entry.
fn object_meta() -> Shape {
    let object = |fields: Vec<(&str, Shape)>| Shape::Object {
        fields: fields
            .into_iter()
            .map(|(name, shape)| (name.to_string(), shape))
            .collect(),
        rest: None,
    };
    object(vec![
        ("creationTimestamp", Shape::Date),
        ("deletionTimestamp", Shape::Date),
        (
            "managedFields",
            Shape::List(Box::new(object(vec![("time", Shape::Date)]))),
        ),
    ])
}

struct Compiler<'a> {
    schemas: &'a serde_json::Map<String, Json>,
    /// The referenced schemas being compiled, outermost first: a schema
    /// that refers to itself (a CRD's `JSONSchemaProps`) ends there.
    open: Vec<&'a str>,
}

impl<'a> Compiler<'a> {
    /// The shape of `schema`, `None` when nothing under it is typed.
    fn shape(&mut self, schema: &'a Json) -> Option<Shape> {
        if let Some(name) = reference(schema) {
            if name == QUANTITY_SCHEMA {
                return Some(Shape::Quantity);
            }
            if self.open.contains(&name) {
                return None;
            }
            let target = self.schemas.get(name)?;
            self.open.push(name);
            let shape = self.shape(target);
            self.open.pop();
            return shape;
        }
        let text = |key: &str| schema.get(key).and_then(Json::as_str);
        if text("type") == Some("string") && text("format") == Some("date-time") {
            return Some(Shape::Date);
        }
        if schema.get("x-kubernetes-int-or-string") == Some(&Json::Bool(true))
            && text("pattern") == Some(QUANTITY_PATTERN)
        {
            return Some(Shape::Quantity);
        }
        if let Some(items) = schema.get("items") {
            return self.shape(items).map(|item| Shape::List(Box::new(item)));
        }
        let mut fields = BTreeMap::new();
        for (name, property) in schema
            .get("properties")
            .and_then(Json::as_object)
            .into_iter()
            .flatten()
        {
            if let Some(shape) = self.shape(property) {
                fields.insert(name.clone(), shape);
            }
        }
        // A resource embedded in a CRD's schema (a template) has the
        // `ObjectMeta` its schema leaves untyped, as the published document
        // gives it one.
        if schema.get("x-kubernetes-embedded-resource") == Some(&Json::Bool(true)) {
            fields.insert("metadata".into(), object_meta());
        }
        // `additionalProperties: true` is no schema.
        let rest = schema
            .get("additionalProperties")
            .filter(|rest| rest.is_object())
            .and_then(|rest| self.shape(rest))
            .map(Box::new);
        (!fields.is_empty() || rest.is_some()).then_some(Shape::Object { fields, rest })
    }
}

/// The schema `schema` refers to: a `$ref` of its own, or the one inside
/// the `allOf` the apiserver wraps a reference in to give it a description.
fn reference(schema: &Json) -> Option<&str> {
    fn of(schema: &Json) -> Option<&str> {
        schema
            .get("$ref")?
            .as_str()?
            .strip_prefix("#/components/schemas/")
    }
    of(schema).or_else(|| schema.get("allOf")?.as_array()?.iter().find_map(of))
}

// ---------------------------------------------------------------------------
// Fetching and storing
// ---------------------------------------------------------------------------

/// `<root>/schema/<cluster>/<group>/<version>.json`, `core` for the core
/// group.
pub fn file(root: &FsPath, cluster_url: &Uri, group: &str, version: &str) -> PathBuf {
    let group = match group {
        "" => "core",
        group => group,
    };
    root.join("schema")
        .join(cache::cluster_name(cluster_url))
        .join(group)
        .join(format!("{version}.json"))
}

/// The shapes of `group/version` on the cluster: the stored ones while
/// they are younger than their TTL, else compiled from the document the
/// apiserver serves, and stored. `None` when the cluster serves no schema
/// for the group-version or nuke may not read it.
pub async fn shapes(
    env: &KubeEnv,
    client: &Client,
    cluster_url: &Uri,
    group: &str,
    version: &str,
) -> Result<Option<Shapes>> {
    let path = env
        .cache_root()
        .map(|root| file(&root, cluster_url, group, version));
    let answer = match path.as_deref().and_then(cache::read) {
        Some(stored) => stored,
        None => {
            let answer = fetch(client, group, version).await?;
            if let Some(path) = &path {
                // A failed write only costs the next call a fetch.
                let _ = cache::write(path, &answer);
            }
            answer
        }
    };
    Ok(match answer {
        Stored::Value(shapes) => Some(shapes),
        Stored::Absent | Stored::Forbidden => None,
    })
}

async fn fetch(client: &Client, group: &str, version: &str) -> Result<Stored<Shapes>> {
    let url = match group {
        "" => format!("/openapi/v3/api/{version}"),
        group => format!("/openapi/v3/apis/{group}/{version}"),
    };
    let request = http::Request::get(&url).body(Vec::new())?;
    match client.request::<Json>(request).await {
        Ok(doc) => Ok(Stored::Value(compile(&doc, group, version))),
        Err(kube::Error::Api(status)) if status.code == 404 => Ok(Stored::Absent),
        Err(kube::Error::Api(status)) if status.code == 403 => Ok(Stored::Forbidden),
        Err(e) => Err(anyhow::Error::new(e).context(format!("reading the schema at {url}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// A document in the apiserver's form: a built-in kind with wrapped
    /// references, a CRD-style kind with inline schemas, a list kind, and a
    /// schema that refers to itself.
    fn doc() -> Json {
        let gvk = |kind: &str| json!([{"group": "example.io", "version": "v1", "kind": kind}]);
        let time = "#/components/schemas/io.k8s.apimachinery.pkg.apis.meta.v1.Time";
        json!({"components": {"schemas": {
            "io.k8s.apimachinery.pkg.apis.meta.v1.Time": {"type": "string", "format": "date-time"},
            QUANTITY_SCHEMA: {"oneOf": [{"type": "string"}, {"type": "number"}]},
            "meta.ObjectMeta": {"type": "object", "properties": {
                "name": {"type": "string"},
                "creationTimestamp": {"description": "when", "allOf": [{"$ref": time}]}
            }},
            "example.Widget": {
                "type": "object",
                "x-kubernetes-group-version-kind": gvk("Widget"),
                "properties": {
                    "metadata": {"default": {}, "allOf": [{"$ref": "#/components/schemas/meta.ObjectMeta"}]},
                    "spec": {"type": "object", "properties": {
                        "replicas": {"type": "integer"},
                        "limits": {"type": "object", "additionalProperties": {"$ref": format!("#/components/schemas/{QUANTITY_SCHEMA}")}},
                        "size": {"x-kubernetes-int-or-string": true, "pattern": QUANTITY_PATTERN, "anyOf": [{"type": "integer"}, {"type": "string"}]},
                        "port": {"x-kubernetes-int-or-string": true, "anyOf": [{"type": "integer"}, {"type": "string"}]},
                        "free": {"type": "object", "additionalProperties": true},
                        "tree": {"$ref": "#/components/schemas/example.Tree"}
                    }},
                    "status": {"type": "object", "properties": {
                        "conditions": {"type": "array", "items": {"type": "object", "properties": {
                            "status": {"type": "string"},
                            "lastTransitionTime": {"type": "string", "format": "date-time"}
                        }}}
                    }}
                }
            },
            "example.Tree": {"type": "object", "properties": {
                "children": {"type": "array", "items": {"$ref": "#/components/schemas/example.Tree"}}
            }},
            "example.WidgetList": {
                "type": "object",
                "x-kubernetes-group-version-kind": gvk("WidgetList"),
                "properties": {"items": {"type": "array", "items": {"$ref": "#/components/schemas/example.Widget"}}}
            },
            "example.Plain": {
                "type": "object",
                "x-kubernetes-group-version-kind": gvk("Plain"),
                "properties": {"spec": {"type": "object", "properties": {"name": {"type": "string"}}}}
            },
            "other.Gadget": {
                "type": "object",
                "x-kubernetes-group-version-kind": [{"group": "other.io", "version": "v1", "kind": "Gadget"}],
                "properties": {"at": {"type": "string", "format": "date-time"}}
            }
        }}})
    }

    #[test]
    fn a_document_compiles_to_its_typed_paths() {
        let shapes = compile(&doc(), "example.io", "v1");
        // The list, the kind with nothing typed and another group's kind
        // have no shape.
        assert_eq!(shapes.0.keys().collect::<Vec<_>>(), ["Widget"]);
        let expected: Shape = serde_json::from_value(json!({"object": {"fields": {
            "metadata": {"object": {"fields": {"creationTimestamp": "date"}}},
            "spec": {"object": {"fields": {
                "limits": {"object": {"rest": "quantity"}},
                "size": "quantity"
            }}},
            "status": {"object": {"fields": {
                "conditions": {"list": {"object": {"fields": {"lastTransitionTime": "date"}}}}
            }}}
        }}}))
        .unwrap();
        assert_eq!(shapes.kind("Widget"), Some(&expected));
        // What is stored reads back.
        let stored = serde_json::to_string(&shapes).unwrap();
        assert_eq!(serde_json::from_str::<Shapes>(&stored).unwrap(), shapes);
    }

    #[test]
    fn an_object_is_typed_all_the_way_down() {
        let shapes = compile(&doc(), "example.io", "v1");
        let span = Span::test_data();
        let object = json!({
            "metadata": {"name": "w", "creationTimestamp": "2026-01-02T03:04:05Z"},
            "spec": {
                "replicas": 2,
                "limits": {"cpu": "500m", "memory": "1Gi", "pods": "110", "hugepages-2Mi": 1024},
                "size": "soon"
            },
            "status": {"conditions": [{"status": "True", "lastTransitionTime": "2026-01-02T03:04:06Z"}, {"lastTransitionTime": null}]}
        });
        let typed = value(shapes.kind("Widget"), object, None, span);
        let at = |path: &[&str]| {
            path.iter().fold(typed.clone(), |node, step| match node {
                Value::Record { val, .. } => val.get(step).unwrap().clone(),
                Value::List { vals, .. } => vals[step.parse::<usize>().unwrap()].clone(),
                other => panic!("{step}: no member of {other:?}"),
            })
        };
        let date = |text: &str| parse_date(text).into_value(span);
        assert_eq!(
            at(&["metadata", "creationTimestamp"]),
            date("2026-01-02T03:04:05Z")
        );
        assert_eq!(at(&["metadata", "name"]), Value::string("w", span));
        assert_eq!(at(&["spec", "replicas"]), Value::int(2, span));
        assert_eq!(at(&["spec", "limits", "cpu"]), Value::int(500, span));
        assert_eq!(
            at(&["spec", "limits", "memory"]),
            Value::filesize(1 << 30, span)
        );
        assert_eq!(
            at(&["spec", "limits", "hugepages-2Mi"]),
            Value::filesize(1024, span)
        );
        // A count has no unit, and a quantity that is none stays as it is.
        assert_eq!(at(&["spec", "limits", "pods"]), Value::string("110", span));
        assert_eq!(at(&["spec", "size"]), Value::string("soon", span));
        assert_eq!(
            at(&["status", "conditions", "0", "lastTransitionTime"]),
            date("2026-01-02T03:04:06Z")
        );
        assert_eq!(
            at(&["status", "conditions", "0", "status"]),
            Value::string("True", span)
        );
        assert_eq!(
            at(&["status", "conditions", "1", "lastTransitionTime"]),
            Value::nothing(span)
        );
        // Without a shape, the JSON's own form.
        assert_eq!(
            value(None, json!("2026-01-02T03:04:05Z"), None, span)
                .get_type()
                .to_string(),
            "string"
        );
    }

    #[test]
    fn a_quantitys_unit_is_its_key() {
        let unit = |key| match unit(key) {
            Some(Unit::Cpu) => "cpu",
            Some(Unit::Bytes) => "bytes",
            None => "",
        };
        for (key, expected) in [
            ("cpu", "cpu"),
            ("limits.cpu", "cpu"),
            ("memory", "bytes"),
            ("requests.memory", "bytes"),
            ("storage", "bytes"),
            ("ephemeral-storage", "bytes"),
            ("requests.ephemeral-storage", "bytes"),
            ("hugepages-1Gi", "bytes"),
            ("gold.storageclass.storage.k8s.io/requests.storage", "bytes"),
            ("pods", ""),
            ("nvidia.com/gpu", ""),
            ("count/deployments.apps", ""),
            ("sizeLimit", ""),
        ] {
            assert_eq!(unit(key), expected, "{key}");
        }
    }

    #[test]
    fn a_path_reaches_its_leaf() {
        let shapes = compile(&doc(), "example.io", "v1");
        let widget = shapes.kind("Widget").unwrap();
        let leaf = |path: &str| widget.at(&Path::parse(path).unwrap());
        let span = Span::test_data();
        assert_eq!(
            leaf(".spec.limits.memory").value(json!("1Ki"), span),
            Value::filesize(1024, span)
        );
        assert_eq!(
            leaf(".spec.limits['cpu']").value(json!(2), span),
            Value::int(2000, span)
        );
        // Every value of the map: no key, no unit.
        assert_eq!(
            leaf(".spec.limits.*").value(json!("1Ki"), span),
            Value::string("1Ki", span)
        );
        for path in [
            ".status.conditions[0].lastTransitionTime",
            ".status.conditions[*].lastTransitionTime",
            ".status.conditions[?(@.status==\"True\")].lastTransitionTime",
            ".status.conditions[0:1].lastTransitionTime",
        ] {
            assert_eq!(leaf(path).shape, Some(Shape::Date), "{path}");
        }
        // The list itself, and its elements.
        assert!(matches!(
            leaf(".status.conditions").shape,
            Some(Shape::List(_))
        ));
        assert!(matches!(
            leaf(".status.conditions").element().shape,
            Some(Shape::Object { .. })
        ));
        for path in [
            ".spec.replicas",
            ".spec.missing.deeper",
            "..lastTransitionTime",
            ".metadata.name[0]",
        ] {
            assert!(!leaf(path).is_typed(), "{path}");
        }
    }

    /// A CRD's schema compiles to its kind's shape: `metadata` an
    /// `ObjectMeta`, an embedded resource's too, whatever else is typed.
    #[test]
    fn a_crd_schema_compiles_with_object_meta() {
        let schema = json!({"type": "object", "properties": {
            "metadata": {"type": "object"},
            "spec": {"type": "object", "properties": {
                "size": {"x-kubernetes-int-or-string": true, "pattern": QUANTITY_PATTERN},
                "template": {"type": "object", "x-kubernetes-embedded-resource": true, "x-kubernetes-preserve-unknown-fields": true}
            }},
            "status": {"type": "object", "properties": {"at": {"type": "string", "format": "date-time"}}}
        }});
        let expected: Shape = serde_json::from_value(json!({"object": {"fields": {
            "spec": {"object": {"fields": {"size": "quantity", "template": {"object": {"fields": {}}}}}},
            "status": {"object": {"fields": {"at": "date"}}}
        }}}))
        .unwrap();
        let with_metadata = |mut shape: Shape, at: &[&str]| {
            let mut node = &mut shape;
            for step in at {
                let Shape::Object { fields, .. } = node else {
                    unreachable!()
                };
                node = fields.get_mut(*step).unwrap();
            }
            let Shape::Object { fields, .. } = node else {
                unreachable!()
            };
            fields.insert("metadata".into(), object_meta());
            shape
        };
        let expected = with_metadata(with_metadata(expected, &[]), &["spec", "template"]);
        assert_eq!(of_crd(&schema), expected);
        // A schema with nothing typed, or none at all, still has metadata.
        let bare = with_metadata(serde_json::from_value(json!({"object": {}})).unwrap(), &[]);
        assert_eq!(of_crd(&json!({"type": "object"})), bare);
        assert_eq!(of_crd(&Json::Null), bare);
    }

    /// Every kind of every group-version the corpus' apiserver published,
    /// built-in or custom, has the `ObjectMeta` [`of_crd`] gives a custom
    /// resource: the constant is that apiserver's.
    #[test]
    fn every_published_kind_has_the_object_meta_of_a_crd() {
        let root = FsPath::new(env!("CARGO_MANIFEST_DIR")).join("tests/schemas");
        let mut kinds = 0;
        for group in std::fs::read_dir(root).unwrap() {
            for file in std::fs::read_dir(group.unwrap().path()).unwrap() {
                let path = file.unwrap().path();
                let shapes: Shapes =
                    serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
                for (kind, shape) in shapes.0 {
                    let Shape::Object { fields, .. } = shape else {
                        panic!("{} {kind}: not an object", path.display());
                    };
                    assert_eq!(
                        fields.get("metadata"),
                        Some(&object_meta()),
                        "{} {kind}",
                        path.display()
                    );
                    kinds += 1;
                }
            }
        }
        assert!(kinds > 100, "{kinds} kinds");
    }

    /// The apiserver publishes a custom resource's schema as its CRD
    /// declares it, `metadata` an `ObjectMeta`: every CRD on the cluster
    /// compiles from its own schema ([`of_crd`]) to the shape its kind has
    /// in the published document.
    ///
    /// ```text
    /// NUKE_CAPTURE_CONTEXT=kind-bench-k8s04 cargo test schema::tests::crds_compile_as_published -- --ignored
    /// ```
    #[test]
    #[ignore]
    fn crds_compile_as_published() {
        let context =
            std::env::var("NUKE_CAPTURE_CONTEXT").expect("NUKE_CAPTURE_CONTEXT=<context>");
        assert!(
            context.starts_with("kind-"),
            "refusing to read {context}: not a kind cluster"
        );
        let rt = tokio::runtime::Runtime::new().unwrap();
        let (mut checked, mut differ) = (0, Vec::new());
        rt.block_on(async {
            let options = kube::config::KubeConfigOptions {
                context: Some(context),
                ..Default::default()
            };
            let config = kube::Config::from_kubeconfig(&options).await.unwrap();
            let client = Client::try_from(config).unwrap();
            let request =
                http::Request::get("/apis/apiextensions.k8s.io/v1/customresourcedefinitions")
                    .body(Vec::new())
                    .unwrap();
            let mut crds: Json = client.request(request).await.unwrap();
            let mut published: BTreeMap<(String, String), Shapes> = BTreeMap::new();
            for crd in crate::values::take_items(&mut crds) {
                let group = crd["spec"]["group"].as_str().unwrap().to_string();
                let kind = crd["spec"]["names"]["kind"].as_str().unwrap();
                for version in crd["spec"]["versions"].as_array().unwrap() {
                    if version["served"] != true {
                        continue;
                    }
                    let name = version["name"].as_str().unwrap().to_string();
                    let key = (group.clone(), name.clone());
                    if !published.contains_key(&key) {
                        let Stored::Value(shapes) = fetch(&client, &group, &name).await.unwrap()
                        else {
                            panic!("{group}/{name}: no published schema");
                        };
                        published.insert(key.clone(), shapes);
                    }
                    let ours = of_crd(&version["schema"]["openAPIV3Schema"]);
                    checked += 1;
                    if published[&key].kind(kind) != Some(&ours) {
                        differ.push(format!(
                            "{group}/{name} {kind}:\n  published {}\n  compiled  {}",
                            serde_json::to_string(&published[&key].kind(kind)).unwrap(),
                            serde_json::to_string(&ours).unwrap()
                        ));
                    }
                }
            }
        });
        assert!(checked > 0, "no CRD on the cluster");
        assert!(
            differ.is_empty(),
            "{} of {checked} kinds differ:\n{}",
            differ.len(),
            differ.join("\n")
        );
    }

    /// Writes `tests/schemas/<group>/<version>.json`, the shapes of every
    /// group-version the fixture corpus holds, as nuke would store them:
    ///
    /// ```text
    /// NUKE_CAPTURE_CONTEXT=kind-bench-k8s04 cargo test schema::tests::capture -- --ignored
    /// ```
    ///
    /// The context must be a kind cluster, with the corpus' CRDs installed
    /// (`tests/fixtures/seed/seed.nu <context> crds`). A group-version the
    /// cluster serves no schema for is reported and its file left alone.
    #[test]
    #[ignore]
    fn capture() {
        let context =
            std::env::var("NUKE_CAPTURE_CONTEXT").expect("NUKE_CAPTURE_CONTEXT=<context>");
        assert!(
            context.starts_with("kind-"),
            "refusing to capture from {context}: not a kind cluster"
        );
        let mut group_versions: Vec<(String, String)> = crate::columns::tests::load_all()
            .into_iter()
            .map(|(gvr, _)| (gvr.group, gvr.version))
            .collect();
        group_versions.dedup();
        let rt = tokio::runtime::Runtime::new().unwrap();
        let (mut written, mut missing) = (Vec::new(), Vec::new());
        rt.block_on(async {
            let options = kube::config::KubeConfigOptions {
                context: Some(context),
                ..Default::default()
            };
            let config = kube::Config::from_kubeconfig(&options).await.unwrap();
            let client = Client::try_from(config).unwrap();
            for (group, version) in group_versions {
                let out = crate::columns::tests::schema_path(&group, &version);
                match fetch(&client, &group, &version).await.unwrap() {
                    Stored::Value(shapes) => {
                        std::fs::create_dir_all(out.parent().unwrap()).unwrap();
                        let mut text = serde_json::to_string_pretty(&shapes).unwrap();
                        text.push('\n');
                        std::fs::write(&out, text).unwrap();
                        written.push(format!("{group}/{version}: {} kinds", shapes.0.len()));
                    }
                    _ => missing.push(format!("{group}/{version}")),
                }
            }
        });
        eprintln!("written:\n  {}", written.join("\n  "));
        eprintln!("no schema on this cluster:\n  {}", missing.join("\n  "));
    }
}
