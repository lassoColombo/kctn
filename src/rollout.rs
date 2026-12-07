//! Rollout evaluation for Deployments, DaemonSets and StatefulSets: a port of
//! the `StatusViewer`s in kubectl's `pkg/polymorphichelpers/rollout_status.go`
//! — same conditions, same order, same messages.
//!
//! `nuke rollout status` returns the full [`Rollout`].

use anyhow::Result;
use serde_json::Value as Json;

use crate::values::{json_array, json_at, json_i64, json_str, meta_name};

/// The workloads kubectl has a rollout viewer for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Deployment,
    DaemonSet,
    StatefulSet,
}

impl Kind {
    /// The workload of `group` and `kind`, as discovery resolved it. kubectl
    /// matches the group too: OpenKruise's `StatefulSet.apps.kruise.io` is
    /// no `apps` StatefulSet, and has no viewer.
    pub fn of(group: &str, kind: &str) -> Result<Self> {
        match (group, kind) {
            ("apps", "Deployment") => Ok(Kind::Deployment),
            ("apps", "DaemonSet") => Ok(Kind::DaemonSet),
            ("apps", "StatefulSet") => Ok(Kind::StatefulSet),
            ("", kind) => anyhow::bail!("rollout status is not supported for {kind}"),
            (group, kind) => anyhow::bail!("rollout status is not supported for {kind}.{group}"),
        }
    }

    /// The API kind name.
    pub fn name(self) -> &'static str {
        match self {
            Kind::Deployment => "Deployment",
            Kind::DaemonSet => "DaemonSet",
            Kind::StatefulSet => "StatefulSet",
        }
    }
}

/// What one viewer concluded: kubectl's verdict and message.
pub struct Rollout {
    pub kind: Kind,
    /// Rolled out.
    pub done: bool,
    /// A Deployment past its progress deadline, which kubectl reports as an
    /// error; never done.
    pub failed: bool,
    pub message: String,
    pub ready: i64,
    pub desired: i64,
    pub strategy: String,
}

/// kubectl's verdict on `obj`, a workload of `kind`. A DaemonSet or a
/// StatefulSet not on the RollingUpdate strategy is refused before its
/// status is read, as kubectl's viewers refuse it.
pub fn check(kind: Kind, obj: &Json) -> Result<Rollout> {
    let strategy = match kind {
        Kind::Deployment => json_str(obj, &["spec", "strategy", "type"]),
        Kind::DaemonSet | Kind::StatefulSet => json_str(obj, &["spec", "updateStrategy", "type"]),
    }
    .unwrap_or("RollingUpdate")
    .to_string();
    if kind != Kind::Deployment && strategy != "RollingUpdate" {
        anyhow::bail!(
            "{}: rollout status is only available for RollingUpdate strategy type, not {strategy}",
            meta_name(obj),
        );
    }
    Ok(match kind {
        Kind::Deployment => deployment(obj, strategy),
        Kind::DaemonSet => daemonset(obj, strategy),
        Kind::StatefulSet => statefulset(obj, strategy),
    })
}

/// `metadata.generation` and `status.observedGeneration`, both defaulting to 0.
fn generations(obj: &Json) -> (i64, i64) {
    (
        json_i64(obj, &["metadata", "generation"]).unwrap_or(0),
        json_i64(obj, &["status", "observedGeneration"]).unwrap_or(0),
    )
}

fn deployment(obj: &Json, strategy: String) -> Rollout {
    let name = meta_name(obj);
    let spec_replicas = json_i64(obj, &["spec", "replicas"]);
    let replicas = json_i64(obj, &["status", "replicas"]).unwrap_or(0);
    let updated = json_i64(obj, &["status", "updatedReplicas"]).unwrap_or(0);
    let available = json_i64(obj, &["status", "availableReplicas"]).unwrap_or(0);
    let (generation, observed) = generations(obj);

    // kubectl reads the deadline only once the spec is observed.
    let failed = generation <= observed
        && json_array(obj, &["status", "conditions"]).iter().any(|c| {
            json_str(c, &["type"]) == Some("Progressing")
                && json_str(c, &["reason"]) == Some("ProgressDeadlineExceeded")
        });

    let (done, message) = if generation > observed {
        (
            false,
            "waiting for deployment spec update to be observed".to_string(),
        )
    } else if failed {
        (
            false,
            format!("deployment \"{name}\" exceeded its progress deadline"),
        )
    } else if let Some(desired) = spec_replicas.filter(|&d| updated < d) {
        (
            false,
            format!(
                "waiting for deployment \"{name}\" rollout to finish: {updated} out of {desired} new replicas have been updated"
            ),
        )
    } else if replicas > updated {
        (
            false,
            format!(
                "waiting for deployment \"{name}\" rollout to finish: {} old replicas are pending termination",
                replicas - updated
            ),
        )
    } else if available < updated {
        (
            false,
            format!(
                "waiting for deployment \"{name}\" rollout to finish: {available} of {updated} updated replicas are available"
            ),
        )
    } else {
        (
            true,
            format!("deployment \"{name}\" successfully rolled out"),
        )
    };

    Rollout {
        kind: Kind::Deployment,
        done,
        failed,
        message,
        ready: json_i64(obj, &["status", "readyReplicas"]).unwrap_or(0),
        desired: spec_replicas.unwrap_or(1),
        strategy,
    }
}

fn daemonset(obj: &Json, strategy: String) -> Rollout {
    let name = meta_name(obj);
    let desired = json_i64(obj, &["status", "desiredNumberScheduled"]).unwrap_or(0);
    let updated = json_i64(obj, &["status", "updatedNumberScheduled"]).unwrap_or(0);
    let available = json_i64(obj, &["status", "numberAvailable"]).unwrap_or(0);
    let (generation, observed) = generations(obj);

    let (done, message) = if generation > observed {
        (
            false,
            "waiting for daemon set spec update to be observed".to_string(),
        )
    } else if updated < desired {
        (
            false,
            format!(
                "waiting for daemon set \"{name}\" rollout to finish: {updated} out of {desired} new pods have been updated"
            ),
        )
    } else if available < desired {
        (
            false,
            format!(
                "waiting for daemon set \"{name}\" rollout to finish: {available} of {desired} updated pods are available"
            ),
        )
    } else {
        (
            true,
            format!("daemon set \"{name}\" successfully rolled out"),
        )
    };

    Rollout {
        kind: Kind::DaemonSet,
        done,
        failed: false,
        message,
        ready: json_i64(obj, &["status", "numberReady"]).unwrap_or(0),
        desired,
        strategy,
    }
}

/// A StatefulSet on the RollingUpdate strategy, which [`check`] ensures.
fn statefulset(obj: &Json, strategy: String) -> Rollout {
    let spec_replicas = json_i64(obj, &["spec", "replicas"]);
    let ready = json_i64(obj, &["status", "readyReplicas"]).unwrap_or(0);
    let updated = json_i64(obj, &["status", "updatedReplicas"]).unwrap_or(0);
    let current = json_i64(obj, &["status", "currentReplicas"]).unwrap_or(0);
    let current_revision = json_str(obj, &["status", "currentRevision"]).unwrap_or("");
    let update_revision = json_str(obj, &["status", "updateRevision"]).unwrap_or("");
    let rolling_update = json_at(obj, &["spec", "updateStrategy", "rollingUpdate"]);
    let (generation, observed) = generations(obj);

    let (done, message) = if observed == 0 || generation > observed {
        (
            false,
            "waiting for statefulset spec update to be observed".to_string(),
        )
    } else if let Some(desired) = spec_replicas.filter(|&d| ready < d) {
        (
            false,
            format!("waiting for {} pods to be ready", desired - ready),
        )
    } else if let Some(rolling_update) = rolling_update {
        // The apiserver creates `rollingUpdate` (with `partition: 0`) only
        // when `type` is unset too; a set written with `type: RollingUpdate`
        // and no `rollingUpdate` takes the revision branch below, as
        // kubectl's viewer does.
        let partition = json_i64(rolling_update, &["partition"]);
        match (spec_replicas, partition) {
            (Some(desired), Some(partition)) if updated < desired - partition => (
                false,
                format!(
                    "waiting for partitioned roll out to finish: {updated} out of {} new pods have been updated",
                    desired - partition
                ),
            ),
            _ => (
                true,
                format!("partitioned roll out complete: {updated} new pods have been updated"),
            ),
        }
    } else if update_revision != current_revision {
        (
            false,
            format!(
                "waiting for statefulset rolling update to complete {updated} pods at revision {update_revision}"
            ),
        )
    } else {
        (
            true,
            format!(
                "statefulset rolling update complete {current} pods at revision {current_revision}"
            ),
        )
    };

    Rollout {
        kind: Kind::StatefulSet,
        done,
        failed: false,
        message,
        ready,
        desired: spec_replicas.unwrap_or(1),
        strategy,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn deployment_verdicts() {
        let base = json!({"metadata": {"name": "d", "generation": 2},
            "spec": {"replicas": 3},
            "status": {"observedGeneration": 2, "replicas": 3, "updatedReplicas": 3, "availableReplicas": 3}});
        let verdict = |v: Json| {
            let r = check(Kind::Deployment, &v).unwrap();
            (r.done, r.failed, r.message)
        };
        let waiting = |message: &str| (false, false, message.to_string());
        assert_eq!(
            verdict(base.clone()),
            (
                true,
                false,
                "deployment \"d\" successfully rolled out".into()
            )
        );

        let mut v = base.clone();
        v["status"]["observedGeneration"] = json!(1);
        assert_eq!(
            verdict(v),
            waiting("waiting for deployment spec update to be observed")
        );

        let mut v = base.clone();
        v["status"]["replicas"] = json!(4);
        assert_eq!(
            verdict(v),
            waiting(
                "waiting for deployment \"d\" rollout to finish: 1 old replicas are pending termination"
            )
        );

        let mut v = base.clone();
        v["status"]["availableReplicas"] = json!(2);
        assert_eq!(
            verdict(v),
            waiting(
                "waiting for deployment \"d\" rollout to finish: 2 of 3 updated replicas are available"
            )
        );

        let mut v = base;
        v["status"]["conditions"] =
            json!([{"type": "Progressing", "reason": "ProgressDeadlineExceeded"}]);
        let (done, failed, _) = verdict(v.clone());
        assert!(!done && failed);
        // Not before the spec is observed, as kubectl reads it.
        v["metadata"]["generation"] = json!(3);
        assert!(!verdict(v).1);
    }

    /// kubectl picks a viewer by group and kind: another group's
    /// StatefulSet has none.
    #[test]
    fn only_the_apps_workloads_have_a_viewer() {
        assert_eq!(Kind::of("apps", "StatefulSet").unwrap(), Kind::StatefulSet);
        let refused = |group, kind| Kind::of(group, kind).unwrap_err().to_string();
        assert_eq!(
            refused("apps.kruise.io", "StatefulSet"),
            "rollout status is not supported for StatefulSet.apps.kruise.io"
        );
        assert_eq!(
            refused("", "ConfigMap"),
            "rollout status is not supported for ConfigMap"
        );
    }

    /// kubectl's viewers refuse a DaemonSet or StatefulSet that is not on
    /// RollingUpdate, whatever its status says; a Deployment has no such
    /// rule. A partition left over from RollingUpdate is never read.
    #[test]
    fn on_delete_is_refused() {
        let v = json!({"metadata": {"name": "d", "generation": 1},
            "spec": {"updateStrategy": {"type": "OnDelete", "rollingUpdate": {"partition": 2}}},
            "status": {"observedGeneration": 1}});
        assert_eq!(
            check(Kind::DaemonSet, &v).err().unwrap().to_string(),
            "d: rollout status is only available for RollingUpdate strategy type, not OnDelete"
        );
        assert!(check(Kind::StatefulSet, &v).is_err());
        assert!(check(Kind::Deployment, &v).is_ok());
    }

    #[test]
    fn statefulset_partition() {
        let v = json!({"metadata": {"name": "s", "generation": 1},
            "spec": {"replicas": 3, "updateStrategy": {"rollingUpdate": {"partition": 2}}},
            "status": {"observedGeneration": 1, "readyReplicas": 3, "updatedReplicas": 1, "currentReplicas": 2,
                       "currentRevision": "a", "updateRevision": "b"}});
        let r = check(Kind::StatefulSet, &v).unwrap();
        assert!(r.done);
        assert_eq!(r.strategy, "RollingUpdate");
        assert_eq!(
            r.message,
            "partitioned roll out complete: 1 new pods have been updated"
        );
    }
}
