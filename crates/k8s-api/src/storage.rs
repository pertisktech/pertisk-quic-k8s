//! PersistentVolume and PersistentVolumeClaim binding, including dynamic
//! provisioning by external provisioners such as NFS.

use std::collections::HashSet;

use serde_json::{json, Value};

use crate::reconcile::{emit_event, list_items};
use crate::{ApiError, Client};

const PROVISIONER: &str = "volume.beta.kubernetes.io/storage-provisioner";
const PROVISIONER_GA: &str = "volume.kubernetes.io/storage-provisioner";
const SELECTED_NODE: &str = "volume.kubernetes.io/selected-node";

fn s<'a>(v: &'a Value, path: &str) -> &'a str {
    v.pointer(path).and_then(Value::as_str).unwrap_or("")
}

fn ns(v: &Value) -> &str {
    v.pointer("/metadata/namespace")
        .and_then(Value::as_str)
        .unwrap_or("default")
}

fn deleting(v: &Value) -> bool {
    !v["metadata"]["deletionTimestamp"].is_null()
}

fn pvc_path(pvc: &Value) -> String {
    format!(
        "/api/v1/namespaces/{}/persistentvolumeclaims/{}",
        ns(pvc),
        s(pvc, "/metadata/name")
    )
}

fn pv_path(pv: &Value) -> String {
    format!("/api/v1/persistentvolumes/{}", s(pv, "/metadata/name"))
}

fn set_annotation(obj: &mut Value, key: &str, value: &str) {
    if !obj["metadata"]["annotations"].is_object() {
        obj["metadata"]["annotations"] = json!({});
    }
    obj["metadata"]["annotations"][key] = json!(value);
}

fn is_default(sc: &Value) -> bool {
    let a = &sc["metadata"]["annotations"];
    a["storageclass.kubernetes.io/is-default-class"].as_str() == Some("true")
        || a["storageclass.beta.kubernetes.io/is-default-class"].as_str() == Some("true")
}

fn default_class(classes: &[Value]) -> Option<&Value> {
    classes
        .iter()
        .filter(|sc| is_default(sc) && !deleting(sc))
        .max_by(|a, b| {
            s(a, "/metadata/creationTimestamp")
                .cmp(s(b, "/metadata/creationTimestamp"))
                .then_with(|| s(b, "/metadata/name").cmp(s(a, "/metadata/name")))
        })
}

/// Returns the class and whether it came from the cluster default.
fn claim_class<'a>(pvc: &'a Value, classes: &'a [Value]) -> (&'a str, bool) {
    if let Some(c) = pvc["spec"]["storageClassName"].as_str() {
        return (c, false);
    }
    if let Some(c) =
        pvc["metadata"]["annotations"]["volume.beta.kubernetes.io/storage-class"].as_str()
    {
        return (c, false);
    }
    match default_class(classes) {
        Some(sc) => (s(sc, "/metadata/name"), true),
        None => ("", false),
    }
}

fn pv_class(pv: &Value) -> &str {
    pv["spec"]["storageClassName"]
        .as_str()
        .or_else(|| {
            pv["metadata"]["annotations"]["volume.beta.kubernetes.io/storage-class"].as_str()
        })
        .unwrap_or("")
}

fn ref_matches(pv: &Value, pvc: &Value) -> bool {
    let r = &pv["spec"]["claimRef"];
    if !r.is_object() {
        return false;
    }
    let ref_ns = r["namespace"].as_str().unwrap_or("default");
    let ref_uid = r["uid"].as_str().unwrap_or("");
    ref_ns == ns(pvc)
        && r["name"].as_str() == Some(s(pvc, "/metadata/name"))
        && (ref_uid.is_empty() || ref_uid == s(pvc, "/metadata/uid"))
}

fn quantity(v: &Value) -> Option<f64> {
    if let Some(n) = v.as_f64() {
        return Some(n);
    }
    let text = v.as_str()?.trim();
    if text.is_empty() {
        return None;
    }
    if let Ok(n) = text.parse::<f64>() {
        return Some(n);
    }
    let suffixes: &[(&str, f64)] = &[
        ("Ki", 1024f64),
        ("Mi", 1024f64.powi(2)),
        ("Gi", 1024f64.powi(3)),
        ("Ti", 1024f64.powi(4)),
        ("Pi", 1024f64.powi(5)),
        ("Ei", 1024f64.powi(6)),
        ("k", 1e3),
        ("K", 1e3),
        ("M", 1e6),
        ("G", 1e9),
        ("T", 1e12),
        ("P", 1e15),
        ("E", 1e18),
        ("m", 1e-3),
    ];
    for (suffix, mult) in suffixes {
        if let Some(n) = text.strip_suffix(suffix) {
            return n.parse::<f64>().ok().map(|n| n * mult);
        }
    }
    None
}

fn selector_matches(pvc: &Value, pv: &Value) -> bool {
    let sel = &pvc["spec"]["selector"];
    if !sel.is_object() {
        return true;
    }
    let labels = &pv["metadata"]["labels"];
    if let Some(m) = sel["matchLabels"].as_object() {
        for (k, v) in m {
            if labels.get(k) != Some(v) {
                return false;
            }
        }
    }
    for e in sel["matchExpressions"].as_array().into_iter().flatten() {
        let key = e["key"].as_str().unwrap_or("");
        let value = labels.get(key);
        let contains = || {
            value.is_some_and(|v| {
                e["values"]
                    .as_array()
                    .is_some_and(|values| values.contains(v))
            })
        };
        let ok = match e["operator"].as_str().unwrap_or("") {
            "In" => contains(),
            "NotIn" => !contains(),
            "Exists" => value.is_some(),
            "DoesNotExist" => value.is_none(),
            _ => false,
        };
        if !ok {
            return false;
        }
    }
    true
}

fn find_pv(pvc: &Value, class: &str, pvs: &[Value], used: &HashSet<String>) -> Option<usize> {
    let requested = s(pvc, "/spec/volumeName");
    let available = |pv: &Value| -> bool {
        if deleting(pv) || used.contains(s(pv, "/metadata/name")) {
            return false;
        }
        let phase = pv["status"]["phase"].as_str().unwrap_or("Available");
        match phase {
            "Available" | "Pending" | "" => true,
            // Recover if the PV was written but the PVC update failed.
            "Bound" => ref_matches(pv, pvc),
            _ => false,
        }
    };

    if !requested.is_empty() {
        return pvs.iter().position(|pv| {
            s(pv, "/metadata/name") == requested
                && available(pv)
                && (pv["spec"]["claimRef"].is_null() || ref_matches(pv, pvc))
        });
    }

    if let Some(i) = pvs.iter().position(|pv| {
        available(pv)
            && ref_matches(pv, pvc)
            && (pv_class(pv) == class
                // A prebound PV may be created without a class.
                || (pv_class(pv).is_empty()
                    && pv["metadata"]["annotations"]["pv.kubernetes.io/provisioned-by"].is_null()))
    }) {
        return Some(i);
    }

    pvs.iter().position(|pv| {
        if !available(pv) || !pv["spec"]["claimRef"].is_null() || pv_class(pv) != class {
            return false;
        }
        let have = quantity(&pv["spec"]["capacity"]["storage"]);
        let want = quantity(&pvc["spec"]["resources"]["requests"]["storage"]);
        if let (Some(have), Some(want)) = (have, want) {
            if have < want {
                return false;
            }
        }
        let pv_mode = pv["spec"]["volumeMode"].as_str().unwrap_or("Filesystem");
        let pvc_mode = pvc["spec"]["volumeMode"].as_str().unwrap_or("Filesystem");
        pv_mode == pvc_mode && selector_matches(pvc, pv)
    })
}

fn bind(pvc: &mut Value, pv: &mut Value, class: &str) {
    let mut claim_ref = pv["spec"]["claimRef"].clone();
    if !claim_ref.is_object() {
        claim_ref = json!({});
    }
    claim_ref["namespace"] = json!(ns(pvc));
    claim_ref["name"] = pvc["metadata"]["name"].clone();
    claim_ref["uid"] = pvc["metadata"]["uid"].clone();
    pv["spec"]["claimRef"] = claim_ref;
    if !pv["status"].is_object() {
        pv["status"] = json!({});
    }
    pv["status"]["phase"] = json!("Bound");

    pvc["spec"]["volumeName"] = pv["metadata"]["name"].clone();
    if pvc["spec"]["storageClassName"].is_null() && !class.is_empty() {
        pvc["spec"]["storageClassName"] = json!(class);
    }
    pvc["status"] = json!({
        "phase": "Bound",
        "accessModes": pvc["spec"]["accessModes"].clone(),
        "capacity": pv["spec"]["capacity"].clone()
    });
    set_annotation(pvc, "pv.kubernetes.io/bind-completed", "yes");
    set_annotation(pvc, "pv.kubernetes.io/bound-by-controller", "yes");
}

/// Prepare an unbound claim for its external provisioner.
/// `selected_node` is the node of a consumer pod, needed for delayed binding.
fn request_provisioning(
    pvc: &mut Value,
    class: &str,
    classes: &[Value],
    selected_node: Option<&str>,
) -> bool {
    let before = pvc.clone();
    if pvc["spec"]["storageClassName"].is_null() && !class.is_empty() {
        pvc["spec"]["storageClassName"] = json!(class);
    }
    if pvc["status"]["phase"].as_str().unwrap_or("").is_empty() {
        if !pvc["status"].is_object() {
            pvc["status"] = json!({});
        }
        pvc["status"]["phase"] = json!("Pending");
    }

    let sc = classes
        .iter()
        .find(|sc| !class.is_empty() && s(sc, "/metadata/name") == class && !deleting(sc));
    if let Some(sc) = sc {
        let provisioner = s(sc, "/provisioner");
        let can_provision = !provisioner.is_empty()
            && provisioner != "kubernetes.io/no-provisioner"
            && s(pvc, "/spec/volumeName").is_empty()
            && pvc["spec"]["selector"].is_null();
        let delayed = s(sc, "/volumeBindingMode") == "WaitForFirstConsumer";
        if can_provision && (!delayed || selected_node.is_some()) {
            if pvc["metadata"]["annotations"][PROVISIONER]
                .as_str()
                .unwrap_or("")
                .is_empty()
            {
                set_annotation(pvc, PROVISIONER, provisioner);
            }
            if pvc["metadata"]["annotations"][PROVISIONER_GA]
                .as_str()
                .unwrap_or("")
                .is_empty()
            {
                set_annotation(pvc, PROVISIONER_GA, provisioner);
            }
            if delayed {
                if let Some(node) = selected_node {
                    if pvc["metadata"]["annotations"][SELECTED_NODE]
                        .as_str()
                        .unwrap_or("")
                        .is_empty()
                    {
                        set_annotation(pvc, SELECTED_NODE, node);
                    }
                }
            }
        }
    }
    *pvc != before
}

fn consumer_node(pods: &[Value], pvc: &Value) -> Option<String> {
    pods.iter().find_map(|pod| {
        if ns(pod) != ns(pvc) || deleting(pod) {
            return None;
        }
        if matches!(s(pod, "/status/phase"), "Succeeded" | "Failed") {
            return None;
        }
        let node = s(pod, "/spec/nodeName");
        if node.is_empty() {
            return None;
        }
        let uses = pod["spec"]["volumes"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|v| {
                v["persistentVolumeClaim"]["claimName"].as_str() == Some(s(pvc, "/metadata/name"))
            });
        uses.then(|| node.to_string())
    })
}

/// Mark volumes Released after their claim is deleted, so external provisioners
/// can apply the Delete reclaim policy.
fn release_orphaned_volumes(client: &Client, pvs: &mut [Value], pvcs: &[Value]) {
    for pv in pvs.iter_mut() {
        let phase = s(pv, "/status/phase");
        let provisioned = pv["metadata"]["annotations"]["pv.kubernetes.io/provisioned-by"]
            .as_str()
            .is_some_and(|v| !v.is_empty());
        if deleting(pv) || !pv["spec"]["claimRef"].is_object() {
            continue;
        }
        if phase != "Bound" && !(provisioned && matches!(phase, "" | "Available" | "Pending")) {
            continue;
        }
        let pv_name = s(pv, "/metadata/name").to_string();
        if pvcs
            .iter()
            .any(|pvc| ref_matches(pv, pvc) || s(pvc, "/spec/volumeName") == pv_name)
        {
            continue;
        }
        let r = &pv["spec"]["claimRef"];
        let (Some(claim_ns), Some(claim_name)) = (r["namespace"].as_str(), r["name"].as_str())
        else {
            continue;
        };
        // Confirm directly before releasing: a Delete reclaim policy removes data.
        let path = format!("/api/v1/namespaces/{claim_ns}/persistentvolumeclaims/{claim_name}");
        let gone = match client.get_json(&path) {
            Ok(current) => !ref_matches(pv, &current),
            Err(ApiError::Status { code: 404, .. }) => true,
            Err(_) => false,
        };
        if !gone {
            continue;
        }
        let mut updated = pv.clone();
        if !updated["status"].is_object() {
            updated["status"] = json!({});
        }
        updated["status"]["phase"] = json!("Released");
        match client.put_json(&pv_path(pv), &updated) {
            Ok((_, saved)) => *pv = saved,
            Err(err) => eprintln!("storage controller: release {pv_name}: {err}"),
        }
    }
}

pub(crate) fn ensure_pvc_bindings(client: &Client) -> Result<usize, ApiError> {
    let mut pvs = list_items(client, "/api/v1/persistentvolumes")?;
    let mut pvcs = list_items(client, "/api/v1/persistentvolumeclaims")?;
    if pvs.is_empty() && pvcs.is_empty() {
        return Ok(0);
    }
    let (classes, classes_ok) = match list_items(client, "/apis/storage.k8s.io/v1/storageclasses") {
        Ok(c) => (c, true),
        Err(err) => {
            eprintln!("storage controller: list storage classes: {err}");
            (Vec::new(), false)
        }
    };

    release_orphaned_volumes(client, &mut pvs, &pvcs);

    let mut used: HashSet<String> = pvcs
        .iter()
        .filter(|p| s(p, "/status/phase") == "Bound")
        .map(|p| s(p, "/spec/volumeName").to_string())
        .filter(|n| !n.is_empty())
        .collect();

    // Oldest claims first, so existing pending claims are served in order.
    pvcs.sort_by(|a, b| {
        s(a, "/metadata/creationTimestamp")
            .cmp(s(b, "/metadata/creationTimestamp"))
            .then_with(|| ns(a).cmp(ns(b)))
            .then_with(|| s(a, "/metadata/name").cmp(s(b, "/metadata/name")))
    });

    let mut pods: Option<Vec<Value>> = None;
    let mut bound = 0usize;
    for mut pvc in pvcs {
        if deleting(&pvc) {
            continue;
        }
        let name = s(&pvc, "/metadata/name").to_string();
        let namespace = ns(&pvc).to_string();

        if s(&pvc, "/status/phase") == "Bound" {
            // Repair the PV side if an update removed its bound status.
            let volume = s(&pvc, "/spec/volumeName").to_string();
            if let Some(pv) = pvs.iter_mut().find(|pv| s(pv, "/metadata/name") == volume) {
                if !deleting(pv)
                    && s(pv, "/status/phase") != "Bound"
                    && s(pv, "/status/phase") != "Released"
                    && ref_matches(pv, &pvc)
                {
                    let mut updated = pv.clone();
                    if !updated["status"].is_object() {
                        updated["status"] = json!({});
                    }
                    updated["status"]["phase"] = json!("Bound");
                    match client.put_json(&pv_path(pv), &updated) {
                        Ok((_, saved)) => *pv = saved,
                        Err(err) => eprintln!("storage controller: bind {volume}: {err}"),
                    }
                }
            }
            continue;
        }

        let (class, _) = claim_class(&pvc, &classes);
        let class = class.to_string();
        if !classes_ok && pvc["spec"]["storageClassName"].is_null() {
            continue;
        }

        if let Some(i) = find_pv(&pvc, &class, &pvs, &used) {
            let mut pv = pvs[i].clone();
            let original_pv = pv.clone();
            bind(&mut pvc, &mut pv, &class);
            let pv_name = s(&pv, "/metadata/name").to_string();
            if pv != original_pv {
                match client.put_json(&pv_path(&pv), &pv) {
                    Ok((_, saved)) => pvs[i] = saved,
                    Err(err) => {
                        eprintln!("storage controller: bind {pv_name}: {err}");
                        continue;
                    }
                }
            }
            used.insert(pv_name.clone());
            match client.put_json(&pvc_path(&pvc), &pvc) {
                Ok(_) => {
                    emit_event(
                        client,
                        &namespace,
                        "PersistentVolumeClaim",
                        &name,
                        "Bound",
                        &format!("Bound claim {namespace}/{name} to volume {pv_name}"),
                        "kube-controller-manager",
                    );
                    bound += 1;
                }
                Err(err) => eprintln!("storage controller: bind {namespace}/{name}: {err}"),
            }
            continue;
        }

        if !classes_ok {
            continue;
        }
        let delayed = classes.iter().any(|sc| {
            s(sc, "/metadata/name") == class
                && s(sc, "/volumeBindingMode") == "WaitForFirstConsumer"
        });
        let mut selected = None;
        if delayed {
            if pods.is_none() {
                pods = Some(list_items(client, "/api/v1/pods").unwrap_or_default());
            }
            selected = pods.as_deref().and_then(|p| consumer_node(p, &pvc));
        }
        if request_provisioning(&mut pvc, &class, &classes, selected.as_deref()) {
            if let Err(err) = client.put_json(&pvc_path(&pvc), &pvc) {
                eprintln!("storage controller: provision {namespace}/{name}: {err}");
            }
        }
    }
    Ok(bound)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn claim(name: &str, class: Option<&str>) -> Value {
        let mut c = json!({
            "metadata":{"name":name,"namespace":"app","uid":format!("uid-{name}")},
            "spec":{"accessModes":["ReadWriteOnce"],"resources":{"requests":{"storage":"1Gi"}}}
        });
        if let Some(class) = class {
            c["spec"]["storageClassName"] = json!(class);
        }
        c
    }

    fn classes() -> Vec<Value> {
        vec![json!({
            "metadata":{"name":"nfs-client","annotations":{
                "storageclass.kubernetes.io/is-default-class":"true"
            }},
            "provisioner":"cluster.local/nfs-subdir-external-provisioner",
            "volumeBindingMode":"Immediate"
        })]
    }

    fn volume(name: &str) -> Value {
        json!({
            "metadata":{"name":name,"annotations":{
                "pv.kubernetes.io/provisioned-by":"cluster.local/nfs-subdir-external-provisioner"
            }},
            "spec":{
                "storageClassName":"nfs-client",
                "capacity":{"storage":"1Gi"},
                "claimRef":{"namespace":"app","name":"data","uid":"uid-data"}
            }
        })
    }

    #[test]
    fn requests_dynamic_volume_for_explicit_and_default_class() {
        let classes = classes();
        for mut c in [claim("data", Some("nfs-client")), claim("other", None)] {
            let (class, _) = claim_class(&c, &classes);
            let class = class.to_string();
            assert!(request_provisioning(&mut c, &class, &classes, None));
            assert_eq!(c["spec"]["storageClassName"], "nfs-client");
            assert_eq!(c["status"]["phase"], "Pending");
            assert_eq!(
                c["metadata"]["annotations"][PROVISIONER],
                "cluster.local/nfs-subdir-external-provisioner"
            );
            assert!(!request_provisioning(&mut c, &class, &classes, None));
        }
    }

    #[test]
    fn binds_prebound_volume_only_to_its_claim() {
        let mut c = claim("data", Some("nfs-client"));
        let other = claim("other", Some("nfs-client"));
        let mut pvs = vec![volume("pv-data")];
        assert_eq!(find_pv(&other, "nfs-client", &pvs, &HashSet::new()), None);
        assert_eq!(find_pv(&c, "nfs-client", &pvs, &HashSet::new()), Some(0));

        let mut recreated = c.clone();
        recreated["metadata"]["uid"] = json!("new-uid");
        assert_eq!(
            find_pv(&recreated, "nfs-client", &pvs, &HashSet::new()),
            None
        );

        bind(&mut c, &mut pvs[0], "nfs-client");
        assert_eq!(c["spec"]["volumeName"], "pv-data");
        assert_eq!(c["status"]["phase"], "Bound");
        assert_eq!(pvs[0]["status"]["phase"], "Bound");

        // A partial bind can be completed on the next reconciliation.
        let c = claim("data", Some("nfs-client"));
        assert_eq!(find_pv(&c, "nfs-client", &pvs, &HashSet::new()), Some(0));
    }

    #[test]
    fn binds_static_volume_and_respects_manual_class() {
        let c = claim("data", Some(""));
        let classes = classes();
        assert_eq!(claim_class(&c, &classes), ("", false));
        let pv = json!({
            "metadata":{"name":"static"},
            "spec":{"capacity":{"storage":"2Gi"}}
        });
        assert_eq!(find_pv(&c, "", &[pv], &HashSet::new()), Some(0));

        let mut c = c;
        request_provisioning(&mut c, "", &classes, None);
        assert!(c["metadata"]["annotations"][PROVISIONER].is_null());
    }

    #[test]
    fn delayed_binding_waits_for_consumer() {
        let mut classes = classes();
        classes[0]["volumeBindingMode"] = json!("WaitForFirstConsumer");
        let mut c = claim("data", Some("nfs-client"));
        request_provisioning(&mut c, "nfs-client", &classes, None);
        assert!(c["metadata"]["annotations"][PROVISIONER].is_null());

        request_provisioning(&mut c, "nfs-client", &classes, Some("node-1"));
        assert_eq!(c["metadata"]["annotations"][SELECTED_NODE], "node-1");
        assert_eq!(
            c["metadata"]["annotations"][PROVISIONER],
            "cluster.local/nfs-subdir-external-provisioner"
        );
    }
}
