// Copyright 2026 S4Core Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! A node whose metadata index is poisoned, over its real HTTP routes (plan
//! FREE-SPACE-WARN.md, FSW-04-2): every mutation answers `503` with
//! `Retry-After` — never `507`, never `500` — reads keep working, readiness
//! takes the node out, health names the state. Freeing space changes none
//! of it; only a restart does.

use axum::{
    body::{Body, Bytes},
    http::{HeaderMap, Request, StatusCode},
};
use s4_api::{create_router, AppState};
use s4_core::storage::{
    capacity::{CapacityError, CapacitySource, DiskCapacity},
    disk_guard::{DiskGuard, DiskGuardConfig},
    BitcaskStorageEngine,
};
use s4_core::StorageEngine;
use s4_features::iam::models::Role;
use serde_json::{json, Value};
use std::sync::{Arc, Once};
use std::time::Duration;
use tower::ServiceExt;

static INIT: Once = Once::new();
const POISONED: &str = "metadata index refuses writes after a failed journal write";

struct Roomy;
impl CapacitySource for Roomy {
    fn measure(&self) -> Result<DiskCapacity, CapacityError> {
        Ok(DiskCapacity {
            total_bytes: 1 << 30,
            available_bytes: 1 << 29,
        })
    }
}

struct Node {
    state: AppState,
    app: axum::Router,
    token: String,
    upload_id: String,
    _dir: tempfile::TempDir,
}

impl Node {
    async fn send(
        &self,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: impl Into<Body>,
    ) -> (StatusCode, HeaderMap, Bytes) {
        let mut request = Request::builder().method(method).uri(path);
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let response = self.app.clone().oneshot(request.body(body.into()).unwrap()).await.unwrap();
        let (parts, body) = response.into_parts();
        (
            parts.status,
            parts.headers,
            axum::body::to_bytes(body, usize::MAX).await.unwrap(),
        )
    }
}

/// A single node with a bucket, an object, an open upload and an admin,
/// all written before the index is poisoned.
async fn node() -> Node {
    INIT.call_once(|| std::env::set_var("S4_DISABLE_AUTH", "1"));
    let dir = tempfile::tempdir().unwrap();
    let guard = Arc::new(
        DiskGuard::new(
            DiskGuardConfig::new(0.70, 0.0, 1 << 20, Duration::from_secs(1)).unwrap(),
            Arc::new(Roomy),
        )
        .unwrap(),
    );
    guard.refresh().await.unwrap();
    let engine = BitcaskStorageEngine::new(
        dir.path().join("volumes"),
        dir.path().join("metadata"),
        16 << 20,
        4096,
        true,
    )
    .await
    .unwrap()
    .with_write_admission(guard);
    let state =
        AppState::with_max_upload_size(engine, "key".into(), "secret".into(), 64 << 20, dir.path())
            .await;
    state
        .iam_storage
        .create_user("admin".into(), "password123".into(), Role::SuperUser)
        .await
        .unwrap();
    let app = create_router(state.clone());
    let mut node = Node {
        state,
        app,
        token: String::new(),
        upload_id: String::new(),
        _dir: dir,
    };
    assert_eq!(
        node.send("PUT", "/poisoned", &[], Body::empty()).await.0,
        StatusCode::OK
    );
    assert_eq!(
        node.send("PUT", "/poisoned/kept.txt", &[], "kept before").await.0,
        StatusCode::OK
    );
    let (status, _, body) =
        node.send("POST", "/poisoned/upload.bin?uploads", &[], Body::empty()).await;
    assert_eq!(status, StatusCode::OK);
    let text = String::from_utf8_lossy(&body);
    node.upload_id = text
        .split("<UploadId>")
        .nth(1)
        .and_then(|rest| rest.split("</UploadId>").next())
        .unwrap()
        .to_string();
    let (status, _, body) = node
        .send(
            "POST",
            "/api/admin/login",
            &[("content-type", "application/json")],
            json!({"username": "admin", "password": "password123"}).to_string(),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    node.token = serde_json::from_slice::<Value>(&body).unwrap()["token"]
        .as_str()
        .unwrap()
        .to_string();
    node
}

fn assert_refused(what: &str, status: StatusCode, headers: &HeaderMap, body: &Bytes) {
    assert_eq!(
        status,
        StatusCode::SERVICE_UNAVAILABLE,
        "{what}: {}",
        String::from_utf8_lossy(body)
    );
    assert_eq!(
        headers.get("retry-after").map(|v| v.to_str().unwrap()),
        Some("1"),
        "{what}"
    );
    assert!(
        String::from_utf8_lossy(body).contains(POISONED),
        "{what}: names the cause"
    );
}

/// Method, path, headers, body.
type Mutation<'a> = (&'a str, String, Vec<(&'a str, &'a str)>, &'a str);

#[tokio::test]
async fn every_mutation_answers_503_with_retry_after_and_reads_still_work() {
    let node = node().await;
    node.state.index_write_state.mark_poisoned();
    let part = format!(
        "/poisoned/upload.bin?partNumber=1&uploadId={}",
        node.upload_id
    );
    let complete = format!("/poisoned/upload.bin?uploadId={}", node.upload_id);
    let delete_body = "<Delete><Object><Key>kept.txt</Key></Object></Delete>";
    let cases: Vec<Mutation> = vec![
        ("PUT", "/poisoned/new.txt".into(), vec![], "new"),
        ("PUT", part, vec![], "part"),
        ("POST", "/poisoned/other.bin?uploads".into(), vec![], ""),
        (
            "POST",
            complete.clone(),
            vec![],
            "<CompleteMultipartUpload/>",
        ),
        ("DELETE", complete, vec![], ""),
        (
            "PUT",
            "/poisoned/copy.txt".into(),
            vec![("x-amz-copy-source", "/poisoned/kept.txt")],
            "",
        ),
        ("DELETE", "/poisoned/kept.txt".into(), vec![], ""),
        ("POST", "/poisoned?delete".into(), vec![], delete_body),
        (
            "PUT",
            "/poisoned/kept.txt?tagging".into(),
            vec![],
            "<Tagging><TagSet/></Tagging>",
        ),
        (
            "PUT",
            "/poisoned/kept.txt?retention".into(),
            vec![],
            "<Retention/>",
        ),
        (
            "PUT",
            "/poisoned/kept.txt?legal-hold".into(),
            vec![],
            "<LegalHold/>",
        ),
        ("DELETE", "/poisoned/kept.txt?tagging".into(), vec![], ""),
        (
            "DELETE",
            "/poisoned/kept.txt?versionId=old".into(),
            vec![],
            "",
        ),
        (
            "PUT",
            "/poisoned?versioning".into(),
            vec![],
            "<VersioningConfiguration/>",
        ),
        (
            "PUT",
            "/poisoned?lifecycle".into(),
            vec![],
            "<LifecycleConfiguration/>",
        ),
        (
            "PUT",
            "/poisoned?encryption".into(),
            vec![],
            "<ServerSideEncryptionConfiguration/>",
        ),
        (
            "PUT",
            "/poisoned?object-lock".into(),
            vec![],
            "<ObjectLockConfiguration/>",
        ),
        ("PUT", "/poisoned?policy".into(), vec![], "{}"),
        (
            "POST",
            "/poisoned?delete&select".into(),
            vec![],
            delete_body,
        ),
        ("PUT", "/another-bucket".into(), vec![], ""),
        ("DELETE", "/poisoned".into(), vec![], ""),
        (
            "PUT",
            "/poisoned?cors".into(),
            vec![],
            "<CORSConfiguration/>",
        ),
        (
            "POST",
            "/poisoned".into(),
            vec![("content-type", "multipart/form-data; boundary=x")],
            "--x--",
        ),
    ];
    for (method, path, headers, body) in cases {
        let (status, answered, bytes) = node.send(method, &path, &headers, body.to_string()).await;
        assert_refused(&format!("{method} {path}"), status, &answered, &bytes);
    }
    // Admin mutations keep their JSON form.
    let bearer = format!("Bearer {}", node.token);
    for (method, path) in [
        ("POST", "/api/admin/users"),
        ("POST", "/api/admin/compaction/run"),
        ("PUT", "/api/admin/buckets/admin-bucket"),
    ] {
        let (status, headers, body) = node
            .send(
                method,
                path,
                &[
                    ("authorization", &bearer),
                    ("content-type", "application/json"),
                ],
                "{}",
            )
            .await;
        assert_refused(&format!("{method} {path}"), status, &headers, &body);
        let answer: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(answer["code"], "ServiceUnavailable", "{path}");
    }

    // Reads keep working, and the refusals wrote nothing.
    let (status, _, body) = node.send("GET", "/poisoned/kept.txt", &[], Body::empty()).await;
    assert_eq!((status, &body[..]), (StatusCode::OK, &b"kept before"[..]));
    assert_eq!(
        node.send("HEAD", "/poisoned/kept.txt", &[], Body::empty()).await.0,
        StatusCode::OK
    );
    let (status, _, listing) = node.send("GET", "/poisoned?list-type=2", &[], Body::empty()).await;
    assert_eq!(status, StatusCode::OK);
    assert!(!String::from_utf8_lossy(&listing).contains("new.txt"));
    assert_eq!(
        node.send("GET", "/poisoned/new.txt", &[], Body::empty()).await.0,
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn readiness_and_health_say_the_node_needs_a_restart() {
    let node = node().await;
    let ready = node.send("GET", "/minio/health/ready", &[], Body::empty()).await;
    assert_eq!(ready.0, StatusCode::OK);
    node.state.index_write_state.mark_poisoned();

    let (status, headers, _) = node.send("GET", "/minio/health/ready", &[], Body::empty()).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(headers["x-s4-readiness"], "index_poisoned");
    assert_eq!(headers["retry-after"], "1");
    assert_eq!(headers["cache-control"], "no-store");
    // Liveness is not readiness: the node still serves reads.
    assert_eq!(
        node.send("GET", "/health", &[], Body::empty()).await.0,
        StatusCode::OK
    );

    let bearer = format!("Bearer {}", node.token);
    let (status, _, body) = node
        .send(
            "GET",
            "/api/admin/node/health",
            &[("authorization", &bearer)],
            Body::empty(),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    let health: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(health["disk"]["state"], "poisoned", "{health}");
    assert_eq!(health["disk"]["index_poisoned"], true);
    assert_eq!(
        health["disk"]["physical_state"], "ok",
        "the sample stays what it is"
    );
    assert_eq!(health["status"], "degraded");
    assert_eq!(
        health["node"]["status"], "alive",
        "membership is not the disk"
    );
}

#[tokio::test]
async fn hundreds_of_refusals_append_nothing() {
    let node = node().await;
    let volumes = node._dir.path().join("volumes");
    let size = |dir: &std::path::Path| -> u64 {
        std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().metadata().unwrap().len())
            .sum()
    };
    node.state.index_write_state.mark_poisoned();
    let before = size(&volumes);
    for i in 0..300 {
        let (status, _, _) =
            node.send("PUT", &format!("/poisoned/k{i}"), &[], vec![7u8; 4096]).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    }
    assert_eq!(size(&volumes), before, "not one byte appended");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn poisoning_during_bulk_delete_retains_partial_success_and_per_key_retry_errors() {
    let node = node().await;
    let index = node.state.storage.read().await.index_db().clone();
    for n in 0..128 {
        node.state
            .storage
            .read()
            .await
            .put_object(
                "poisoned",
                &format!("bulk/{n:03}"),
                b"acknowledged",
                "text/plain",
                &std::collections::HashMap::new(),
            )
            .await
            .unwrap();
    }
    let keys: String =
        (0..128).map(|n| format!("<Object><Key>bulk/{n:03}</Key></Object>")).collect();
    let request = tokio::spawn({
        let app = node.app.clone();
        async move {
            app.oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/poisoned?delete")
                    .body(Body::from(format!("<Delete>{keys}</Delete>")))
                    .unwrap(),
            )
            .await
            .unwrap()
        }
    });
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if index.get("poisoned/bulk/000").await.unwrap().is_none() {
                break;
            }
            assert!(
                !request.is_finished(),
                "a real delete must precede poisoning"
            );
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    node.state.index_write_state.mark_poisoned();
    let response = request.await.unwrap();
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "do not hide already applied deletes"
    );
    assert_eq!(response.headers()["retry-after"], "1");
    let body = axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let text = String::from_utf8(body.to_vec()).unwrap();
    let deleted = text.matches("<Deleted>").count();
    let refused = text.matches("<Code>ServiceUnavailable</Code>").count();
    assert!(deleted > 0 && refused > 0, "{text}");
    assert_eq!(deleted + refused, 128, "every key has an honest result");
    for error in text.split("<Error>").skip(1) {
        let key = error.split("<Key>").nth(1).unwrap().split("</Key>").next().unwrap();
        assert!(
            index.get(&format!("poisoned/{key}")).await.unwrap().is_some(),
            "{key} was refused, not deleted"
        );
    }
}
