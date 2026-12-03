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

//! Browser POST authentication against the complete S3 router and a real engine.

use axum::{body::Body, http::Request, http::StatusCode, Router};
use base64::{engine::general_purpose::STANDARD, Engine};
use chrono::{Duration, Utc};
use s4_api::{create_router, AppState};
use s4_core::storage::{BitcaskStorageEngine, StorageEngine};
use s4_features::iam::Role;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tower::ServiceExt;

static AUTH_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
const ORIGINAL: &[u8] = b"id,private\n1,private-marker\n";
const MIME: &str = "multipart/form-data; boundary=regression-boundary";

struct Fixture {
    app: Router,
    state: AppState,
    _dir: tempfile::TempDir,
}

impl Fixture {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let engine = BitcaskStorageEngine::new(
            dir.path().join("volumes"),
            dir.path().join("metadata"),
            16 * 1024 * 1024,
            4096,
            false,
        )
        .await
        .unwrap();
        let state = AppState::new(
            engine,
            "owner".into(),
            "test-owner-secret".into(),
            dir.path(),
        )
        .await;
        let fixture = Self {
            app: create_router(state.clone()),
            state,
            _dir: dir,
        };
        for bucket in ["bucket", "other"] {
            assert_eq!(
                fixture.request("PUT", &format!("/{bucket}"), "", vec![], true).await.0,
                StatusCode::OK
            );
        }
        assert_eq!(
            fixture
                .request(
                    "PUT",
                    "/bucket/original.csv",
                    "text/csv",
                    ORIGINAL.to_vec(),
                    true
                )
                .await
                .0,
            StatusCode::OK
        );
        fixture
    }

    async fn send(&self, path: &str, mime: &str, body: Vec<u8>) -> (StatusCode, Vec<u8>) {
        self.request("POST", path, mime, body, false).await
    }

    async fn request(
        &self,
        method: &str,
        path: &str,
        mime: &str,
        body: Vec<u8>,
        signed: bool,
    ) -> (StatusCode, Vec<u8>) {
        let mut request = Request::builder()
            .method(method)
            .uri(path)
            .header("content-type", mime)
            .header("content-length", body.len());
        if signed {
            let now = Utc::now();
            let date = now.format("%Y%m%d").to_string();
            let timestamp = now.format("%Y%m%dT%H%M%SZ").to_string();
            let payload = hex::encode(Sha256::digest(&body));
            let (path_only, query) = path.split_once('?').unwrap_or((path, ""));
            let mut query: Vec<_> = query
                .split('&')
                .filter(|item| !item.is_empty())
                .map(|item| item.split_once('=').unwrap_or((item, "")))
                .collect();
            query.sort();
            let query = query
                .into_iter()
                .map(|(key, value)| format!("{key}={value}"))
                .collect::<Vec<_>>()
                .join("&");
            let canonical = format!("{method}\n{path_only}\n{query}\nhost:localhost\nx-amz-content-sha256:{payload}\nx-amz-date:{timestamp}\n\nhost;x-amz-content-sha256;x-amz-date\n{payload}");
            let scope = format!("{date}/us-east-1/s3/aws4_request");
            let to_sign = format!(
                "AWS4-HMAC-SHA256\n{timestamp}\n{scope}\n{}",
                hex::encode(Sha256::digest(canonical))
            );
            let signing_key = s4_api::auth::signature_v4::calculate_signing_key(
                "test-owner-secret",
                &date,
                "us-east-1",
                "s3",
            );
            let signature = s4_api::auth::signature_v4::calculate_signature(&signing_key, &to_sign);
            request = request.header("host", "localhost").header("x-amz-content-sha256", payload).header("x-amz-date", timestamp).header("authorization", format!("AWS4-HMAC-SHA256 Credential=owner/{scope}, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature={signature}"));
        }
        let response =
            self.app.clone().oneshot(request.body(Body::from(body)).unwrap()).await.unwrap();
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap();
        (status, body.to_vec())
    }

    async fn unchanged(&self) {
        let storage = self.state.storage.read().await;
        assert_eq!(
            storage.get_object("bucket", "original.csv").await.unwrap().0,
            ORIGINAL
        );
        assert!(storage.head_object("bucket", "anonymous.txt").await.is_err());
        assert!(storage.list_multipart_sessions_after(None, 100).unwrap().is_empty());
    }

    async fn credentials(&self, role: Role) -> (String, String, String) {
        let user = self
            .state
            .iam_storage
            .create_user(
                format!("user_{}", &uuid::Uuid::new_v4().simple().to_string()[..24]),
                "Test-password-123".into(),
                role,
            )
            .await
            .unwrap();
        let keys = self.state.iam_storage.generate_s3_credentials(&user.id).await.unwrap();
        (user.id, keys.access_key, keys.secret_key)
    }
}

fn set(fields: &mut [(String, String)], name: &str, value: impl Into<String>) {
    fields.iter_mut().find(|(field, _)| field == name).unwrap().1 = value.into();
}

fn form(fields: &[(String, String)], filename: &str, file: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    for (name, value) in fields {
        body.extend_from_slice(format!("--regression-boundary\r\nContent-Disposition: form-data; name=\"{name}\"\r\n\r\n{value}\r\n").as_bytes());
    }
    body.extend_from_slice(format!("--regression-boundary\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{filename}\"\r\nContent-Type: text/plain\r\n\r\n").as_bytes());
    body.extend_from_slice(file);
    body.extend_from_slice(b"\r\n--regression-boundary--\r\n");
    body
}

fn signed_fields(access: &str, secret: &str, key: &str) -> (Vec<(String, String)>, Value) {
    let now = Utc::now();
    let date = now.format("%Y%m%d").to_string();
    let timestamp = now.format("%Y%m%dT%H%M%SZ").to_string();
    let credential = format!("{access}/{date}/us-east-1/s3/aws4_request");
    let policy = json!({
        "expiration": (now + Duration::hours(1)).to_rfc3339(),
        "conditions": [
            {"bucket": "bucket"}, ["starts-with", "$key", "uploads/"],
            {"x-amz-algorithm": "AWS4-HMAC-SHA256"},
            {"x-amz-credential": credential}, {"x-amz-date": timestamp},
            ["content-length-range", 1, 100]
        ]
    });
    let fields = vec![
        ("key".into(), key.into()),
        ("x-amz-algorithm".into(), "AWS4-HMAC-SHA256".into()),
        ("x-amz-credential".into(), credential),
        ("x-amz-date".into(), timestamp),
    ];
    (resign(fields, &policy, secret), policy)
}

fn resign(
    mut fields: Vec<(String, String)>,
    policy: &Value,
    secret: &str,
) -> Vec<(String, String)> {
    fields.retain(|(name, _)| name != "policy" && name != "x-amz-signature");
    let encoded = STANDARD.encode(serde_json::to_vec(policy).unwrap());
    let credential = &fields.iter().find(|(name, _)| name == "x-amz-credential").unwrap().1;
    let parts: Vec<_> = credential.split('/').collect();
    let signing_key =
        s4_api::auth::signature_v4::calculate_signing_key(secret, parts[1], parts[2], parts[3]);
    let signature = s4_api::auth::signature_v4::calculate_signature(&signing_key, &encoded);
    fields.push(("policy".into(), encoded));
    fields.push(("x-amz-signature".into(), signature));
    fields
}

#[tokio::test]
async fn unsigned_posts_are_forbidden_without_side_effects() {
    let _lock = AUTH_LOCK.lock().await;
    std::env::set_var("S4_DISABLE_AUTH", "0");
    let fixture = Fixture::new().await;
    for key in ["anonymous.txt", "original.csv"] {
        let body = form(&[("key".into(), key.into())], "file.txt", b"anonymous");
        assert_eq!(
            fixture.send("/bucket", MIME, body).await.0,
            StatusCode::FORBIDDEN,
            "browser POST: {key}"
        );
        fixture.unchanged().await;
    }
    for path in [
        "/bucket?delete",
        "/bucket?%64elete",
        "/bucket?sql",
        "/bucket/original.csv?select&select-type=2",
        "/bucket/anonymous.txt?uploads",
        "/bucket/anonymous.txt?uploadId=unknown",
    ] {
        let body = b"<Delete><Object><Key>original.csv</Key></Object></Delete>".to_vec();
        assert_eq!(
            fixture.send(path, MIME, body).await.0,
            StatusCode::FORBIDDEN,
            "{path}"
        );
        fixture.unchanged().await;
    }
    for mime in [
        "multipart/form-data-bogus; boundary=regression-boundary",
        "multipart/form-data",
        "application/xml",
    ] {
        assert_eq!(
            fixture
                .send(
                    "/bucket",
                    mime,
                    form(
                        &[("key".into(), "anonymous.txt".into())],
                        "file.txt",
                        b"anonymous"
                    )
                )
                .await
                .0,
            StatusCode::FORBIDDEN
        );
    }
    assert_eq!(
        fixture
            .request(
                "PUT",
                "/bucket/anonymous.txt",
                "text/plain",
                b"anonymous".to_vec(),
                false
            )
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    fixture.unchanged().await;
}

#[tokio::test]
async fn writer_and_environment_signed_forms_work_and_reader_is_forbidden() {
    let _lock = AUTH_LOCK.lock().await;
    std::env::set_var("S4_DISABLE_AUTH", "0");
    let fixture = Fixture::new().await;
    let (_, writer_access, writer_secret) = fixture.credentials(Role::Writer).await;
    for (access, secret, key, data) in [
        (
            "owner".to_string(),
            "test-owner-secret".to_string(),
            "uploads/env/${filename}",
            b"env-bytes".as_slice(),
        ),
        (
            writer_access,
            writer_secret,
            "uploads/writer/${filename}",
            b"writer-bytes".as_slice(),
        ),
    ] {
        let (fields, _) = signed_fields(&access, &secret, key);
        let (status, body) = fixture.send("/bucket", MIME, form(&fields, "file.txt", data)).await;
        assert_eq!(
            status,
            StatusCode::NO_CONTENT,
            "{}",
            String::from_utf8_lossy(&body)
        );
        assert_eq!(
            fixture
                .state
                .storage
                .read()
                .await
                .get_object("bucket", &key.replace("${filename}", "file.txt"))
                .await
                .unwrap()
                .0,
            data
        );
    }
    let (_, access, secret) = fixture.credentials(Role::Reader).await;
    let (fields, _) = signed_fields(&access, &secret, "uploads/reader.txt");
    assert_eq!(
        fixture.send("/bucket", MIME, form(&fields, "file.txt", b"reader")).await.0,
        StatusCode::FORBIDDEN
    );
    assert!(fixture
        .state
        .storage
        .read()
        .await
        .head_object("bucket", "uploads/reader.txt")
        .await
        .is_err());
}

#[tokio::test]
async fn filename_expands_in_redirect_content_type_and_metadata_before_policy_validation() {
    let _lock = AUTH_LOCK.lock().await;
    std::env::set_var("S4_DISABLE_AUTH", "0");
    let fixture = Fixture::new().await;
    let (mut fields, mut policy) =
        signed_fields("owner", "test-owner-secret", "uploads/${filename}");
    fields.extend([
        (
            "success_action_redirect".into(),
            "http://127.0.0.1:9/complete/${filename}".into(),
        ),
        ("content-type".into(), "application/${filename}".into()),
        ("x-amz-meta-filename".into(), "${filename}".into()),
    ]);
    policy["conditions"][1] = json!(["eq", "$key", "uploads/file.txt"]);
    policy["conditions"].as_array_mut().unwrap().extend([
        json!({"success_action_redirect": "http://127.0.0.1:9/complete/file.txt"}),
        json!({"content-type": "application/file.txt"}),
        json!({"x-amz-meta-filename": "file.txt"}),
    ]);
    let fields = resign(fields, &policy, "test-owner-secret");
    let request = Request::builder()
        .method("POST")
        .uri("/bucket")
        .header("content-type", MIME)
        .body(Body::from(form(&fields, "file.txt", b"expanded")))
        .unwrap();
    let response = fixture.app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::SEE_OTHER);
    assert_eq!(
        response.headers()["location"],
        "http://127.0.0.1:9/complete/file.txt"
    );
    let (data, record) = fixture
        .state
        .storage
        .read()
        .await
        .get_object("bucket", "uploads/file.txt")
        .await
        .unwrap();
    assert_eq!(data, b"expanded");
    assert_eq!(record.content_type, "application/file.txt");

    let mut invalid = fields;
    set(
        &mut invalid,
        "success_action_redirect",
        "http://127.0.0.1:9/other/${filename}",
    );
    assert_eq!(
        fixture.send("/bucket", MIME, form(&invalid, "file.txt", b"denied")).await.0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        fixture
            .state
            .storage
            .read()
            .await
            .get_object("bucket", "uploads/file.txt")
            .await
            .unwrap()
            .0,
        b"expanded"
    );
}

fn presigned_request(
    method: &str,
    path: &str,
    access: &str,
    secret: &str,
    body: &[u8],
) -> Request<Body> {
    fn encode(value: &str) -> String {
        value
            .bytes()
            .map(|byte| {
                if byte.is_ascii_alphanumeric() || b"-_.~".contains(&byte) {
                    char::from(byte).to_string()
                } else {
                    format!("%{byte:02X}")
                }
            })
            .collect()
    }
    let now = Utc::now();
    let date = now.format("%Y%m%d").to_string();
    let timestamp = now.format("%Y%m%dT%H%M%SZ").to_string();
    let scope = format!("{date}/us-east-1/s3/aws4_request");
    let mut parameters = vec![
        ("X-Amz-Algorithm", "AWS4-HMAC-SHA256".to_string()),
        ("X-Amz-Credential", format!("{access}/{scope}")),
        ("X-Amz-Date", timestamp.clone()),
        ("X-Amz-Expires", "300".to_string()),
        ("X-Amz-SignedHeaders", "host".to_string()),
    ];
    parameters.sort();
    let query = parameters
        .into_iter()
        .map(|(name, value)| format!("{name}={}", encode(&value)))
        .collect::<Vec<_>>()
        .join("&");
    let canonical = format!("{method}\n{path}\n{query}\nhost:localhost\n\nhost\nUNSIGNED-PAYLOAD");
    let to_sign = format!(
        "AWS4-HMAC-SHA256\n{timestamp}\n{scope}\n{}",
        hex::encode(Sha256::digest(canonical))
    );
    let signing_key =
        s4_api::auth::signature_v4::calculate_signing_key(secret, &date, "us-east-1", "s3");
    let signature = s4_api::auth::signature_v4::calculate_signature(&signing_key, &to_sign);
    Request::builder()
        .method(method)
        .uri(format!("{path}?{query}&X-Amz-Signature={signature}"))
        .header("host", "localhost")
        .header("content-length", body.len())
        .body(Body::from(body.to_vec()))
        .unwrap()
}

#[tokio::test]
async fn environment_and_writer_presigned_put_and_get_work() {
    let _lock = AUTH_LOCK.lock().await;
    std::env::set_var("S4_DISABLE_AUTH", "0");
    let fixture = Fixture::new().await;
    let (_, access, secret) = fixture.credentials(Role::Writer).await;
    for (access, secret, path, data) in [
        (
            "owner".to_string(),
            "test-owner-secret".to_string(),
            "/bucket/presigned-env.txt",
            b"presigned-env".as_slice(),
        ),
        (
            access,
            secret,
            "/bucket/presigned-writer.txt",
            b"presigned-writer".as_slice(),
        ),
    ] {
        let request = presigned_request("PUT", path, &access, &secret, data);
        assert!(!request.headers().contains_key("authorization"));
        let response = fixture.app.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let response = fixture
            .app
            .clone()
            .oneshot(presigned_request("GET", path, &access, &secret, b""))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap().as_ref(),
            data
        );
    }
}

#[tokio::test]
async fn invalid_policies_scopes_and_missing_fields_never_write() {
    let _lock = AUTH_LOCK.lock().await;
    std::env::set_var("S4_DISABLE_AUTH", "0");
    let fixture = Fixture::new().await;
    let (fields, policy) = signed_fields("owner", "test-owner-secret", "uploads/denied.txt");

    for name in [
        "policy",
        "x-amz-signature",
        "x-amz-algorithm",
        "x-amz-credential",
        "x-amz-date",
    ] {
        let mut missing = fields.clone();
        missing.retain(|(field, _)| field != name);
        assert_eq!(
            fixture.send("/bucket", MIME, form(&missing, "file.txt", b"denied")).await.0,
            StatusCode::FORBIDDEN,
            "missing {name}"
        );
    }
    for (name, value) in [
        ("x-amz-algorithm", "AWS4-HMAC-SHA1".to_string()),
        ("x-amz-signature", "00".repeat(32)),
        ("x-amz-signature", "not-hex".to_string()),
        ("policy", "not-base64".to_string()),
        ("policy", STANDARD.encode(b"not-json")),
        ("x-amz-date", "20260101T000000Z".to_string()),
        ("x-amz-date", "invalid".to_string()),
        (
            "x-amz-credential",
            "owner/20261202/us-east-1/s3".to_string(),
        ),
        (
            "x-amz-credential",
            "owner/20261202/us-east-1/s3/invalid".to_string(),
        ),
        (
            "x-amz-credential",
            "owner/20261202/us-east-1/iam/aws4_request".to_string(),
        ),
    ] {
        let mut invalid = fields.clone();
        set(&mut invalid, name, value);
        assert_eq!(
            fixture.send("/bucket", MIME, form(&invalid, "file.txt", b"denied")).await.0,
            StatusCode::FORBIDDEN,
            "invalid {name}"
        );
    }

    // These signatures and policy fields agree with each malformed scope.
    // Refusal must come from scope validation, not a coincidental bad HMAC.
    let date = &fields.iter().find(|(name, _)| name == "x-amz-date").unwrap().1[..8];
    for credential in [
        format!("owner/{date}/us-east-1/iam/aws4_request"),
        format!("owner/{date}/us-east-1/s3/invalid"),
        format!("owner/{date}//s3/aws4_request"),
        "owner/20000101/us-east-1/s3/aws4_request".to_string(),
    ] {
        let mut invalid = fields.clone();
        set(&mut invalid, "x-amz-credential", credential.clone());
        let mut invalid_policy = policy.clone();
        invalid_policy["conditions"][3] = json!({"x-amz-credential": credential});
        let invalid = resign(invalid, &invalid_policy, "test-owner-secret");
        assert_eq!(
            fixture.send("/bucket", MIME, form(&invalid, "file.txt", b"denied")).await.0,
            StatusCode::FORBIDDEN
        );
    }

    let mut policies = Vec::new();
    let mut expired = policy.clone();
    expired["expiration"] = json!((Utc::now() - Duration::seconds(1)).to_rfc3339());
    policies.push(expired);
    let mut bucket = policy.clone();
    bucket["conditions"][0] = json!({"bucket": "other"});
    policies.push(bucket);
    let mut key = policy.clone();
    key["conditions"][1] = json!(["eq", "$key", "uploads/other.txt"]);
    policies.push(key);
    for condition in [
        json!(["unknown", "$key", ""]),
        json!({"unknown-field": "value"}),
        json!(["content-length-range", 0, 2]),
        json!(["content-length-range", 10, 20]),
        json!(["content-length-range", 9, 2]),
        json!(["content-length-range", -1, 20]),
        json!(["content-length-range", "0", 20]),
        json!(["eq", "$key"]),
    ] {
        let mut invalid = policy.clone();
        invalid["conditions"].as_array_mut().unwrap().push(condition);
        policies.push(invalid);
    }
    let mut uncovered = policy.clone();
    uncovered["conditions"].as_array_mut().unwrap().remove(0);
    policies.push(uncovered);
    for invalid in policies {
        let invalid_fields = resign(fields.clone(), &invalid, "test-owner-secret");
        assert_eq!(
            fixture
                .send(
                    "/bucket",
                    MIME,
                    form(&invalid_fields, "file.txt", b"denied")
                )
                .await
                .0,
            StatusCode::FORBIDDEN,
            "{invalid}"
        );
    }
    assert_eq!(
        fixture.send("/other", MIME, form(&fields, "file.txt", b"denied")).await.0,
        StatusCode::FORBIDDEN
    );
    assert!(fixture
        .state
        .storage
        .read()
        .await
        .head_object("bucket", "uploads/denied.txt")
        .await
        .is_err());
    assert!(fixture
        .state
        .storage
        .read()
        .await
        .head_object("other", "uploads/denied.txt")
        .await
        .is_err());
    fixture.unchanged().await;
}

#[tokio::test]
async fn duplicates_malformed_forms_and_unsafe_keys_never_write() {
    let _lock = AUTH_LOCK.lock().await;
    std::env::set_var("S4_DISABLE_AUTH", "0");
    let fixture = Fixture::new().await;
    let (fields, policy) = signed_fields("owner", "test-owner-secret", "uploads/denied.txt");
    for name in [
        "key",
        "KEY",
        "policy",
        "x-amz-signature",
        "X-Amz-Credential",
    ] {
        let mut duplicate = fields.clone();
        let original = fields
            .iter()
            .find(|(field, _)| field.eq_ignore_ascii_case(name))
            .unwrap()
            .1
            .clone();
        duplicate.push((name.into(), original));
        assert!(
            fixture
                .send("/bucket", MIME, form(&duplicate, "file.txt", b"denied"))
                .await
                .0
                .is_client_error(),
            "{name}"
        );
    }
    let valid_json = serde_json::to_string(&policy).unwrap();
    let duplicate_expiration = valid_json.replacen(
        "\"expiration\":",
        &format!("\"expiration\":{},\"expiration\":", policy["expiration"]),
        1,
    );
    let duplicate_bucket = valid_json.replacen(
        "\"bucket\":\"bucket\"",
        "\"bucket\":\"bucket\",\"bucket\":\"bucket\"",
        1,
    );
    for json in [duplicate_expiration, duplicate_bucket] {
        assert_ne!(
            json, valid_json,
            "duplicate fixture must actually contain a duplicate"
        );
        let mut invalid = fields.clone();
        let encoded = STANDARD.encode(json);
        let date = Utc::now().format("%Y%m%d").to_string();
        let signing_key = s4_api::auth::signature_v4::calculate_signing_key(
            "test-owner-secret",
            &date,
            "us-east-1",
            "s3",
        );
        let signature = s4_api::auth::signature_v4::calculate_signature(&signing_key, &encoded);
        set(&mut invalid, "policy", encoded);
        set(&mut invalid, "x-amz-signature", signature);
        assert_eq!(
            fixture.send("/bucket", MIME, form(&invalid, "file.txt", b"denied")).await.0,
            StatusCode::FORBIDDEN
        );
    }
    let body = form(&fields, "file.txt", b"denied");
    assert!(fixture
        .send("/bucket", MIME, body[..body.len() - 12].to_vec())
        .await
        .0
        .is_client_error());
    let mut broken_tail = body[..body.len() - b"--regression-boundary--\r\n".len()].to_vec();
    broken_tail.extend_from_slice(
        b"--regression-boundary\r\nContent-Disposition: form-data; name=\"broken\"\r\n",
    );
    assert!(fixture.send("/bucket", MIME, broken_tail).await.0.is_client_error());
    let mut extra_file = body[..body.len() - b"--regression-boundary--\r\n".len()].to_vec();
    extra_file.extend(form(&[], "second.txt", b"second"));
    assert!(fixture.send("/bucket", MIME, extra_file).await.0.is_client_error());
    for (key, filename) in [
        ("/absolute", "file.txt"),
        ("uploads/../escape", "file.txt"),
        ("uploads/${filename}", "../escape"),
    ] {
        let (fields, mut policy) = signed_fields("owner", "test-owner-secret", key);
        policy["conditions"][1] = json!(["eq", "$key", key.replace("${filename}", filename)]);
        let fields = resign(fields, &policy, "test-owner-secret");
        assert!(fixture
            .send("/bucket", MIME, form(&fields, filename, b"denied"))
            .await
            .0
            .is_client_error());
    }
    assert!(fixture
        .state
        .storage
        .read()
        .await
        .head_object("bucket", "uploads/denied.txt")
        .await
        .is_err());
    fixture.unchanged().await;
}

#[tokio::test]
async fn all_policy_fields_and_expanded_filename_are_enforced() {
    let _lock = AUTH_LOCK.lock().await;
    std::env::set_var("S4_DISABLE_AUTH", "0");
    let fixture = Fixture::new().await;
    let (mut fields, mut policy) =
        signed_fields("owner", "test-owner-secret", "uploads/${filename}");
    policy["conditions"][1] = json!(["eq", "$key", "uploads/file.txt"]);
    policy["conditions"][5] = json!(["content-length-range", 6, 6]);
    fields.push((
        "Content-Type".to_ascii_lowercase(),
        "text/plain,text/csv".into(),
    ));
    fields.push(("x-amz-meta-owner".into(), "team".into()));
    policy["conditions"].as_array_mut().unwrap().extend([
        json!(["starts-with", "$Content-Type", "text/"]),
        json!({"x-amz-meta-owner": "team"}),
    ]);
    let fields = resign(fields, &policy, "test-owner-secret");
    let mixed_case_mime = "Multipart/Form-Data; boundary=\"regression-boundary\"";
    assert_eq!(
        fixture
            .send(
                "/bucket",
                mixed_case_mime,
                form(&fields, "file.txt", b"signed")
            )
            .await
            .0,
        StatusCode::NO_CONTENT
    );
    for (name, value) in [
        ("content-type", "text/plain,image/png"),
        ("x-amz-meta-owner", "other"),
    ] {
        let mut invalid = fields.clone();
        set(&mut invalid, name, value);
        assert_eq!(
            fixture.send("/bucket", MIME, form(&invalid, "file.txt", b"denied")).await.0,
            StatusCode::FORBIDDEN
        );
    }
    let mut uncovered = fields.clone();
    uncovered.push(("success_action_status".into(), "201".into()));
    assert_eq!(
        fixture.send("/bucket", MIME, form(&uncovered, "file.txt", b"denied")).await.0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        fixture.send("/bucket", MIME, form(&fields, "different.txt", b"denied")).await.0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        fixture
            .state
            .storage
            .read()
            .await
            .get_object("bucket", "uploads/file.txt")
            .await
            .unwrap()
            .0,
        b"signed"
    );
}

#[tokio::test]
async fn revoked_inactive_and_unknown_credentials_are_forbidden() {
    let _lock = AUTH_LOCK.lock().await;
    std::env::set_var("S4_DISABLE_AUTH", "0");
    let fixture = Fixture::new().await;
    let (id, access, secret) = fixture.credentials(Role::Writer).await;
    let (fields, _) = signed_fields(&access, &secret, "uploads/denied.txt");
    fixture
        .state
        .iam_storage
        .update_user(&id, None, None, Some(false))
        .await
        .unwrap();
    assert_eq!(
        fixture.send("/bucket", MIME, form(&fields, "file.txt", b"denied")).await.0,
        StatusCode::FORBIDDEN
    );
    fixture
        .state
        .iam_storage
        .update_user(&id, None, None, Some(true))
        .await
        .unwrap();
    fixture.state.iam_storage.delete_s3_credentials(&id).await.unwrap();
    assert_eq!(
        fixture.send("/bucket", MIME, form(&fields, "file.txt", b"denied")).await.0,
        StatusCode::FORBIDDEN
    );
    let (fields, _) = signed_fields("unknown", "test-unknown-secret", "uploads/denied.txt");
    assert_eq!(
        fixture.send("/bucket", MIME, form(&fields, "file.txt", b"denied")).await.0,
        StatusCode::FORBIDDEN
    );
    assert!(fixture
        .state
        .storage
        .read()
        .await
        .head_object("bucket", "uploads/denied.txt")
        .await
        .is_err());
}

#[tokio::test]
async fn unavailable_iam_preserves_environment_fallback() {
    struct Closed;
    impl s4_features::iam::CredentialGate for Closed {
        fn admit(&self) -> Result<(), s4_features::iam::NotServing> {
            Err(s4_features::iam::NotServing::Stale)
        }
    }
    let _lock = AUTH_LOCK.lock().await;
    std::env::set_var("S4_DISABLE_AUTH", "0");
    let mut fixture = Fixture::new().await;
    let (_, access, secret) = fixture.credentials(Role::Writer).await;
    fixture.state.iam_storage = std::sync::Arc::new(
        fixture.state.iam_storage.with_credential_gate(std::sync::Arc::new(Closed)),
    );
    fixture.app = create_router(fixture.state.clone());
    let (fields, _) = signed_fields(&access, &secret, "uploads/denied.txt");
    assert_eq!(
        fixture.send("/bucket", MIME, form(&fields, "file.txt", b"denied")).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    let (fields, _) = signed_fields("owner", "test-owner-secret", "uploads/file.txt");
    assert_eq!(
        fixture.send("/bucket", MIME, form(&fields, "file.txt", b"signed")).await.0,
        StatusCode::NO_CONTENT
    );
}

#[tokio::test]
async fn poisoned_index_authenticates_forms_before_refusing_writes() {
    let _lock = AUTH_LOCK.lock().await;
    std::env::set_var("S4_DISABLE_AUTH", "0");
    let fixture = Fixture::new().await;
    fixture.state.index_write_state.mark_poisoned();
    let unsigned = form(
        &[("key".into(), "anonymous.txt".into())],
        "file.txt",
        b"denied",
    );
    assert_eq!(
        fixture.send("/bucket", MIME, unsigned).await.0,
        StatusCode::FORBIDDEN
    );
    let (fields, _) = signed_fields("owner", "test-owner-secret", "uploads/file.txt");
    assert_eq!(
        fixture.send("/bucket", MIME, form(&fields, "file.txt", b"signed")).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    fixture.unchanged().await;
}

#[tokio::test]
async fn explicitly_disabled_auth_keeps_anonymous_browser_uploads() {
    let _lock = AUTH_LOCK.lock().await;
    std::env::set_var("S4_DISABLE_AUTH", "1");
    let fixture = Fixture::new().await;
    let fields = [("key".into(), "anonymous.txt".into())];
    assert_eq!(
        fixture.send("/bucket", MIME, form(&fields, "file.txt", b"anonymous")).await.0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        fixture
            .state
            .storage
            .read()
            .await
            .get_object("bucket", "anonymous.txt")
            .await
            .unwrap()
            .0,
        b"anonymous"
    );
    std::env::set_var("S4_DISABLE_AUTH", "0");
}

#[tokio::test]
async fn signed_select_delete_and_multipart_work_while_unsigned_completion_is_forbidden() {
    let _lock = AUTH_LOCK.lock().await;
    std::env::set_var("S4_DISABLE_AUTH", "0");
    let fixture = Fixture::new().await;
    let select = b"<SelectObjectContentRequest><Expression>SELECT * FROM s3object</Expression><ExpressionType>SQL</ExpressionType><InputSerialization><CSV><FileHeaderInfo>USE</FileHeaderInfo></CSV></InputSerialization><OutputSerialization><CSV/></OutputSerialization></SelectObjectContentRequest>";
    let (status, body) = fixture
        .request(
            "POST",
            "/bucket/original.csv?select&select-type=2",
            MIME,
            select.to_vec(),
            true,
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.windows(b"private-marker".len()).any(|part| part == b"private-marker"));
    let (status, body) = fixture
        .request("POST", "/bucket/completed.txt?uploads", MIME, vec![], true)
        .await;
    assert_eq!(status, StatusCode::OK);
    let xml = String::from_utf8(body).unwrap();
    let upload_id = xml.split("<UploadId>").nth(1).unwrap().split("</UploadId>").next().unwrap();
    let part = b"multipart-bytes";
    assert_eq!(
        fixture
            .request(
                "PUT",
                &format!("/bucket/completed.txt?partNumber=1&uploadId={upload_id}"),
                "text/plain",
                part.to_vec(),
                true
            )
            .await
            .0,
        StatusCode::OK
    );
    let complete = format!("<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>\"{:x}\"</ETag></Part></CompleteMultipartUpload>", md5::compute(part));
    let path = format!("/bucket/completed.txt?uploadId={upload_id}");
    assert_eq!(
        fixture.send(&path, MIME, complete.as_bytes().to_vec()).await.0,
        StatusCode::FORBIDDEN
    );
    {
        let storage = fixture.state.storage.read().await;
        assert_eq!(
            storage.list_multipart_sessions_after(None, 100).unwrap().len(),
            1
        );
        assert_eq!(storage.list_multipart_parts(upload_id).unwrap().len(), 1);
        assert!(storage.head_object("bucket", "completed.txt").await.is_err());
    }
    assert_eq!(
        fixture.request("POST", &path, MIME, complete.into_bytes(), true).await.0,
        StatusCode::OK
    );
    assert_eq!(
        fixture
            .state
            .storage
            .read()
            .await
            .get_object("bucket", "completed.txt")
            .await
            .unwrap()
            .0,
        part
    );
    let delete = b"<Delete><Object><Key>completed.txt</Key></Object></Delete>";
    assert_eq!(
        fixture.request("POST", "/bucket?delete", MIME, delete.to_vec(), true).await.0,
        StatusCode::OK
    );
    assert!(fixture
        .state
        .storage
        .read()
        .await
        .head_object("bucket", "completed.txt")
        .await
        .is_err());
    fixture.unchanged().await;
}

#[tokio::test]
async fn rejected_browser_overwrite_preserves_every_version() {
    let _lock = AUTH_LOCK.lock().await;
    std::env::set_var("S4_DISABLE_AUTH", "0");
    let fixture = Fixture::new().await;
    let versioning = b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>";
    assert_eq!(
        fixture
            .request(
                "PUT",
                "/bucket?versioning",
                "application/xml",
                versioning.to_vec(),
                true
            )
            .await
            .0,
        StatusCode::OK
    );
    assert_eq!(
        fixture
            .request(
                "PUT",
                "/bucket/original.csv",
                "text/csv",
                ORIGINAL.to_vec(),
                true
            )
            .await
            .0,
        StatusCode::OK
    );
    let before = fixture
        .state
        .storage
        .read()
        .await
        .list_object_versions("bucket", "original.csv", None, None, 100)
        .await
        .unwrap();
    assert_eq!(
        fixture
            .send(
                "/bucket",
                MIME,
                form(
                    &[("key".into(), "original.csv".into())],
                    "file.txt",
                    b"denied"
                )
            )
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    let after = fixture
        .state
        .storage
        .read()
        .await
        .list_object_versions("bucket", "original.csv", None, None, 100)
        .await
        .unwrap();
    assert_eq!(format!("{before:?}"), format!("{after:?}"));
    fixture.unchanged().await;
}

#[tokio::test]
async fn signed_browser_upload_respects_the_server_body_limit() {
    let _lock = AUTH_LOCK.lock().await;
    std::env::set_var("S4_DISABLE_AUTH", "0");
    let mut fixture = Fixture::new().await;
    fixture.state.max_upload_size = 2048;
    fixture.app = create_router(fixture.state.clone());
    let (fields, mut policy) = signed_fields("owner", "test-owner-secret", "uploads/large.txt");
    policy["conditions"][5] = json!(["content-length-range", 0, 8192]);
    let fields = resign(fields, &policy, "test-owner-secret");
    assert_eq!(
        fixture
            .send(
                "/bucket",
                MIME,
                form(&fields, "file.txt", &vec![b'x'; 4096])
            )
            .await
            .0,
        StatusCode::PAYLOAD_TOO_LARGE
    );
    assert!(fixture
        .state
        .storage
        .read()
        .await
        .head_object("bucket", "uploads/large.txt")
        .await
        .is_err());
}
