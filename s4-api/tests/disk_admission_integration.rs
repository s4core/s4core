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

//! Real single-node engine and HTTP routes with a controlled capacity source.
use axum::{
    body::{Body, Bytes},
    http::{HeaderMap, Request, StatusCode},
};
use s4_api::{create_router, AppState};
use s4_core::storage::{
    capacity::{CapacityError, CapacitySource, DiskCapacity},
    disk_guard::{DiskGuard, DiskGuardConfig, DiskSpaceState},
    BitcaskStorageEngine,
};
use std::{
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        Arc, Once,
    },
    time::Duration,
};
use tokio_stream::{self as stream, StreamExt};
use tower::ServiceExt;
const MIB: u64 = 1024 * 1024;
const RESERVE: u64 = 8 * MIB;
static INIT: Once = Once::new();
struct Source(AtomicU64);
impl CapacitySource for Source {
    fn measure(&self) -> Result<DiskCapacity, CapacityError> {
        Ok(DiskCapacity {
            total_bytes: 64 * MIB,
            available_bytes: self.0.load(Ordering::SeqCst),
        })
    }
}
struct Fixture {
    state: AppState,
    app: axum::Router,
    guard: Arc<DiskGuard>,
    source: Arc<Source>,
    dir: tempfile::TempDir,
}
impl Fixture {
    async fn new() -> Self {
        Self::with_limit(64 * MIB).await
    }
    async fn with_limit(limit: u64) -> Self {
        INIT.call_once(|| std::env::set_var("S4_DISABLE_AUTH", "1"));
        let dir = tempfile::tempdir().unwrap();
        let source = Arc::new(Source(AtomicU64::new(48 * MIB)));
        let guard = Arc::new(
            DiskGuard::new(
                DiskGuardConfig::new(0.70, 0.0, RESERVE, Duration::from_secs(1)).unwrap(),
                source.clone(),
            )
            .unwrap(),
        );
        guard.refresh().await.unwrap();
        let engine = BitcaskStorageEngine::new(
            dir.path().join("volumes"),
            dir.path().join("metadata"),
            16 * MIB,
            4096,
            true,
        )
        .await
        .unwrap()
        .with_write_admission(guard.clone());
        let state = AppState::with_max_upload_size(
            engine,
            "test-key".into(),
            "test-secret".into(),
            limit as usize,
            dir.path(),
        )
        .await;
        let app = create_router(state.clone());
        let fixture = Self {
            state,
            app,
            guard,
            source,
            dir,
        };
        assert_eq!(
            fixture.send("PUT", "/bucket", &[], Body::empty()).await.0,
            StatusCode::OK
        );
        fixture
    }
    async fn send(
        &self,
        method: &str,
        path: &str,
        headers: &[(&str, String)],
        body: Body,
    ) -> (StatusCode, HeaderMap, Bytes) {
        let mut request = Request::builder().method(method).uri(path);
        for (name, value) in headers {
            request = request.header(*name, value);
        }
        let response = self.app.clone().oneshot(request.body(body).unwrap()).await.unwrap();
        let (parts, body) = response.into_parts();
        (
            parts.status,
            parts.headers,
            axum::body::to_bytes(body, usize::MAX).await.unwrap(),
        )
    }
    async fn free(&self, free: u64) {
        self.source.0.store(free, Ordering::SeqCst);
        self.guard.refresh().await.unwrap();
    }
    async fn full(&self) {
        self.free(2 * MIB).await;
        assert_eq!(self.guard.snapshot().state, DiskSpaceState::Full);
    }
    async fn put(&self, key: &str, body: &[u8]) -> HeaderMap {
        let response = self
            .send(
                "PUT",
                &format!("/bucket/{key}"),
                &[],
                Body::from(body.to_vec()),
            )
            .await;
        assert_eq!(
            response.0,
            StatusCode::OK,
            "{}",
            String::from_utf8_lossy(&response.2)
        );
        response.1
    }
    async fn upload(&self, key: &str) -> String {
        let (status, _, body) = self
            .send(
                "POST",
                &format!("/bucket/{key}?uploads"),
                &[],
                Body::empty(),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
        let body = String::from_utf8(body.to_vec()).unwrap();
        body.split("<UploadId>")
            .nth(1)
            .unwrap()
            .split("</UploadId>")
            .next()
            .unwrap()
            .into()
    }
    async fn part(&self, key: &str, id: &str, number: u32, data: &[u8]) -> String {
        let (status, headers, body) = self
            .send(
                "PUT",
                &format!("/bucket/{key}?uploadId={id}&partNumber={number}"),
                &[("content-length", data.len().to_string())],
                Body::from(data.to_vec()),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
        headers["etag"].to_str().unwrap().trim_matches('"').into()
    }
    async fn complete(
        &self,
        key: &str,
        id: &str,
        parts: &[(u32, String)],
    ) -> (StatusCode, HeaderMap, Bytes) {
        let mut xml = String::from("<CompleteMultipartUpload>");
        for (n, etag) in parts {
            xml.push_str(&format!(
                "<Part><PartNumber>{n}</PartNumber><ETag>\"{etag}\"</ETag></Part>"
            ));
        }
        xml.push_str("</CompleteMultipartUpload>");
        self.send(
            "POST",
            &format!("/bucket/{key}?uploadId={id}"),
            &[],
            Body::from(xml),
        )
        .await
    }
    fn volume_bytes(&self) -> u64 {
        std::fs::read_dir(self.dir.path().join("volumes"))
            .unwrap()
            .map(|entry| entry.unwrap())
            .filter(|entry| entry.file_name().to_string_lossy().ends_with(".dat"))
            .map(|entry| entry.metadata().unwrap().len())
            .sum()
    }
}
fn refused(response: &(StatusCode, HeaderMap, Bytes)) {
    assert_eq!(
        response.0,
        StatusCode::INSUFFICIENT_STORAGE,
        "{}",
        String::from_utf8_lossy(&response.2)
    );
    assert!(String::from_utf8_lossy(&response.2).contains("<Code>InsufficientStorage</Code>"));
}

#[tokio::test]
async fn put_copy_empty_body_and_dedup_refusals_are_real_507_and_counted_once() {
    let recorder = s4_api::prometheus::builder().unwrap().build_recorder();
    let _metrics = metrics::set_default_local_recorder(&recorder);
    let f = Fixture::new().await;
    f.put("old", b"confirmed").await;
    f.full().await;
    let before = f.volume_bytes();
    for (key, data) in [
        ("old", b"overwrite".as_slice()),
        ("duplicate", b"confirmed".as_slice()),
        ("empty", b"".as_slice()),
    ] {
        refused(
            &f.send(
                "PUT",
                &format!("/bucket/{key}"),
                &[],
                Body::from(data.to_vec()),
            )
            .await,
        );
    }
    refused(
        &f.send(
            "PUT",
            "/bucket/copy",
            &[("x-amz-copy-source", "/bucket/old".into())],
            Body::empty(),
        )
        .await,
    );
    assert_eq!(f.volume_bytes(), before);
    assert_eq!(
        f.send("GET", "/bucket/old", &[], Body::empty()).await.2.as_ref(),
        b"confirmed"
    );
    assert_eq!(
        f.send("HEAD", "/bucket/duplicate", &[], Body::empty()).await.0,
        StatusCode::NOT_FOUND
    );
    let metrics = recorder.handle().render();
    assert!(
        metrics.contains("s4_disk_write_refused_total{path=\"client\"} 4"),
        "{metrics}"
    );
}

#[tokio::test]
async fn versioned_overwrite_and_retention_refusal_preserve_the_original_version() {
    let f = Fixture::new().await;
    let xml = "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>";
    assert_eq!(
        f.send("PUT", "/bucket?versioning", &[], Body::from(xml)).await.0,
        StatusCode::OK
    );
    let headers = f.put("versioned", b"confirmed").await;
    let version = headers["x-amz-version-id"].to_str().unwrap().to_string();
    f.full().await;
    refused(
        &f.send(
            "PUT",
            "/bucket/versioned",
            &[
                ("x-amz-object-lock-mode", "COMPLIANCE".into()),
                (
                    "x-amz-object-lock-retain-until-date",
                    "2030-01-01T00:00:00Z".into(),
                ),
            ],
            Body::from("refused"),
        )
        .await,
    );
    assert_eq!(
        f.send(
            "GET",
            &format!("/bucket/versioned?versionId={version}"),
            &[],
            Body::empty()
        )
        .await
        .2
        .as_ref(),
        b"confirmed"
    );
    let (_, _, versions) = f.send("GET", "/bucket?versions", &[], Body::empty()).await;
    assert_eq!(
        String::from_utf8_lossy(&versions).matches("<Version>").count(),
        1
    );
}

#[tokio::test]
async fn a_known_part_is_refused_before_reading_and_keeps_the_previous_part() {
    let f = Fixture::new().await;
    let id = f.upload("multipart").await;
    let etag = f.part("multipart", &id, 1, b"confirmed").await;
    f.full().await;
    let calls = Arc::new(AtomicUsize::new(0));
    let reader_calls = calls.clone();
    let stream = stream::iter(std::iter::from_fn(move || {
        reader_calls.fetch_add(1, Ordering::SeqCst);
        Some(Ok::<_, std::io::Error>(Bytes::from_static(b"data")))
    }));
    let before = f.volume_bytes();
    refused(
        &f.send(
            "PUT",
            &format!("/bucket/multipart?uploadId={id}&partNumber=1"),
            &[("content-length", "4".into())],
            Body::from_stream(stream),
        )
        .await,
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(f.volume_bytes(), before);
    let storage = f.state.storage.read().await;
    let parts = storage.list_multipart_parts(&id).unwrap();
    assert_eq!(parts.len(), 1);
    assert_eq!(parts[0].etag_md5_hex, etag);
}

#[tokio::test]
async fn an_unknown_part_is_refused_midstream_without_waiting_for_eof_or_publishing_refs() {
    let f = Fixture::new().await;
    let id = f.upload("multipart").await;
    f.free(RESERVE + 256 * 1024).await;
    let before = f.volume_bytes();
    let stream = stream::iter([
        Ok::<_, std::io::Error>(Bytes::from(vec![1; 128 * 1024])),
        Ok(Bytes::from(vec![2; 256 * 1024])),
    ])
    .chain(stream::pending());
    let response = tokio::time::timeout(
        Duration::from_secs(2),
        f.send(
            "PUT",
            &format!("/bucket/multipart?uploadId={id}&partNumber=1"),
            &[],
            Body::from_stream(stream),
        ),
    )
    .await
    .unwrap();
    refused(&response);
    assert_eq!(f.volume_bytes(), before);
    assert_eq!(f.guard.snapshot().reserved_bytes, 0);
    {
        let storage = f.state.storage.read().await;
        assert!(storage.list_multipart_parts(&id).unwrap().is_empty());
        assert_eq!(
            storage.get_multipart_session(&id).await.unwrap().state,
            s4_core::types::MultipartUploadState::Open
        );
    }
    f.part("multipart", &id, 2, b"next").await;
}

#[tokio::test]
async fn unknown_parts_have_actual_sizes_and_zero_short_excess_and_limit_are_distinct() {
    let f = Fixture::with_limit(1024).await;
    let id = f.upload("multipart").await;
    let path = |n| format!("/bucket/multipart?uploadId={id}&partNumber={n}");
    assert_eq!(
        f.send(
            "PUT",
            &path(1),
            &[],
            Body::from_stream(stream::iter([Ok::<_, std::io::Error>(Bytes::from(
                vec![1; 257]
            ))]))
        )
        .await
        .0,
        StatusCode::OK
    );
    assert_eq!(
        f.state.storage.read().await.list_multipart_parts(&id).unwrap()[0].size,
        257
    );
    assert_eq!(
        f.send(
            "PUT",
            &path(2),
            &[("content-length", "0".into())],
            Body::empty()
        )
        .await
        .0,
        StatusCode::OK
    );
    for (length, body) in [
        (0, b"x".as_slice()),
        (10, b"short".as_slice()),
        (3, b"long".as_slice()),
    ] {
        assert_eq!(
            f.send(
                "PUT",
                &path(3),
                &[("content-length", length.to_string())],
                Body::from(body.to_vec())
            )
            .await
            .0,
            StatusCode::BAD_REQUEST
        );
    }
    let response = f
        .send(
            "PUT",
            &path(4),
            &[],
            Body::from_stream(stream::iter([Ok::<_, std::io::Error>(Bytes::from(
                vec![1; 2048],
            ))])),
        )
        .await;
    assert_eq!(response.0, StatusCode::PAYLOAD_TOO_LARGE);
    assert!(String::from_utf8_lossy(&response.2).contains("EntityTooLarge"));
    assert_eq!(
        f.state.storage.read().await.list_multipart_parts(&id).unwrap().len(),
        2
    );
}

fn chunked(data: &[u8]) -> Vec<u8> {
    let mut encoded = Vec::new();
    for byte in data {
        encoded.extend_from_slice(format!("1;chunk-signature={}\r\n", "0".repeat(64)).as_bytes());
        encoded.push(*byte);
        encoded.extend_from_slice(b"\r\n");
    }
    encoded.extend_from_slice(format!("0;chunk-signature={}\r\n\r\n", "0".repeat(64)).as_bytes());
    encoded
}
#[tokio::test]
async fn aws_chunked_reserves_decoded_bytes_and_keeps_framing_errors_separate() {
    let f = Fixture::with_limit(1024).await;
    let id = f.upload("multipart").await;
    f.free(RESERVE + 4096).await;
    let data = vec![5; 128];
    let encoded = chunked(&data);
    assert!(encoded.len() > 4096);
    let path = format!("/bucket/multipart?uploadId={id}&partNumber=1");
    let headers = vec![
        ("content-encoding", "aws-chunked".into()),
        ("x-amz-decoded-content-length", data.len().to_string()),
        ("content-length", encoded.len().to_string()),
    ];
    let (status, _, body) = f.send("PUT", &path, &headers, Body::from(encoded.clone())).await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    assert_eq!(
        f.state.storage.read().await.list_multipart_parts(&id).unwrap()[0].size,
        128
    );
    let (status, _, body) = f
        .send(
            "PUT",
            &path,
            &[
                ("content-encoding", "aws-chunked".into()),
                ("x-amz-decoded-content-length", "3".into()),
            ],
            Body::from("invalid framing"),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(!String::from_utf8_lossy(&body).contains("InsufficientStorage"));
    f.full().await;
    refused(&f.send("PUT", &path, &headers, Body::from(encoded)).await);
}

#[tokio::test]
async fn complete_refusal_has_http_507_leaves_open_parts_and_can_be_retried() {
    let f = Fixture::new().await;
    let id = f.upload("multipart").await;
    let etag = f.part("multipart", &id, 1, b"confirmed").await;
    f.full().await;
    let before = f.volume_bytes();
    refused(&f.complete("multipart", &id, &[(1, etag.clone())]).await);
    assert_eq!(f.volume_bytes(), before);
    {
        let storage = f.state.storage.read().await;
        assert_eq!(
            storage.get_multipart_session(&id).await.unwrap().state,
            s4_core::types::MultipartUploadState::Open
        );
        assert_eq!(storage.list_multipart_parts(&id).unwrap().len(), 1);
    }
    f.free(48 * MIB).await;
    assert_eq!(
        f.complete("multipart", &id, &[(1, etag)]).await.0,
        StatusCode::OK
    );
    assert_eq!(
        f.send("GET", "/bucket/multipart", &[], Body::empty()).await.2.as_ref(),
        b"confirmed"
    );
}

#[tokio::test]
async fn completion_reserves_manifest_and_metadata_instead_of_all_part_payloads() {
    let f = Fixture::new().await;
    let id = f.upload("multipart").await;
    let a = f.part("multipart", &id, 1, &vec![1; 5 * MIB as usize]).await;
    let b = f.part("multipart", &id, 2, &vec![2; MIB as usize]).await;
    f.free(RESERVE + 16 * 1024).await;
    let before = f.volume_bytes();
    let response = f.complete("multipart", &id, &[(1, a), (2, b)]).await;
    assert_eq!(
        response.0,
        StatusCode::OK,
        "{}",
        String::from_utf8_lossy(&response.2)
    );
    assert!(f.volume_bytes() - before < 16 * 1024);
    assert!(f.guard.snapshot().reserved_bytes < 16 * 1024);
    let response = f.send("GET", "/bucket/multipart", &[], Body::empty()).await;
    assert_eq!(response.0, StatusCode::OK);
    assert_eq!(response.2.len(), 6 * MIB as usize);
    assert_eq!(response.2[0], 1);
    assert_eq!(response.2[5 * MIB as usize], 2);
}

#[tokio::test]
async fn delete_and_abort_can_use_the_reserve_without_crediting_logical_payloads() {
    let f = Fixture::new().await;
    f.put("delete", &vec![1; 1024 * 1024]).await;
    let id = f.upload("multipart").await;
    f.part("multipart", &id, 1, &vec![2; 1024 * 1024]).await;
    f.full().await;
    let before = f.volume_bytes();
    assert_eq!(
        f.send("DELETE", "/bucket/delete", &[], Body::empty()).await.0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        f.send(
            "DELETE",
            &format!("/bucket/multipart?uploadId={id}"),
            &[],
            Body::empty()
        )
        .await
        .0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(f.volume_bytes(), before);
    assert_eq!(f.guard.snapshot().state, DiskSpaceState::Full);
    assert!(f.guard.snapshot().reserved_bytes > 0);
    refused(&f.send("PUT", "/bucket/still-full", &[], Body::from("no credit")).await);
    f.free(48 * MIB).await;
    f.put("recovered", b"physical space was freed").await;
}

#[tokio::test]
async fn exhausted_reclaim_budget_is_not_false_delete_bulk_delete_or_abort_success() {
    let recorder = s4_api::prometheus::builder().unwrap().build_recorder();
    let _metrics = metrics::set_default_local_recorder(&recorder);
    let f = Fixture::new().await;
    f.put("a", b"confirmed a").await;
    f.put("b", b"confirmed b").await;
    let id = f.upload("multipart").await;
    f.part("multipart", &id, 1, b"part").await;
    f.free(0).await;
    refused(&f.send("DELETE", "/bucket/a", &[], Body::empty()).await);
    let response = f
        .send(
            "POST",
            "/bucket?delete",
            &[],
            Body::from(
                "<Delete><Object><Key>a</Key></Object><Object><Key>b</Key></Object></Delete>",
            ),
        )
        .await;
    assert_eq!(response.0, StatusCode::OK);
    let body = String::from_utf8_lossy(&response.2);
    assert_eq!(
        body.matches("<Code>InsufficientStorage</Code>").count(),
        2,
        "{body}"
    );
    assert!(!body.contains("<Deleted>"));
    refused(
        &f.send(
            "DELETE",
            &format!("/bucket/multipart?uploadId={id}"),
            &[],
            Body::empty(),
        )
        .await,
    );
    assert_eq!(
        f.send("GET", "/bucket/a", &[], Body::empty()).await.2.as_ref(),
        b"confirmed a"
    );
    assert_eq!(
        f.state.storage.read().await.list_multipart_parts(&id).unwrap().len(),
        1
    );
    let text = recorder.handle().render();
    assert!(
        text.contains("s4_disk_write_refused_total{path=\"client\"} 4"),
        "{text}"
    );
}

#[tokio::test]
async fn copy_part_and_browser_post_are_also_space_checked() {
    let f = Fixture::new().await;
    f.put("source", b"confirmed").await;
    let id = f.upload("multipart").await;
    f.full().await;
    refused(
        &f.send(
            "PUT",
            &format!("/bucket/multipart?uploadId={id}&partNumber=1"),
            &[("x-amz-copy-source", "/bucket/source".into())],
            Body::empty(),
        )
        .await,
    );
    let form="--boundary\r\nContent-Disposition: form-data; name=\"key\"\r\n\r\nposted\r\n--boundary\r\nContent-Disposition: form-data; name=\"file\"; filename=\"x.txt\"\r\nContent-Type: text/plain\r\n\r\nconfirmed\r\n--boundary--\r\n";
    refused(
        &f.send(
            "POST",
            "/bucket",
            &[(
                "content-type",
                "multipart/form-data; boundary=boundary".into(),
            )],
            Body::from(form),
        )
        .await,
    );
}

#[tokio::test]
async fn cancelling_an_unknown_part_does_not_strand_its_budget_ahead_of_the_next_write() {
    let f = Fixture::new().await;
    let id = f.upload("multipart").await;
    f.free(RESERVE + 256 * 1024).await;
    let entered = Arc::new(tokio::sync::Notify::new());
    struct StalledBody {
        first: bool,
        entered: Arc<tokio::sync::Notify>,
    }
    impl tokio_stream::Stream for StalledBody {
        type Item = Result<Bytes, std::io::Error>;
        fn poll_next(
            mut self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Self::Item>> {
            if self.first {
                self.first = false;
                std::task::Poll::Ready(Some(Ok(Bytes::from(vec![1; 128 * 1024]))))
            } else {
                self.entered.notify_one();
                std::task::Poll::Pending
            }
        }
    }
    let body = StalledBody {
        first: true,
        entered: entered.clone(),
    };
    let app = f.app.clone();
    let path = format!("/bucket/multipart?uploadId={id}&partNumber=1");
    let request = tokio::spawn(async move {
        app.oneshot(
            Request::builder()
                .method("PUT")
                .uri(path)
                .body(Body::from_stream(body))
                .unwrap(),
        )
        .await
    });
    entered.notified().await;
    request.abort();
    assert!(request.await.unwrap_err().is_cancelled());
    f.guard.refresh().await.unwrap();
    assert!(f.guard.snapshot().reserved_bytes >= 128 * 1024);
    let data = vec![2; 200 * 1024];
    let etag = f.part("multipart", &id, 2, &data).await;
    assert_eq!(
        f.state.storage.read().await.list_multipart_parts(&id).unwrap().len(),
        1
    );
    assert_eq!(
        f.complete("multipart", &id, &[(2, etag)]).await.0,
        StatusCode::OK
    );
    assert_eq!(
        f.send("GET", "/bucket/multipart", &[], Body::empty()).await.2.as_ref(),
        data
    );
}

#[tokio::test]
async fn a_versioned_delete_marker_uses_reclaim_and_does_not_erase_the_confirmed_version() {
    let f = Fixture::new().await;
    assert_eq!(
        f.send(
            "PUT",
            "/bucket?versioning",
            &[],
            Body::from(
                "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"
            )
        )
        .await
        .0,
        StatusCode::OK
    );
    let headers = f.put("versioned", b"confirmed").await;
    let version = headers["x-amz-version-id"].to_str().unwrap().to_string();
    f.full().await;
    let before = f.volume_bytes();
    let (status, headers, body) = f.send("DELETE", "/bucket/versioned", &[], Body::empty()).await;
    assert_eq!(
        status,
        StatusCode::NO_CONTENT,
        "{}",
        String::from_utf8_lossy(&body)
    );
    assert_eq!(headers["x-amz-delete-marker"], "true");
    assert!(f.volume_bytes() > before);
    assert_eq!(f.guard.snapshot().state, DiskSpaceState::Full);
    assert_eq!(
        f.send("GET", "/bucket/versioned", &[], Body::empty()).await.0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        f.send(
            "GET",
            &format!("/bucket/versioned?versionId={version}"),
            &[],
            Body::empty()
        )
        .await
        .2
        .as_ref(),
        b"confirmed"
    );
}

#[tokio::test]
async fn completion_budgets_cleanup_of_unselected_parts_before_writing_its_manifest() {
    let f = Fixture::new().await;
    let id = f.upload("multipart").await;
    let selected = f.part("multipart", &id, 1, b"selected").await;
    for number in 2..=200 {
        f.part("multipart", &id, number, &number.to_le_bytes()).await;
    }
    f.free(RESERVE + 8192).await;
    let before = f.volume_bytes();
    refused(&f.complete("multipart", &id, &[(1, selected)]).await);
    assert_eq!(f.volume_bytes(), before);
    let storage = f.state.storage.read().await;
    assert_eq!(storage.list_multipart_parts(&id).unwrap().len(), 200);
    assert_eq!(
        storage.get_multipart_session(&id).await.unwrap().state,
        s4_core::types::MultipartUploadState::Open
    );
}
