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

//! Refuse mutations of a node whose metadata index is poisoned.
//!
//! Such a node could never publish what it is asked to write: it answers
//! `503` with `Retry-After` at once, after authentication and before reading
//! a body, so that a client neither uploads gigabytes for nothing nor takes
//! the refusal for a full disk. Reads keep working.

use crate::s3::errors::S3Error;
use crate::server::AppState;
use axum::{
    extract::{Request, State},
    http::Method,
    middleware::Next,
    response::{IntoResponse, Response},
};

/// Whether a request changes stored state. `POST ?select` (S3 Select) and
/// `POST ?sql` (bucket SQL) only read.
pub fn is_mutation(method: &Method, query: Option<&str>) -> bool {
    match *method {
        Method::PUT | Method::DELETE | Method::PATCH => true,
        Method::POST => {
            let names: Vec<_> = query
                .unwrap_or("")
                .split('&')
                .filter_map(|pair| pair.split('=').next())
                .collect();
            // Multipart selectors take precedence over Select in the router.
            if names.iter().any(|name| matches!(*name, "uploads" | "uploadId")) {
                return true;
            }
            !names.iter().any(|name| matches!(*name, "select" | "select-type" | "sql"))
        }
        _ => false,
    }
}

/// Follow the S3 router's selector precedence, including decoded parameter
/// names. An unrelated read selector cannot exempt a mutation on another route.
fn is_s3_mutation(request: &Request) -> bool {
    if request.method() != Method::POST {
        return is_mutation(request.method(), None);
    }
    let Ok(axum::extract::Query(parameters)) = axum::extract::Query::<
        std::collections::HashMap<String, String>,
    >::try_from_uri(request.uri()) else {
        return true;
    };
    if request.uri().path().trim_start_matches('/').contains('/') {
        parameters.contains_key("uploads")
            || parameters.contains_key("uploadId")
            || !(parameters.contains_key("select") || parameters.contains_key("select-type"))
    } else {
        !parameters.contains_key("sql")
    }
}

/// `503` with `Retry-After` for every mutation of a poisoned index.
pub async fn refuse_writes_of_a_poisoned_index(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Response {
    // A browser form authenticates from its policy before applying the same
    // refusal in its handler. Missing credentials must still answer 403.
    let pending_form = matches!(
        request.extensions().get::<crate::auth::RequestAuth>(),
        Some(crate::auth::RequestAuth::BrowserPostPending)
    );
    if state.index_write_state.is_poisoned() && is_s3_mutation(&request) && !pending_form {
        return S3Error::ServiceUnavailable(s4_core::StorageError::IndexPoisoned.to_string())
            .into_response();
    }
    next.run(request).await
}

/// The admin API's form of the same refusal: its JSON error, `503` with
/// `Retry-After`.
pub async fn refuse_admin_writes_of_a_poisoned_index(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Response {
    if state.index_write_state.is_poisoned() && is_mutation(request.method(), None) {
        return crate::handlers::admin::AdminError::from_storage(
            s4_core::StorageError::IndexPoisoned,
        )
        .into_response();
    }
    next.run(request).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn s3_selectors_follow_the_actual_route_including_encoded_names() {
        for (uri, mutation) in [
            ("/bucket?delete&select", true),
            ("/bucket?sql&delete", false),
            ("/bucket/object?uploadId=x&select", true),
            ("/bucket/object?uploads&sql", true),
            ("/bucket/object?select", false),
            ("/bucket/object?%73elect", false),
            ("/bucket?%73ql", false),
        ] {
            let request = Request::builder()
                .method("POST")
                .uri(uri)
                .body(axum::body::Body::empty())
                .unwrap();
            assert_eq!(is_s3_mutation(&request), mutation, "{uri}");
        }
    }

    #[test]
    fn reads_and_queries_are_not_mutations() {
        for (method, query, mutation) in [
            (Method::GET, None, false),
            (Method::HEAD, None, false),
            (Method::PUT, None, true),
            (Method::PUT, Some("partNumber=1&uploadId=x"), true),
            (Method::DELETE, None, true),
            (Method::POST, Some("delete"), true),
            (Method::POST, Some("uploads"), true),
            (Method::POST, Some("uploadId=x"), true),
            (Method::POST, Some("uploads&select"), true),
            (Method::POST, Some("uploadId=x&select"), true),
            (Method::POST, None, true),
            (Method::POST, Some("select&select-type=2"), false),
            (Method::POST, Some("sql"), false),
            (Method::POST, Some("selection=1"), true),
        ] {
            assert_eq!(is_mutation(&method, query), mutation, "{method} {query:?}");
        }
    }
}
