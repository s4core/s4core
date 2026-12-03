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

//! SigV4 browser POST policies. A valid HMAC authenticates the policy, and
//! every condition must also authorize the actual form before storage access.

use std::collections::{BTreeMap, BTreeSet};

use base64::{engine::general_purpose::STANDARD, Engine};
use chrono::{DateTime, Duration, NaiveDateTime, Utc};
use s4_features::iam::User;
use serde::{de, Deserialize, Deserializer};
use serde_json::Value;

use super::signature_v4::{
    calculate_signature, calculate_signing_key, constant_time_eq, iam_lookup_error,
};
use crate::{s3::errors::S3Error, server::AppState};

/// Form names are normalized once by the multipart handler, with duplicates
/// rejected before insertion. Policy field names use the same normalization.
pub(crate) type FormFields = BTreeMap<String, String>;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PostPolicy {
    expiration: DateTime<Utc>,
    conditions: Vec<Condition>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Condition {
    Exact(UniqueFields),
    Expression(Vec<Value>),
}

struct UniqueFields(FormFields);

impl<'de> Deserialize<'de> for UniqueFields {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> de::Visitor<'de> for Visitor {
            type Value = UniqueFields;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a POST condition with unique string fields")
            }

            fn visit_map<M: de::MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
                let mut fields = FormFields::new();
                while let Some((name, value)) = map.next_entry::<String, String>()? {
                    if fields.insert(name.to_ascii_lowercase(), value).is_some() {
                        return Err(de::Error::custom("duplicate policy field"));
                    }
                }
                if fields.is_empty() {
                    return Err(de::Error::custom("empty policy condition"));
                }
                Ok(UniqueFields(fields))
            }
        }
        deserializer.deserialize_map(Visitor)
    }
}

fn required<'a>(fields: &'a FormFields, name: &str) -> Result<&'a str, S3Error> {
    fields
        .get(name)
        .filter(|value| !value.is_empty())
        .map(String::as_str)
        .ok_or(S3Error::AccessDenied)
}

impl PostPolicy {
    /// Expand browser form variables once, before authentication and policy
    /// comparisons. The handler uses these same values for storage and redirects.
    pub(crate) fn expand_fields(fields: &mut FormFields, filename: &str) {
        let replacement = if filename.is_empty() {
            "file"
        } else {
            filename
        };
        for value in fields.values_mut() {
            if value.contains("${filename}") {
                *value = value.replace("${filename}", replacement);
            }
        }
    }

    /// Verify the signed policy and resolve its active IAM or environment user.
    /// This runs before reading file bytes; conditions run against the final key
    /// and actual file length once the complete, unambiguous form is available.
    pub(crate) async fn authenticate(
        state: &AppState,
        fields: &FormFields,
    ) -> Result<(Self, User), S3Error> {
        if required(fields, "x-amz-algorithm")? != "AWS4-HMAC-SHA256" {
            return Err(S3Error::AccessDenied);
        }
        let encoded = required(fields, "policy")?;
        let signature = required(fields, "x-amz-signature")?;
        let credential = required(fields, "x-amz-credential")?;
        let timestamp = required(fields, "x-amz-date")?;
        let parts: Vec<_> = credential.split('/').collect();
        if parts.len() != 5
            || parts.iter().any(|part| part.is_empty())
            || parts[3] != "s3"
            || parts[4] != "aws4_request"
            || !parts[2].bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        {
            return Err(S3Error::AccessDenied);
        }
        let signed_at = NaiveDateTime::parse_from_str(timestamp, "%Y%m%dT%H%M%SZ")
            .map_err(|_| S3Error::AccessDenied)?
            .and_utc();
        if signed_at.format("%Y%m%dT%H%M%SZ").to_string() != timestamp
            || signed_at.format("%Y%m%d").to_string() != parts[1]
            || signed_at > Utc::now() + Duration::minutes(15)
        {
            return Err(S3Error::AccessDenied);
        }
        let json = STANDARD.decode(encoded).map_err(|_| S3Error::AccessDenied)?;
        let policy: Self = serde_json::from_slice(&json).map_err(|_| S3Error::AccessDenied)?;
        if policy.expiration <= Utc::now() || policy.expiration < signed_at {
            return Err(S3Error::AccessDenied);
        }

        let access_key = parts[0];
        let mut user = match state.iam_storage.get_user_by_access_key_with_secret(access_key).await
        {
            Ok(Some(user)) => user,
            Ok(None)
                if access_key == state.access_key_id && !state.secret_access_key.is_empty() =>
            {
                let mut user = crate::middleware::iam_auth::create_legacy_user(state);
                user.secret_key = Some(state.secret_access_key.clone());
                user
            }
            Err(s4_features::iam::IamError::NotServing(_))
                if access_key == state.access_key_id && !state.secret_access_key.is_empty() =>
            {
                let mut user = crate::middleware::iam_auth::create_legacy_user(state);
                user.secret_key = Some(state.secret_access_key.clone());
                user
            }
            Err(error) => return Err(iam_lookup_error(error)),
            Ok(None) => return Err(S3Error::AccessDenied),
        };
        let secret = user.secret_key.take().ok_or(S3Error::AccessDenied)?;
        let signing_key = calculate_signing_key(&secret, parts[1], parts[2], parts[3]);
        let expected = hex::decode(calculate_signature(&signing_key, encoded))
            .map_err(|_| S3Error::SignatureDoesNotMatch)?;
        let received = hex::decode(signature).map_err(|_| S3Error::SignatureDoesNotMatch)?;
        if received.len() != 32 || !constant_time_eq(&expected, &received) {
            return Err(S3Error::SignatureDoesNotMatch);
        }
        Ok((policy, user))
    }

    /// Evaluate every condition and require a condition for every relevant
    /// submitted field, including the implicit bucket and the expanded key.
    pub(crate) fn validate(
        &self,
        fields: &FormFields,
        bucket: &str,
        key: &str,
        size: u64,
    ) -> Result<(), S3Error> {
        if self.expiration <= Utc::now() {
            return Err(S3Error::AccessDenied);
        }
        if fields.get("bucket").is_some_and(|value| value != bucket) {
            return Err(S3Error::AccessDenied);
        }
        let mut covered = BTreeSet::new();
        for condition in &self.conditions {
            match condition {
                Condition::Exact(UniqueFields(values)) => {
                    for (name, expected) in values {
                        check_match(fields, bucket, key, name, expected, false)?;
                        covered.insert(name.clone());
                    }
                }
                Condition::Expression(values) => {
                    if values.len() != 3 {
                        return Err(S3Error::AccessDenied);
                    }
                    match values[0].as_str() {
                        Some("content-length-range") => {
                            let min = values[1].as_u64().ok_or(S3Error::AccessDenied)?;
                            let max = values[2].as_u64().ok_or(S3Error::AccessDenied)?;
                            if min > max || !(min..=max).contains(&size) {
                                return Err(S3Error::AccessDenied);
                            }
                        }
                        Some(operation @ ("eq" | "starts-with")) => {
                            let name = values[1]
                                .as_str()
                                .and_then(|name| name.strip_prefix('$'))
                                .ok_or(S3Error::AccessDenied)?
                                .to_ascii_lowercase();
                            let expected = values[2].as_str().ok_or(S3Error::AccessDenied)?;
                            check_match(
                                fields,
                                bucket,
                                key,
                                &name,
                                expected,
                                operation == "starts-with",
                            )?;
                            covered.insert(name);
                        }
                        _ => return Err(S3Error::AccessDenied),
                    }
                }
            }
        }
        if !covered.contains("bucket") || !covered.contains("key") {
            return Err(S3Error::AccessDenied);
        }
        for name in fields.keys() {
            if !matches!(name.as_str(), "file" | "policy" | "x-amz-signature")
                && !name.starts_with("x-ignore-")
                && !covered.contains(name)
            {
                return Err(S3Error::AccessDenied);
            }
        }
        Ok(())
    }
}

fn supported_condition_field(name: &str) -> bool {
    matches!(
        name,
        "bucket"
            | "key"
            | "acl"
            | "content-type"
            | "cache-control"
            | "content-disposition"
            | "content-encoding"
            | "expires"
            | "success_action_redirect"
            | "success_action_status"
            | "x-amz-algorithm"
            | "x-amz-credential"
            | "x-amz-date"
    ) || name.strip_prefix("x-amz-meta-").is_some_and(|suffix| !suffix.is_empty())
}

fn check_match(
    fields: &FormFields,
    bucket: &str,
    key: &str,
    name: &str,
    expected: &str,
    starts_with: bool,
) -> Result<(), S3Error> {
    if !supported_condition_field(name) {
        return Err(S3Error::AccessDenied);
    }
    let actual = match name {
        "bucket" => bucket,
        "key" => key,
        _ => fields.get(name).map(String::as_str).ok_or(S3Error::AccessDenied)?,
    };
    // S3 treats a Content-Type prefix condition as a list: every comma-separated
    // type must match. Other fields, including metadata, are literal strings.
    let matches = if starts_with && name == "content-type" {
        actual.split(',').all(|part| part.starts_with(expected))
    } else if starts_with {
        actual.starts_with(expected)
    } else {
        actual == expected
    };
    if matches {
        Ok(())
    } else {
        Err(S3Error::AccessDenied)
    }
}
