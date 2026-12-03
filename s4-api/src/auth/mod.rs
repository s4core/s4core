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

//! Authentication and authorization.

pub mod credentials;
pub mod post_policy;
pub mod signature_v2;
pub mod signature_v4;

pub use credentials::Credentials;
pub use signature_v2::verify_signature_v2;
pub use signature_v4::verify_signature_v4;

/// Authentication state established by the S3 middleware.
#[derive(Clone)]
pub enum RequestAuth {
    /// Authentication was explicitly disabled for this request.
    Disabled,
    /// A request signature identified an active user.
    Authenticated(Box<s4_features::iam::User>),
    /// Only the browser POST handler may complete authentication from the form.
    BrowserPostPending,
}
