#![allow(clippy::too_many_lines, clippy::items_after_statements)]
use crate::{
    DeltaStream, ModelDescriptor, ModelRequest, ProviderAdapter, ProviderError, ProviderInfo,
    Resolver, Selection, StreamDelta, Streamer,
};
use async_trait::async_trait;
use reqwest::{
    Client, Response,
    header::{HeaderMap, HeaderName, HeaderValue},
};
use serde_json::Value;
use std::{collections::HashMap, sync::Arc};
use tracing::Instrument;

mod binding;
#[cfg(feature = "custom-http")]
mod client;
#[cfg(feature = "custom-http")]
mod custom;
mod errors;
pub(crate) mod outbound;
mod streaming;
#[cfg(feature = "custom-http")]
pub use client::{HttpClientConfig, HttpProxyConfig};
#[cfg(feature = "custom-http")]
pub use custom::{
    AuthScheme, ChatTokenField, CredentialSource, CustomHttpAdapter, RequestHeaderHook,
    ResponseObserver,
};
#[cfg(feature = "custom-http")]
pub use errors::ErrorClassifier;
use errors::{
    auth, credentials_from_headers, invalid, rejected_response, response_error,
    transport_from_reqwest,
};

const CRABBER_USER_AGENT: &str = "crabber/0.1";
/// Sent on every Messages request and on the Anthropic model catalog.
const ANTHROPIC_VERSION: &str = "2023-06-01";

fn user_agent_product_is_valid(product: &str) -> bool {
    fn part_is_valid(part: &str) -> bool {
        (1..=64).contains(&part.len())
            && part
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&byte))
    }
    let mut parts = product.split('/');
    let name = parts.next().unwrap_or_default();
    part_is_valid(name)
        && !name.eq_ignore_ascii_case("crabber")
        && parts.next().is_none_or(part_is_valid)
        && parts.next().is_none()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
/// Wire protocol implemented by an HTTP adapter.
pub enum Protocol {
    Responses,
    Messages,
    ChatCompletions,
}
impl Protocol {
    fn as_str(self) -> &'static str {
        match self {
            Self::Responses => "responses",
            Self::Messages => "messages",
            Self::ChatCompletions => "chat_completions",
        }
    }
    fn path(self) -> &'static str {
        match self {
            Self::Responses => "/responses",
            Self::Messages => "/messages",
            Self::ChatCompletions => "/chat/completions",
        }
    }
}

/// Media reference interpretation supported by a protocol implementation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediaInputSource {
    Data,
    Url,
    OpaqueFile,
}

/// A representation supported at specific message or tool-result placements.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HttpMediaSupport {
    pub kind: crabber_core::MediaKind,
    pub source: MediaInputSource,
    pub mime_types: &'static [&'static str],
    pub message_roles: &'static [crabber_core::Role],
    pub tool_results: bool,
}

/// Inspectable outbound support; unsupported representations fail before I/O.
/// This describes encoding support, not role/artifact authorization.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HttpInputSupport {
    pub roles: &'static [crabber_core::Role],
    pub media: &'static [HttpMediaSupport],
    pub context_data: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CredentialPlacement {
    #[cfg_attr(
        not(any(
            feature = "custom-http",
            feature = "openai",
            feature = "codex",
            feature = "opencode-go"
        )),
        allow(dead_code)
    )]
    Bearer,
    #[cfg_attr(
        not(any(
            feature = "custom-http",
            feature = "anthropic",
            feature = "opencode-go"
        )),
        allow(dead_code)
    )]
    XApiKey,
    #[cfg(feature = "opencode-go")]
    ProtocolDefault,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum AdapterKind {
    #[cfg(feature = "anthropic")]
    Anthropic,
    #[cfg(feature = "openai")]
    OpenAi,
    #[cfg(feature = "codex")]
    Codex(crabber_auth::CredentialProfile),
    #[cfg(feature = "opencode-go")]
    OpenCode,
    #[cfg(feature = "custom-http")]
    Custom,
}

/// A built-in adapter's model catalog request; custom adapters have none.
struct CatalogRequest {
    request: reqwest::RequestBuilder,
    /// Credential forms redacted from a failed response.
    credentials: Vec<String>,
    /// Entry field reporting the input context limit, if the catalog has one.
    limit_field: Option<&'static str>,
}

#[derive(Clone)]
/// HTTP implementation of Crabber's public provider contracts.
pub struct HttpAdapter {
    id: String,
    base_url: String,
    protocol: Protocol,
    responses_parallel_tool_calls: bool,
    kind: AdapterKind,
    credential_placement: CredentialPlacement,
    #[allow(dead_code)]
    chat_token_mode: crate::chat::TokenMode,
    key_env: Option<&'static str>,
    key_override: Option<String>,
    client: Client,
    user_agent: HeaderValue,
    #[cfg(feature = "codex")]
    tokens: Option<Arc<crabber_auth::TokenManager>>,
    #[cfg(feature = "custom-http")]
    credential_source: Option<Arc<dyn CredentialSource>>,
    #[cfg(feature = "custom-http")]
    static_headers: HeaderMap,
    #[cfg(feature = "custom-http")]
    request_header_hook: Option<Arc<dyn RequestHeaderHook>>,
    #[cfg(feature = "custom-http")]
    response_observer: Option<Arc<dyn ResponseObserver>>,
    #[cfg(feature = "custom-http")]
    error_classifier: Option<Arc<dyn ErrorClassifier>>,
}

impl HttpAdapter {
    /// Inspect strict encoding support without credentials or network access.
    #[must_use]
    pub fn input_support(&self) -> HttpInputSupport {
        use crabber_core::Role;
        HttpInputSupport {
            roles: if self.protocol == Protocol::ChatCompletions {
                &[Role::System, Role::User, Role::Assistant, Role::Tool]
            } else {
                &[Role::User, Role::Assistant, Role::Tool]
            },
            media: outbound::media_support(self.protocol),
            context_data: true,
        }
    }

    fn new(
        id: impl Into<String>,
        base_url: impl Into<String>,
        protocol: Protocol,
        kind: AdapterKind,
        key_env: Option<&'static str>,
        credential_placement: CredentialPlacement,
    ) -> Self {
        Self {
            id: id.into(),
            base_url: base_url.into(),
            protocol,
            responses_parallel_tool_calls: false,
            kind,
            credential_placement,
            chat_token_mode: crate::chat::TokenMode::MaxTokens,
            key_env,
            key_override: None,
            user_agent: HeaderValue::from_static(CRABBER_USER_AGENT),
            client: Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .expect("default HTTP client configuration must be valid"),
            #[cfg(feature = "codex")]
            tokens: None,
            #[cfg(feature = "custom-http")]
            credential_source: None,
            #[cfg(feature = "custom-http")]
            static_headers: HeaderMap::new(),
            #[cfg(feature = "custom-http")]
            request_header_hook: None,
            #[cfg(feature = "custom-http")]
            response_observer: None,
            #[cfg(feature = "custom-http")]
            error_classifier: None,
        }
    }
    #[cfg(feature = "anthropic")]
    #[must_use]
    pub fn anthropic() -> Self {
        Self::new(
            "anthropic",
            "https://api.anthropic.com/v1",
            Protocol::Messages,
            AdapterKind::Anthropic,
            Some("ANTHROPIC_API_KEY"),
            CredentialPlacement::XApiKey,
        )
    }
    #[cfg(feature = "openai")]
    #[must_use]
    pub fn openai() -> Self {
        Self::new(
            "openai",
            "https://api.openai.com/v1",
            Protocol::Responses,
            AdapterKind::OpenAi,
            Some("OPENAI_API_KEY"),
            CredentialPlacement::Bearer,
        )
    }
    #[cfg(feature = "opencode-go")]
    #[must_use]
    pub fn opencode_go(protocol: Protocol) -> Self {
        Self::new(
            "opencode-go",
            "https://opencode.ai/zen/go/v1",
            protocol,
            AdapterKind::OpenCode,
            Some("OPENCODE_GO_API_KEY"),
            CredentialPlacement::ProtocolDefault,
        )
    }
    #[cfg(feature = "codex")]
    pub fn codex(store: Arc<dyn crabber_auth::CredentialStore>) -> Self {
        Self::codex_with_profile(store, crabber_auth::CredentialProfile::Siwc)
    }
    #[cfg(feature = "codex")]
    #[must_use]
    pub fn codex_cli(store: Arc<dyn crabber_auth::CredentialStore>) -> Self {
        Self::codex_with_profile(store, crabber_auth::CredentialProfile::CodexCli)
    }
    #[cfg(feature = "codex")]
    fn codex_with_profile(
        store: Arc<dyn crabber_auth::CredentialStore>,
        profile: crabber_auth::CredentialProfile,
    ) -> Self {
        let mut adapter = Self::new(
            "codex",
            profile.inference_base_url(),
            Protocol::Responses,
            AdapterKind::Codex(profile),
            None,
            CredentialPlacement::Bearer,
        );
        adapter.tokens = Some(Arc::new(
            crabber_auth::TokenManager::new(store).with_profile(profile),
        ));
        adapter
    }
    #[cfg(feature = "custom-http")]
    #[must_use]
    /// Creates a host-configured adapter without fetching credentials or
    /// contacting the network.
    ///
    /// Custom adapters return an empty model catalog and do not mint gateway
    /// tokens; discovery and token minting remain host-owned.
    pub fn custom(
        id: impl Into<String>,
        base_url: impl Into<String>,
        protocol: Protocol,
    ) -> CustomHttpAdapter {
        CustomHttpAdapter {
            inner: Self::new(
                id,
                base_url,
                protocol,
                AdapterKind::Custom,
                None,
                CredentialPlacement::Bearer,
            ),
        }
    }
    /// Override the base URL for a compatible proxy or local fixture server.
    #[must_use]
    pub fn with_base_url(mut self, url: impl Into<String>) -> Self {
        self.base_url = url.into();
        self
    }
    /// Allows the Responses model to request multiple tool calls in one response.
    /// Defaults to false. This setting has no effect on Messages or Chat
    /// Completions adapters and does not change how the runtime executes tools.
    #[must_use]
    pub fn with_responses_parallel_tool_calls(mut self, enabled: bool) -> Self {
        self.responses_parallel_tool_calls = enabled;
        self
    }
    #[must_use]
    pub fn with_api_key(mut self, key: impl Into<String>) -> Self {
        self.key_override = Some(key.into());
        #[cfg(feature = "custom-http")]
        {
            self.credential_source = None;
        }
        self
    }
    /// Prepends one host product (`name` or `name/version`) to `crabber/0.1`.
    /// Each part must contain 1–64 ASCII HTTP token bytes. Replaces any earlier
    /// host product; the product name `crabber` is reserved (case insensitive).
    /// # Errors
    /// Returns a sanitized invalid-provider error when the product is invalid.
    pub fn try_with_user_agent_product(
        mut self,
        product: impl AsRef<str>,
    ) -> Result<Self, ProviderError> {
        let product = product.as_ref();
        if !user_agent_product_is_valid(product) {
            return Err(invalid());
        }
        self.user_agent = HeaderValue::from_str(&format!("{product} {CRABBER_USER_AGENT}"))
            .map_err(|_| invalid())?;
        Ok(self)
    }
    #[cfg(feature = "codex")]
    fn uses_codex_responses_mode(&self) -> bool {
        matches!(self.kind, AdapterKind::Codex(_))
    }
    #[cfg(not(feature = "codex"))]
    fn uses_codex_responses_mode(&self) -> bool {
        let _ = self.kind;
        false
    }
    #[cfg(feature = "opencode-go")]
    fn uses_opencode_session(&self) -> bool {
        self.kind == AdapterKind::OpenCode
    }
    #[cfg(not(feature = "opencode-go"))]
    fn uses_opencode_session(&self) -> bool {
        let _ = self.kind;
        false
    }
    #[cfg_attr(
        not(any(feature = "opencode-go", feature = "anthropic")),
        allow(clippy::unnecessary_wraps)
    )]
    fn catalog_request(&self) -> Result<Option<CatalogRequest>, ProviderError> {
        #[allow(unreachable_patterns)]
        match self.kind {
            #[cfg(feature = "opencode-go")]
            AdapterKind::OpenCode => {
                let key = self.api_key()?;
                Ok(Some(CatalogRequest {
                    request: self
                        .client
                        .get(join_url(&self.base_url, "/models")?)
                        .bearer_auth(&key),
                    credentials: vec![key.clone(), format!("Bearer {key}")],
                    limit_field: None,
                }))
            }
            #[cfg(feature = "anthropic")]
            AdapterKind::Anthropic => {
                let key = self.api_key()?;
                let mut value = HeaderValue::from_str(&key).map_err(|_| invalid())?;
                value.set_sensitive(true);
                let mut url = join_url(&self.base_url, "/models")?;
                url.set_query(Some("limit=1000"));
                Ok(Some(CatalogRequest {
                    request: self
                        .client
                        .get(url)
                        .header("x-api-key", value)
                        .header("anthropic-version", ANTHROPIC_VERSION),
                    credentials: vec![key],
                    limit_field: Some("max_input_tokens"),
                }))
            }
            // A new built-in kind gets no catalog until it opts in with an arm here.
            _ => Ok(None),
        }
    }
    /// Classifier for non-success responses; `None` means status-only.
    fn rejection_classifier(&self) -> Option<&dyn errors::ErrorClassifier> {
        #[allow(unreachable_patterns)]
        match self.kind {
            #[cfg(feature = "custom-http")]
            AdapterKind::Custom => self.error_classifier.as_deref(),
            #[cfg(feature = "anthropic")]
            AdapterKind::Anthropic => Some(&errors::AnthropicClassifier),
            // A new built-in kind keeps status-only classification unless it
            // opts in with an arm here.
            _ => None,
        }
    }
    fn api_key(&self) -> Result<String, ProviderError> {
        if let Some(key) = &self.key_override {
            return Ok(key.clone());
        }
        let Some(env) = self.key_env else {
            return Err(auth());
        };
        std::env::var(env)
            .ok()
            .filter(|v| !v.is_empty())
            .ok_or_else(auth)
    }
    #[allow(
        clippy::redundant_else,
        clippy::unused_async,
        clippy::unused_async_trait_impl
    )]
    async fn headers(&self, request: &ModelRequest) -> Result<HeaderMap, ProviderError> {
        #[cfg(feature = "custom-http")]
        if self.kind == AdapterKind::Custom {
            return self
                .custom_headers(request)
                .await
                .map(|(headers, _)| headers);
        }
        let mut headers = HeaderMap::new();
        headers.insert("user-agent", self.user_agent.clone());
        if self.uses_codex_responses_mode() {
            #[cfg(feature = "codex")]
            {
                let tokens = self.tokens.as_ref().ok_or_else(auth)?;
                let creds = tokens.credentials().await.map_err(|_| auth())?;
                if !matches!(self.kind, AdapterKind::Codex(profile) if profile == creds.profile) {
                    return Err(auth());
                }
                if creds.profile == crabber_auth::CredentialProfile::CodexCli {
                    if creds.account_id.is_empty() {
                        return Err(auth());
                    }
                    insert(&mut headers, "chatgpt-account-id", &creds.account_id)?;
                }
                insert(
                    &mut headers,
                    "authorization",
                    &format!("Bearer {}", creds.access_token),
                )?;
                headers.insert("originator", HeaderValue::from_static("advisor"));
                insert(&mut headers, "session_id", &request.identity.session_id.0)?;
            }
            #[cfg(not(feature = "codex"))]
            {
                return Err(auth());
            }
        } else {
            let key = self.api_key()?;
            let placement = match self.credential_placement {
                #[cfg(feature = "opencode-go")]
                CredentialPlacement::ProtocolDefault if self.protocol == Protocol::Messages => {
                    CredentialPlacement::XApiKey
                }
                #[cfg(feature = "opencode-go")]
                CredentialPlacement::ProtocolDefault => CredentialPlacement::Bearer,
                placement => placement,
            };
            match placement {
                CredentialPlacement::XApiKey => insert(&mut headers, "x-api-key", &key)?,
                CredentialPlacement::Bearer => {
                    insert(&mut headers, "authorization", &format!("Bearer {key}"))?;
                }
                #[cfg(feature = "opencode-go")]
                CredentialPlacement::ProtocolDefault => unreachable!(),
            }
        }
        if self.protocol == Protocol::Messages {
            headers.insert(
                "anthropic-version",
                HeaderValue::from_static(ANTHROPIC_VERSION),
            );
        }
        if self.uses_opencode_session() {
            let session = &request.identity.session_id.0;
            if session.len() <= 256 && session.bytes().all(|b| (0x21..=0x7e).contains(&b)) {
                insert(&mut headers, "x-opencode-session", session)?;
            }
        }
        if self.uses_openai_accounting() {
            insert(
                &mut headers,
                "x-client-request-id",
                request
                    .client_request_id
                    .as_deref()
                    .unwrap_or(&request.identity.turn_id.0),
            )?;
        }
        Ok(headers)
    }
    #[cfg_attr(not(feature = "openai"), allow(clippy::unused_self))]
    fn uses_openai_accounting(&self) -> bool {
        #[cfg(feature = "openai")]
        if self.kind == AdapterKind::OpenAi {
            return true;
        }
        false
    }
    async fn post(
        &self,
        url: &reqwest::Url,
        headers: HeaderMap,
        body: &Value,
        span: &tracing::Span,
    ) -> Result<Response, ProviderError> {
        let response = self
            .client
            .post(url.clone())
            .headers(headers)
            .json(body)
            .send()
            .await
            .map_err(|error| transport_from_reqwest(&error))?;
        span.record("http.response.status_code", response.status().as_u16());
        Ok(response)
    }

    async fn send(&self, request: ModelRequest) -> Result<DeltaStream, ProviderError> {
        let span = tracing::info_span!(target: crate::targets::PROVIDERS, "crabber.provider.request",
            provider.id = %self.id, protocol = self.protocol.as_str(),
            http.response.status_code = tracing::field::Empty, retry.attempt = 0u32,
            outcome = tracing::field::Empty, error.kind = tracing::field::Empty,
            otel.kind = "client", otel.status_code = tracing::field::Empty);
        let mut http_rejected = false;
        let result = async {
            let body = outbound::prepare(self, &request)?;
            let url = endpoint_url(&self.base_url, self.protocol)?;
            #[cfg(feature = "custom-http")]
            let (headers, custom_credential) = if self.kind == AdapterKind::Custom {
                let (headers, credential) = self.custom_headers(&request).await?;
                (headers, Some(credential))
            } else {
                (self.headers(&request).await?, None)
            };
            #[cfg(not(feature = "custom-http"))]
            let headers = self.headers(&request).await?;
            #[allow(unused_mut)]
            let mut attempt_credentials = credentials_from_headers(&headers);
            #[cfg(feature = "custom-http")]
            if let Some(credential) = &custom_credential {
                attempt_credentials.push(credential.clone());
            }
            #[allow(unused_mut)]
            let mut response = self.post(&url, headers.clone(), &body, &span).await?;
            #[cfg(feature = "custom-http")]
            if self.kind == AdapterKind::Custom {
                if let Some(observer) = &self.response_observer {
                    observer.observe(response.status(), response.headers());
                }
                if response.status() == reqwest::StatusCode::UNAUTHORIZED
                    && self.credential_source.is_some()
                {
                    let stale = custom_credential.as_deref().ok_or_else(auth)?;
                    let source = self.credential_source.as_ref().ok_or_else(auth)?;
                    drop(response);
                    source.invalidate(stale).await;
                    let (retry_headers, retry_credential) = self.custom_headers(&request).await?;
                    attempt_credentials.extend(credentials_from_headers(&retry_headers));
                    attempt_credentials.push(retry_credential);
                    span.record("retry.attempt", 1u32);
                    tracing::info!(target: crate::targets::PROVIDERS, "credential refreshed, retrying");
                    response = self.post(&url, retry_headers, &body, &span).await?;
                    if let Some(observer) = &self.response_observer {
                        observer.observe(response.status(), response.headers());
                    }
                    if response.status() == reqwest::StatusCode::UNAUTHORIZED {
                        http_rejected = true;
                        return Err(rejected_response(response, None, true, &attempt_credentials).await);
                    }
                }
            }
            #[cfg(feature = "codex")]
            if self.uses_codex_responses_mode()
                && response.status() == reqwest::StatusCode::UNAUTHORIZED
            {
                let previous = headers
                    .get("authorization")
                    .and_then(|value| value.to_str().ok())
                    .and_then(|value| value.strip_prefix("Bearer "))
                    .ok_or_else(auth)?;
                self.tokens
                    .as_ref()
                    .ok_or_else(auth)?
                    .force_refresh(previous)
                    .await
                    .map_err(|_| auth())?;
                let retry_headers = self.headers(&request).await?;
                attempt_credentials.extend(credentials_from_headers(&retry_headers));
                span.record("retry.attempt", 1u32);
                tracing::info!(target: crate::targets::PROVIDERS, "credential refreshed, retrying");
                response = self.post(&url, retry_headers, &body, &span).await?;
            }
            if !response.status().is_success() {
                http_rejected = true;
                let request_id = response.headers().get("x-request-id")
                    .and_then(|value| value.to_str().ok()).map(str::to_owned);
                let error = rejected_response(response, self.rejection_classifier(), false, &attempt_credentials).await;
                if self.uses_openai_accounting() {
                    span.record("error.kind", error.error_kind());
                    return Ok(Box::pin(futures::stream::iter([
                        StreamDelta::Accounting(crate::ResponseAccounting { request_id, ..Default::default() }),
                        StreamDelta::Error(error),
                    ])) as DeltaStream);
                }
                return Err(error);
            }
            Ok(self.response_stream(response))
        }
        .instrument(span.clone())
        .await;
        match &result {
            Ok(_) if http_rejected => {
                span.record("outcome", "rejected");
                span.record("otel.status_code", "ERROR");
            }
            Ok(_) => {
                span.record("outcome", "response_started");
                span.record("otel.status_code", "OK");
            }
            Err(error) => {
                span.record("error.kind", error.error_kind());
                span.record("otel.status_code", "ERROR");
                // A host classifier may call an HTTP rejection a transport failure.
                // Keep the observed request outcome independent of that category.
                if !http_rejected && error.kind == crate::ProviderErrorKind::Transport {
                    span.record("outcome", "transport_error");
                } else {
                    span.record("outcome", "rejected");
                }
            }
        }
        result
    }
}
fn insert(headers: &mut HeaderMap, name: &'static str, value: &str) -> Result<(), ProviderError> {
    headers.insert(
        HeaderName::from_static(name),
        HeaderValue::from_str(value).map_err(|_| invalid())?,
    );
    Ok(())
}
#[cfg(feature = "custom-http")]
fn is_protected_static_header(name: &HeaderName) -> bool {
    [
        HeaderName::from_static("authorization"),
        HeaderName::from_static("x-api-key"),
        HeaderName::from_static("content-type"),
        HeaderName::from_static("user-agent"),
        HeaderName::from_static("anthropic-version"),
    ]
    .contains(name)
}
fn endpoint_url(base_url: &str, protocol: Protocol) -> Result<reqwest::Url, ProviderError> {
    join_url(base_url, protocol.path())
}
/// Appends `path` to a validated http(s) base URL without query or fragment.
fn join_url(base_url: &str, path: &str) -> Result<reqwest::Url, ProviderError> {
    fn validate(url: &str) -> Result<reqwest::Url, ProviderError> {
        let url = reqwest::Url::parse(url).map_err(|_| invalid())?;
        if !matches!(url.scheme(), "http" | "https") || !url.has_host() {
            return Err(invalid());
        }
        Ok(url)
    }

    let base = validate(base_url)?;
    if base.query().is_some() || base.fragment().is_some() {
        return Err(invalid());
    }
    let assembled = format!("{}{path}", base_url.trim_end_matches('/'));
    validate(&assembled)
}
#[async_trait]
impl Streamer for HttpAdapter {
    async fn stream(&self, request: ModelRequest) -> Result<DeltaStream, ProviderError> {
        self.send(request).await
    }
}
#[async_trait]
impl ProviderAdapter for HttpAdapter {
    fn binding_descriptor(
        &self,
        selection: &Selection,
    ) -> Result<crabber_core::ProviderBindingDescriptor, crate::ProviderBindingError> {
        self.builtin_binding(selection)
    }

    fn info(&self) -> ProviderInfo {
        ProviderInfo {
            id: self.id.clone(),
            name: self.id.clone(),
        }
    }
    async fn models(&self) -> Result<Vec<ModelDescriptor>, ProviderError> {
        let span = tracing::info_span!(target: crate::targets::PROVIDERS, "crabber.provider.models", provider.id = %self.id, outcome = tracing::field::Empty, error.kind = tracing::field::Empty, otel.kind = "client", otel.status_code = tracing::field::Empty);
        let result = async {
            let Some(CatalogRequest {
                request,
                credentials,
                limit_field,
            }) = self.catalog_request()?
            else {
                return Ok(Vec::new());
            };
            let response = request
                .header("user-agent", self.user_agent.clone())
                .send()
                .await
                .map_err(|error| transport_from_reqwest(&error))?;
            if !response.status().is_success() {
                return Err(response_error(response, None, false, &credentials).await);
            }
            let bytes = response
                .bytes()
                .await
                .map_err(|error| transport_from_reqwest(&error))?;
            let envelope: Value = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
            Ok(envelope["data"]
                .as_array()
                .ok_or_else(invalid)?
                .iter()
                .filter_map(|m| Some((m["id"].as_str()?, m)))
                .map(|(id, m)| ModelDescriptor {
                    provider_id: self.id.clone(),
                    id: id.into(),
                    // 0 means unknown, as when the catalog reports no limit.
                    context_limit: limit_field.and_then(|field| m[field].as_u64()).unwrap_or(0),
                })
                .collect())
        }
        .instrument(span.clone())
        .await;
        match &result {
            Ok(_) => {
                span.record("outcome", "ok");
                span.record("otel.status_code", "OK");
            }
            Err(error) => {
                span.record("outcome", "failed");
                span.record("error.kind", error.error_kind());
                span.record("otel.status_code", "ERROR");
            }
        }
        result
    }
    async fn build(&self, selection: &Selection) -> Result<Arc<dyn Streamer>, ProviderError> {
        if selection.provider_id != self.id {
            return Err(invalid());
        }
        Ok(Arc::new(self.clone()))
    }
}

#[derive(Default)]
/// Provider resolver populated with HTTP adapters by provider id.
pub struct HttpResolver {
    adapters: HashMap<String, HttpAdapter>,
}
impl HttpResolver {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
    #[must_use]
    /// Registers an adapter. Registration performs no credential or network I/O.
    pub fn with_adapter(mut self, adapter: impl Into<HttpAdapter>) -> Self {
        let adapter = adapter.into();
        self.adapters.insert(adapter.id.clone(), adapter);
        self
    }
    #[must_use]
    pub fn from_env() -> Self {
        Self::from_env_profile(Self::configured_codex_profile().ok().flatten())
    }
    /// Registers compiled adapters, rejecting an invalid Codex profile.
    ///
    /// # Errors
    /// Returns a sanitized invalid-request error when `CRABBER_CODEX_PROFILE`
    /// is neither empty, `siwc`, nor `codex-cli`.
    pub fn try_from_env() -> Result<Self, ProviderError> {
        Ok(Self::from_env_profile(Self::configured_codex_profile()?))
    }
    fn configured_codex_profile() -> Result<Option<bool>, ProviderError> {
        match std::env::var("CRABBER_CODEX_PROFILE") {
            Err(std::env::VarError::NotPresent) => Ok(Some(false)),
            Ok(value) if value.is_empty() || value == "siwc" => Ok(Some(false)),
            Ok(value) if value == "codex-cli" => Ok(Some(true)),
            _ => Err(invalid()),
        }
    }
    fn from_env_profile(#[allow(unused_variables)] cli: Option<bool>) -> Self {
        #[allow(unused_mut)]
        let mut resolver = Self::new();
        #[cfg(feature = "anthropic")]
        {
            resolver = resolver.with_adapter(HttpAdapter::anthropic());
        }
        #[cfg(feature = "openai")]
        {
            resolver = resolver.with_adapter(HttpAdapter::openai());
        }
        #[cfg(feature = "opencode-go")]
        {
            resolver = resolver.with_adapter(HttpAdapter::opencode_go(Protocol::Responses));
        }
        #[cfg(feature = "codex")]
        {
            if let Some(cli) = cli {
                let store = Arc::new(crabber_auth::FileCredentialStore::default_crabber());
                resolver = resolver.with_adapter(if cli {
                    HttpAdapter::codex_cli(store)
                } else {
                    HttpAdapter::codex(store)
                });
            }
        }
        resolver
    }
}
#[async_trait]
impl Resolver for HttpResolver {
    fn binding_descriptor(
        &self,
        selection: &Selection,
    ) -> Result<crabber_core::ProviderBindingDescriptor, crate::ProviderBindingError> {
        self.adapters
            .get(&selection.provider_id)
            .ok_or(crate::ProviderBindingError::Unavailable)?
            .binding_descriptor(selection)
    }

    async fn resolve(&self, selection: &Selection) -> Result<Arc<dyn Streamer>, ProviderError> {
        let adapter = self
            .adapters
            .get(&selection.provider_id)
            .ok_or_else(invalid)?;
        if selection.model_id.is_empty() {
            return Err(invalid());
        }
        adapter.build(selection).await
    }
}

#[cfg(all(
    test,
    any(
        feature = "custom-http",
        feature = "anthropic",
        feature = "codex",
        feature = "opencode-go"
    )
))]
mod tests;

#[cfg(all(test, feature = "codex"))]
mod codex_tests;
