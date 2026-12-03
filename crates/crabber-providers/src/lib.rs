//! Provider contracts and deterministic or HTTP-backed providers.
//!
//! Enable `custom-http` independently of the built-in provider features to use
//! `HttpAdapter::custom` and register it with `HttpResolver::with_adapter`.
//! The host supplies credentials, per-attempt headers, observation,
//! classification, transport policy, model discovery, and any gateway token
//! minting. See the crate README's custom HTTP section for security and retry
//! guidance. Public header, status, certificate, identity, and TLS
//! types come from `reqwest` 0.12.

#[path = "telemetry_targets.rs"]
pub(crate) mod targets;

mod binding;
mod scripted;
pub use binding::{
    BoundProvider, ProviderBindingError, ProviderBindingFactory, ProviderReleaseHolds,
    ProviderReleaseObserver, ProviderResourceContext, ProviderResourceContract,
    ProviderResourceFailure, ProviderResourceHost, ProviderResourceRegistrationError,
    ProviderResourceTask, ProviderServiceDependencies, ProviderServiceError, ProviderServiceHost,
    ProviderServiceSource, VersionedAdapter, VersionedResolver,
};
use crabber_core::ProviderBindingDescriptor;
pub use scripted::{ScriptedError, ScriptedProvider, ScriptedStream};

use async_trait::async_trait;
use crabber_core::{Message, RunId, SessionId, ToolCallId, ToolInfo, TurnId, Usage};
use futures::{Stream, stream};
use serde_json::Value;
use std::{
    collections::VecDeque,
    pin::Pin,
    sync::{Arc, Mutex},
};

#[cfg(any(
    feature = "custom-http",
    feature = "anthropic",
    feature = "openai",
    feature = "codex",
    feature = "opencode-go"
))]
mod chat;
#[cfg(any(
    feature = "custom-http",
    feature = "anthropic",
    feature = "openai",
    feature = "codex",
    feature = "opencode-go"
))]
mod messages;
#[cfg(any(
    feature = "custom-http",
    feature = "anthropic",
    feature = "openai",
    feature = "codex",
    feature = "opencode-go"
))]
mod real;
#[cfg(any(
    feature = "custom-http",
    feature = "anthropic",
    feature = "openai",
    feature = "codex",
    feature = "opencode-go"
))]
mod responses;
pub mod sse;
#[cfg(feature = "custom-http")]
pub use real::{
    AuthScheme, ChatTokenField, CredentialSource, CustomHttpAdapter, ErrorClassifier,
    HttpClientConfig, HttpProxyConfig, RequestHeaderHook, ResponseObserver,
};
#[cfg(any(
    feature = "custom-http",
    feature = "anthropic",
    feature = "openai",
    feature = "codex",
    feature = "opencode-go"
))]
pub use real::{
    HttpAdapter, HttpInputSupport, HttpMediaSupport, HttpResolver, MediaInputSource, Protocol,
};
#[cfg(all(
    test,
    any(
        feature = "all-providers",
        feature = "anthropic",
        feature = "custom-http"
    )
))]
mod codec_tests;

/// Retained for the workspace scaffold's smoke test.
pub const CRATE_NAME: &str = "crabber-providers";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Selection {
    pub provider_id: String,
    pub model_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderInfo {
    pub id: String,
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelDescriptor {
    pub provider_id: String,
    pub id: String,
    pub context_limit: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestIdentity {
    pub session_id: SessionId,
    pub run_id: RunId,
    pub turn_id: TurnId,
}

/// Why the runtime issued a model call; hosts use this for cost attribution.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum RequestPurpose {
    #[default]
    AgentTurn,
    Compaction,
}

/// Provider accounting metadata, containing no prompt or completion content.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ResponseAccounting {
    pub request_id: Option<String>,
    pub response_id: Option<String>,
    /// The complete provider usage object. Missing fields remain missing.
    pub usage: Option<Value>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ModelRequest {
    pub purpose: RequestPurpose,
    /// Optional host-generated identity for the `OpenAI` `X-Client-Request-Id` header.
    /// This does not change the runtime turn identity.
    pub client_request_id: Option<String>,
    /// Explicit model-input data, separate from UI activity and system policy.
    pub context: Vec<crabber_core::InputContext>,
    pub identity: RequestIdentity,
    pub selection: Selection,
    pub system: Option<String>,
    pub messages: Vec<Message>,
    pub tools: Vec<ToolInfo>,
    pub temperature: Option<f64>,
    pub max_tokens: Option<u32>,
    pub reasoning_effort: Option<crabber_core::ReasoningEffort>,
    pub tool_choice: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProviderErrorKind {
    Auth,
    RateLimited,
    ContextOverflow,
    Transport,
    Invalid,
    Server,
    Canceled,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("provider {kind:?}: {message}")]
pub struct ProviderError {
    pub kind: ProviderErrorKind,
    pub message: String,
    pub retryable: bool,
}

impl ProviderError {
    /// Returns a finite diagnostic category without response content.
    #[must_use]
    pub fn error_kind(&self) -> &'static str {
        match self.kind {
            ProviderErrorKind::Auth => "auth",
            ProviderErrorKind::RateLimited => "rate_limited",
            ProviderErrorKind::ContextOverflow => "context_overflow",
            ProviderErrorKind::Transport => "transport",
            ProviderErrorKind::Invalid => "invalid",
            ProviderErrorKind::Server => "server",
            ProviderErrorKind::Canceled => "canceled",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum StreamDelta {
    Accounting(ResponseAccounting),
    TextDelta(String),
    ReasoningDelta(String),
    /// Explicit provider-boundary classification, scoped to one reasoning item.
    Reasoning {
        item_id: String,
        provenance: crabber_core::ReasoningProvenance,
        text: String,
    },
    /// Private signature fragments belong only to the exact thinking item.
    ReasoningSignature {
        item_id: String,
        signature: String,
    },
    ToolCallStart {
        call_id: ToolCallId,
        name: String,
    },
    ToolCallArgsDelta {
        call_id: ToolCallId,
        text: String,
    },
    ToolCallDone {
        call_id: ToolCallId,
    },
    ProviderState {
        codec_id: String,
        payload: Value,
    },
    Usage(Usage),
    FinishReason(crabber_core::ModelFinishReason),
    Completed,
    Error(ProviderError),
}

pub type DeltaStream = Pin<Box<dyn Stream<Item = StreamDelta> + Send>>;

#[async_trait]
pub trait Streamer: Send + Sync {
    async fn stream(&self, request: ModelRequest) -> Result<DeltaStream, ProviderError>;
}

#[async_trait]
pub trait ProviderAdapter: Send + Sync {
    fn info(&self) -> ProviderInfo;
    async fn models(&self) -> Result<Vec<ModelDescriptor>, ProviderError>;
    async fn build(&self, selection: &Selection) -> Result<Arc<dyn Streamer>, ProviderError>;
    /// Return stable, nonsecret behavior/config identity without credential or
    /// network I/O. Undeclared native bindings fail closed.
    /// # Errors
    /// Returns a typed unavailable/configuration failure.
    fn binding_descriptor(
        &self,
        _selection: &Selection,
    ) -> Result<ProviderBindingDescriptor, ProviderBindingError> {
        Err(ProviderBindingError::Unavailable)
    }
    /// Pure ownership policy for bind/restore. None preserves legacy behavior
    /// and supplies no cleanup coverage; this method must have no effects.
    /// # Errors
    /// Refuses invalid or unavailable declarations.
    fn binding_resource_contract(
        &self,
        _selection: &Selection,
    ) -> Result<Option<ProviderResourceContract>, ProviderBindingError> {
        Ok(None)
    }
    /// Acquire only within pre-registered host capacity. Implementations must
    /// register cleanup before effects, retain service dependencies separately,
    /// and never fall back to unscoped acquisition.
    /// # Errors
    /// The default refuses; opting into a declaration requires this bridge.
    async fn bind_owned(
        &self,
        _selection: &Selection,
        _context: &ProviderResourceContext,
    ) -> Result<BoundProvider, ProviderBindingError> {
        Err(ProviderBindingError::ResourcesUnsupported)
    }
    /// Restore the exact declared route within owned capacity.
    /// # Errors
    /// Refuses changed configuration before acquisition or an unimplemented bridge.
    async fn restore_binding_owned(
        &self,
        descriptor: &ProviderBindingDescriptor,
        context: &ProviderResourceContext,
    ) -> Result<BoundProvider, ProviderBindingError> {
        let selection = Selection {
            provider_id: descriptor.provider_id().into(),
            model_id: descriptor.model_id().into(),
        };
        if self.binding_descriptor(&selection)? != *descriptor {
            return Err(ProviderBindingError::VersionConflict);
        }
        let bound = self.bind_owned(&selection, context).await?;
        if bound.descriptor() != descriptor {
            return Err(ProviderBindingError::VersionConflict);
        }
        Ok(bound)
    }
    /// Acquire and hold the implementation selected by this exact descriptor.
    /// # Errors
    /// Returns binding, selection or provider acquisition failures.
    async fn bind(&self, selection: &Selection) -> Result<BoundProvider, ProviderBindingError> {
        let descriptor = self.binding_descriptor(selection)?;
        binding::validate_selection(selection, &descriptor)?;
        BoundProvider::new(selection, descriptor, self.build(selection).await?)
    }
    /// Restore only the original backend/configuration; never substitute a route.
    /// # Errors
    /// A changed descriptor fails before acquiring the implementation.
    async fn restore_binding(
        &self,
        descriptor: &ProviderBindingDescriptor,
    ) -> Result<BoundProvider, ProviderBindingError> {
        let selection = Selection {
            provider_id: descriptor.provider_id().into(),
            model_id: descriptor.model_id().into(),
        };
        if self.binding_descriptor(&selection)? != *descriptor {
            return Err(ProviderBindingError::VersionConflict);
        }
        let bound = self.bind(&selection).await?;
        if bound.descriptor() != descriptor {
            return Err(ProviderBindingError::VersionConflict);
        }
        Ok(bound)
    }
}

#[async_trait]
pub trait Resolver: Send + Sync {
    async fn resolve(&self, selection: &Selection) -> Result<Arc<dyn Streamer>, ProviderError>;
    /// Return stable, nonsecret behavior/config identity without credential or
    /// network I/O. Undeclared native bindings fail closed.
    /// # Errors
    /// Returns a typed unavailable/configuration failure.
    fn binding_descriptor(
        &self,
        _selection: &Selection,
    ) -> Result<ProviderBindingDescriptor, ProviderBindingError> {
        Err(ProviderBindingError::Unavailable)
    }
    /// Pure ownership policy for bind/restore. None preserves legacy behavior
    /// and supplies no cleanup coverage; this method must have no effects.
    /// # Errors
    /// Refuses invalid or unavailable declarations.
    fn binding_resource_contract(
        &self,
        _selection: &Selection,
    ) -> Result<Option<ProviderResourceContract>, ProviderBindingError> {
        Ok(None)
    }
    /// Acquire only within pre-registered host capacity. Implementations must
    /// register cleanup before effects, retain service dependencies separately,
    /// and never fall back to unscoped acquisition.
    /// # Errors
    /// The default refuses; opting into a declaration requires this bridge.
    async fn bind_owned(
        &self,
        _selection: &Selection,
        _context: &ProviderResourceContext,
    ) -> Result<BoundProvider, ProviderBindingError> {
        Err(ProviderBindingError::ResourcesUnsupported)
    }
    /// Restore the exact declared route within owned capacity.
    /// # Errors
    /// Refuses changed configuration before acquisition or an unimplemented bridge.
    async fn restore_binding_owned(
        &self,
        descriptor: &ProviderBindingDescriptor,
        context: &ProviderResourceContext,
    ) -> Result<BoundProvider, ProviderBindingError> {
        let selection = Selection {
            provider_id: descriptor.provider_id().into(),
            model_id: descriptor.model_id().into(),
        };
        if self.binding_descriptor(&selection)? != *descriptor {
            return Err(ProviderBindingError::VersionConflict);
        }
        let bound = self.bind_owned(&selection, context).await?;
        if bound.descriptor() != descriptor {
            return Err(ProviderBindingError::VersionConflict);
        }
        Ok(bound)
    }
    /// Acquire and hold the implementation selected by this exact descriptor.
    /// # Errors
    /// Returns binding, selection or provider acquisition failures.
    async fn bind(&self, selection: &Selection) -> Result<BoundProvider, ProviderBindingError> {
        let descriptor = self.binding_descriptor(selection)?;
        binding::validate_selection(selection, &descriptor)?;
        BoundProvider::new(selection, descriptor, self.resolve(selection).await?)
    }
    /// Restore only the original backend/configuration; never substitute a route.
    /// # Errors
    /// A changed descriptor fails before acquiring the implementation.
    async fn restore_binding(
        &self,
        descriptor: &ProviderBindingDescriptor,
    ) -> Result<BoundProvider, ProviderBindingError> {
        let selection = Selection {
            provider_id: descriptor.provider_id().into(),
            model_id: descriptor.model_id().into(),
        };
        if self.binding_descriptor(&selection)? != *descriptor {
            return Err(ProviderBindingError::VersionConflict);
        }
        let bound = self.bind(&selection).await?;
        if bound.descriptor() != descriptor {
            return Err(ProviderBindingError::VersionConflict);
        }
        Ok(bound)
    }
}

#[derive(Clone, Default)]
pub struct FakeProvider {
    scripts: Arc<Mutex<VecDeque<Vec<StreamDelta>>>>,
    requests: Arc<Mutex<Vec<ModelRequest>>>,
}

impl FakeProvider {
    #[must_use]
    pub fn scripted(scripts: Vec<Vec<StreamDelta>>) -> Self {
        Self {
            scripts: Arc::new(Mutex::new(scripts.into())),
            requests: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn descriptor(
        selection: &Selection,
    ) -> Result<ProviderBindingDescriptor, ProviderBindingError> {
        if selection.provider_id != "fake" {
            return Err(ProviderBindingError::Unavailable);
        }
        ProviderBindingDescriptor::new(
            &selection.provider_id,
            &selection.model_id,
            "crabber.fake",
            "1",
            crabber_core::InputFingerprint::new(
                "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            )
            .expect("constant digest is valid"),
            crabber_core::ProviderBindingLimits {
                context_tokens: Some(8192),
                output_tokens: None,
            },
        )
        .map_err(|_| ProviderBindingError::InvalidDescriptor)
    }

    #[must_use]
    pub fn requests(&self) -> Vec<ModelRequest> {
        self.requests
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

#[async_trait]
impl Streamer for FakeProvider {
    async fn stream(&self, request: ModelRequest) -> Result<DeltaStream, ProviderError> {
        self.requests
            .lock()
            .expect("fake provider poisoned")
            .push(request);
        let script = self
            .scripts
            .lock()
            .expect("fake provider poisoned")
            .pop_front()
            .ok_or_else(|| ProviderError {
                kind: ProviderErrorKind::Invalid,
                message: "script exhausted".into(),
                retryable: false,
            })?;
        Ok(Box::pin(stream::iter(script)))
    }
}

#[async_trait]
impl Resolver for FakeProvider {
    fn binding_descriptor(
        &self,
        selection: &Selection,
    ) -> Result<ProviderBindingDescriptor, ProviderBindingError> {
        Self::descriptor(selection)
    }

    async fn resolve(&self, selection: &Selection) -> Result<Arc<dyn Streamer>, ProviderError> {
        if selection.provider_id != "fake" {
            return Err(ProviderError {
                kind: ProviderErrorKind::Invalid,
                message: "unknown provider".into(),
                retryable: false,
            });
        }
        Ok(Arc::new(self.clone()))
    }
}

#[async_trait]
impl ProviderAdapter for FakeProvider {
    fn binding_descriptor(
        &self,
        selection: &Selection,
    ) -> Result<ProviderBindingDescriptor, ProviderBindingError> {
        Self::descriptor(selection)
    }

    fn info(&self) -> ProviderInfo {
        ProviderInfo {
            id: "fake".into(),
            name: "Scripted fake".into(),
        }
    }

    async fn models(&self) -> Result<Vec<ModelDescriptor>, ProviderError> {
        Ok(vec![ModelDescriptor {
            provider_id: "fake".into(),
            id: "scripted".into(),
            context_limit: 8192,
        }])
    }

    async fn build(&self, selection: &Selection) -> Result<Arc<dyn Streamer>, ProviderError> {
        self.resolve(selection).await
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn crate_name_is_stable() {
        assert_eq!(crate::CRATE_NAME, "crabber-providers");
    }
}

#[cfg(test)]
mod tracing_capture_tests;
