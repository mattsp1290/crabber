use crate::{ModelRequest, ProviderError, ProviderErrorKind, StreamDelta, sse::Event};
use crabber_core::{ContentBlock, Role, ToolCallId, Usage};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};

pub const CODEX_STATE: &str = "crabber.codex.reasoning-items/v1";

pub fn body(request: &ModelRequest, codex: bool) -> Value {
    let mut input = Vec::new();
    for message in &request.messages {
        if message
            .parts
            .iter()
            .any(|part| matches!(part.content, ContentBlock::MediaContent { .. }))
        {
            let content: Vec<_> = message
                .parts
                .iter()
                .filter_map(|part| match &part.content {
                    ContentBlock::Text { text } => Some(json!({"type":"input_text","text":text})),
                    block => crate::real::outbound::response_image(block),
                })
                .collect();
            input.push(json!({"role":"user","content":content}));
            continue;
        }
        for part in &message.parts {
            match &part.content {
                ContentBlock::Text { text } if matches!(message.role, Role::User | Role::Assistant) =>
                    input.push(json!({"role": if message.role == Role::User {"user"} else {"assistant"}, "content": text})),
                ContentBlock::ProviderState { codec_id, payload } if codex && codec_id == CODEX_STATE =>
                    input.push(payload.clone()),
                ContentBlock::ToolCall { call_id, name, arguments } =>
                    input.push(json!({"type":"function_call","call_id":call_id.0,"name":name,"arguments":arguments.to_string()})),
                ContentBlock::ToolResult { call_id, content, .. } => {
                    let output = if content.iter().any(|block| matches!(block, ContentBlock::MediaContent { .. })) {
                        Value::Array(content.iter().filter_map(|block| match block {
                            ContentBlock::Text { text } => Some(json!({"type":"input_text","text":text})),
                            block => crate::real::outbound::response_image(block),
                        }).collect())
                    } else {
                        Value::String(content.iter().filter_map(|v| match v { ContentBlock::Text { text } => Some(text.as_str()), _ => None }).collect::<Vec<_>>().join("\n"))
                    };
                    input.push(json!({"type":"function_call_output","call_id":call_id.0,"output":output}));
                }
                _ => {}
            }
        }
    }
    let tools: Vec<Value> = request.tools.iter().map(|tool| json!({"type":"function","name":tool.name,"description":tool.description,"parameters":tool.parameters,"strict":false})).collect();
    let mut body = json!({"model":request.selection.model_id,"input":input,"tools":tools,"tool_choice":"auto","parallel_tool_calls":false,"store":false,"stream":true});
    if let Some(temperature) = request.temperature {
        body["temperature"] = json!(temperature);
    }
    if let Some(max_tokens) = request.max_tokens {
        body["max_output_tokens"] = json!(max_tokens);
    }
    if let Some(tool_choice) = &request.tool_choice {
        body["tool_choice"] = json!(tool_choice);
    }
    if let Some(system) = &request.system {
        body["instructions"] = json!(system);
    }
    if codex {
        body["reasoning"] = request
            .reasoning_effort
            .map_or(Value::Null, |effort| json!({"effort": effort.as_str()}));
        // Encrypted reasoning items are needed to preserve continuity across tool turns.
        body["include"] = json!(["reasoning.encrypted_content"]);
    }
    if !codex && let Some(effort) = request.reasoning_effort {
        body["reasoning"] = json!({"effort": effort.as_str()});
    }
    body
}

#[derive(Default)]
pub struct Codec {
    calls: HashMap<String, ToolCallId>,
    arguments_seen: HashSet<String>,
    codex: bool,
    accounting: bool,
}
impl Codec {
    pub fn new(codex: bool) -> Self {
        Self {
            accounting: false,
            calls: HashMap::new(),
            arguments_seen: HashSet::new(),
            codex,
        }
    }
    pub fn with_accounting(mut self, enabled: bool) -> Self {
        self.accounting = enabled;
        self
    }
    #[allow(clippy::too_many_lines)] // Event variants share the same in-flight call table.
    pub fn event(&mut self, event: &Event) -> Result<Vec<StreamDelta>, ProviderError> {
        if event.data == "[DONE]" {
            return Ok(vec![]);
        }
        let value: Value =
            serde_json::from_str(&event.data).map_err(|_| invalid("invalid Responses event"))?;
        let kind = value["type"].as_str().unwrap_or(&event.name);
        let mut out = Vec::new();
        if self.accounting
            && let Some(response) = value.get("response")
        {
            let response_id = response
                .get("id")
                .and_then(Value::as_str)
                .map(str::to_owned);
            let usage = response
                .get("usage")
                .filter(|usage| usage.is_object())
                .cloned();
            if response_id.is_some() || usage.is_some() {
                out.push(StreamDelta::Accounting(crate::ResponseAccounting {
                    request_id: None,
                    response_id,
                    usage,
                }));
            }
        }
        match kind {
            "response.output_text.delta" => {
                if let Some(s) = value["delta"].as_str() {
                    out.push(StreamDelta::TextDelta(s.into()));
                }
            }
            "response.reasoning_text.delta" => out.push(reasoning_delta(
                &value,
                crabber_core::ReasoningProvenance::Private,
                "text",
            )?),
            "response.reasoning_summary_text.delta" => out.push(reasoning_delta(
                &value,
                crabber_core::ReasoningProvenance::PublicSummary,
                "summary",
            )?),
            "response.output_item.added" => {
                let item = &value["item"];
                if item["type"] == "function_call" {
                    let id = item["call_id"]
                        .as_str()
                        .ok_or_else(|| invalid("missing function call id"))?;
                    let key = value["output_index"].to_string();
                    self.calls.insert(key, ToolCallId(id.into()));
                    out.push(StreamDelta::ToolCallStart {
                        call_id: ToolCallId(id.into()),
                        name: item["name"].as_str().unwrap_or_default().into(),
                    });
                }
            }
            "response.function_call_arguments.delta" => {
                let key = value["output_index"].to_string();
                let id = self
                    .calls
                    .get(&key)
                    .ok_or_else(|| invalid("arguments without function call"))?;
                self.arguments_seen.insert(key);
                out.push(StreamDelta::ToolCallArgsDelta {
                    call_id: id.clone(),
                    text: value["delta"].as_str().unwrap_or_default().into(),
                });
            }
            "response.function_call_arguments.done" => {
                let key = value["output_index"].to_string();
                if !self.arguments_seen.contains(&key) {
                    let id = self
                        .calls
                        .get(&key)
                        .ok_or_else(|| invalid("arguments without function call"))?;
                    out.push(StreamDelta::ToolCallArgsDelta {
                        call_id: id.clone(),
                        text: value["arguments"].as_str().unwrap_or("{}").into(),
                    });
                    self.arguments_seen.insert(key);
                }
            }
            "response.output_item.done" => {
                let item = &value["item"];
                if item["type"] == "function_call" {
                    let key = value["output_index"].to_string();
                    if let Some(id) = self.calls.remove(&key) {
                        if !self.arguments_seen.remove(&key) {
                            out.push(StreamDelta::ToolCallArgsDelta {
                                call_id: id.clone(),
                                text: item["arguments"].as_str().unwrap_or("{}").into(),
                            });
                        }
                        out.push(StreamDelta::ToolCallDone { call_id: id });
                    }
                } else if self.codex
                    && item["type"] == "reasoning"
                    && item.get("encrypted_content").is_some()
                {
                    out.push(StreamDelta::ProviderState {
                        codec_id: CODEX_STATE.into(),
                        payload: item.clone(),
                    });
                }
            }
            "response.completed" => {
                let usage = &value["response"]["usage"];
                if usage.is_object() {
                    out.push(StreamDelta::Usage(Usage {
                        input_tokens: usage["input_tokens"].as_u64().unwrap_or(0),
                        output_tokens: usage["output_tokens"].as_u64().unwrap_or(0),
                    }));
                }
                out.push(StreamDelta::Completed);
            }
            "response.failed" | "response.incomplete" => {
                let code = value["response"]["error"]["code"]
                    .as_str()
                    .unwrap_or_default();
                out.push(StreamDelta::Error(ProviderError {
                    kind: if code.contains("context") {
                        ProviderErrorKind::ContextOverflow
                    } else {
                        ProviderErrorKind::Server
                    },
                    message: "Responses stream failed".into(),
                    retryable: false,
                }));
            }
            _ => {}
        }
        Ok(out)
    }
}
fn reasoning_delta(
    value: &Value,
    provenance: crabber_core::ReasoningProvenance,
    channel: &str,
) -> Result<StreamDelta, ProviderError> {
    let item = value["item_id"]
        .as_str()
        .filter(|id| !id.is_empty() && id.len() <= 512)
        .ok_or_else(|| invalid("missing reasoning item identity"))?;
    let index = value[if channel == "summary" {
        "summary_index"
    } else {
        "content_index"
    }]
    .as_u64()
    .ok_or_else(|| invalid("missing reasoning part identity"))?;
    let text = value["delta"]
        .as_str()
        .ok_or_else(|| invalid("invalid reasoning delta"))?;
    Ok(StreamDelta::Reasoning {
        item_id: format!("responses:{item}:{channel}:{index}"),
        provenance,
        text: text.into(),
    })
}
fn invalid(message: &str) -> ProviderError {
    ProviderError {
        kind: ProviderErrorKind::Invalid,
        message: message.into(),
        retryable: false,
    }
}

#[cfg(test)]
mod accounting_tests {
    use super::*;

    #[test]
    fn accounting_preserves_complete_usage_on_failed_and_completed_streams() {
        for kind in [
            "response.completed",
            "response.incomplete",
            "response.failed",
        ] {
            let usage = json!({"input_tokens":100,"output_tokens":20,
                "input_tokens_details":{"cached_tokens":40,"cache_write_tokens":30,
                    "cache_write_tokens_details":{"ttl_30m_tokens":10,"ttl_12h_tokens":20}},
                "output_tokens_details":{"reasoning_tokens":12},"future_class":9});
            let events = Codec::new(false)
                .with_accounting(true)
                .event(&Event {
                    name: kind.into(),
                    data: json!({"type":kind,"response":{"id":"resp_accounting","usage":usage}})
                        .to_string(),
                })
                .unwrap();
            assert!(events.iter().any(|event| matches!(event,
                StreamDelta::Accounting(value) if value.response_id.as_deref() == Some("resp_accounting")
                    && value.usage.as_ref() == Some(&usage))));
        }
    }

    #[test]
    fn created_response_records_identity_without_inventing_usage() {
        let events = Codec::new(false)
            .with_accounting(true)
            .event(&Event {
                name: "response.created".into(),
                data:
                    json!({"type":"response.created","response":{"id":"resp_early","usage":null}})
                        .to_string(),
            })
            .unwrap();
        assert!(matches!(events.as_slice(), [StreamDelta::Accounting(value)]
            if value.usage.is_none() && value.response_id.as_deref() == Some("resp_early")));
    }
}
