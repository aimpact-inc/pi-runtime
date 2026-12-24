// SPDX-License-Identifier: Apache-2.0
//! Host-selected transports. An API subscription is a distinct endpoint choice.
//! Neither a URL nor a model name selects a provider or grants search access.
use crate::ai::Api::{
    self, AnthropicMessages as Messages, GoogleGenerativeAi as Gemini, OpenaiCompletions as Chat,
    OpenaiResponses as Responses,
};
use crate::{config, search::Vendor, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

mod discovery;
pub(crate) use discovery::list_models;

#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Access {
    Api,
    Gateway,
    Local,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Route {
    pub api: Api,
    pub base_url: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub native_search: Option<Vendor>,
}

#[derive(Serialize)]
pub(crate) struct Preset {
    pub provider: &'static str,
    pub name: &'static str,
    pub access: Access,
    pub plan: Option<&'static str>,
    pub routes: &'static [Route],
}

macro_rules! preset {
    ($id:literal, $title:literal, $access:ident, $plan:expr, $(($api:ident, $root:expr $(, $search:ident)?)),+ $(,)?) => {
        Preset {
            provider: $id, name: $title, access: Access::$access, plan: $plan,
            routes: &[$(Route {api: $api, base_url: $root, native_search: preset!(@search $($search)?) }),+],
        }
    };
    (@search $name:ident) => { Some(Vendor::$name) };
    (@search) => { None };
}

pub(crate) const MAGPIE: &str = "http://127.0.0.1:3425";
const CC_SWITCH: &str = "http://127.0.0.1:15721";
const CODING: Option<&str> = Some("coding");

// The first route is the default for a direct API. The endpoints in this
// catalogue carry no secrets and are also the output of --list-providers.
pub(crate) static PRESETS: &[Preset] = &[
    preset!(
        "openai",
        "OpenAI",
        Api,
        None,
        (Responses, "https://api.openai.com/v1", Openai),
        (Chat, "https://api.openai.com/v1")
    ),
    preset!(
        "anthropic",
        "Anthropic",
        Api,
        None,
        (Messages, "https://api.anthropic.com", Anthropic)
    ),
    preset!(
        "google",
        "Google Gemini",
        Api,
        None,
        (
            Gemini,
            "https://generativelanguage.googleapis.com/v1beta",
            Google
        )
    ),
    preset!(
        "azure-openai",
        "Azure OpenAI v1",
        Api,
        None,
        (Responses, "", AzureOpenai),
        (Chat, "")
    ),
    preset!(
        "xai",
        "xAI",
        Api,
        None,
        (Responses, "https://api.grok.com/v1", Xai),
        (Chat, "https://api.grok.com/v1")
    ),
    preset!(
        "deepseek",
        "DeepSeek",
        Api,
        None,
        (Chat, "https://api.deepseek.com/v1", Deepseek),
        (Messages, "https://api.deepseek.com/anthropic", Deepseek),
        (Responses, "https://api.deepseek.com/v1", Deepseek)
    ),
    preset!(
        "zai",
        "Z.ai",
        Api,
        None,
        (Chat, "https://api.z.ai/api/paas/v4", Zai)
    ),
    preset!(
        "zai",
        "Z.ai Coding Plan",
        Api,
        CODING,
        (Chat, "https://api.z.ai/api/coding/paas/v4", Zai),
        (Messages, "https://api.z.ai/api/anthropic"),
        (Responses, "https://api.z.ai/api/v1")
    ),
    preset!(
        "zhipu",
        "智谱开放平台",
        Api,
        None,
        (Chat, "https://open.bigmodel.cn/api/paas/v4", Zai)
    ),
    preset!(
        "zhipu",
        "智谱 GLM Coding Plan",
        Api,
        CODING,
        (Chat, "https://open.bigmodel.cn/api/coding/paas/v4", Zai),
        (Messages, "https://open.bigmodel.cn/api/anthropic"),
        (Responses, "https://open.bigmodel.cn/api/v1")
    ),
    preset!(
        "moonshot",
        "Kimi",
        Api,
        None,
        (Chat, "https://api.moonshot.ai/v1"),
        (Responses, "https://api.moonshot.ai/v1", Moonshot),
        (Messages, "https://api.moonshot.ai/anthropic")
    ),
    preset!(
        "moonshot-cn",
        "Kimi 中国",
        Api,
        None,
        (Chat, "https://api.moonshot.cn/v1"),
        (Responses, "https://api.moonshot.cn/v1", Moonshot),
        (Messages, "https://api.moonshot.cn/anthropic")
    ),
    preset!(
        "moonshot",
        "Kimi Code",
        Api,
        CODING,
        (Messages, "https://api.kimi.ai/coding"),
        (Chat, "https://api.kimi.ai/coding/v1"),
        (Responses, "https://api.kimi.ai/coding/v1")
    ),
    preset!(
        "moonshot-cn",
        "Kimi Code 中国",
        Api,
        CODING,
        (Messages, "https://api.kimi.com/coding"),
        (Chat, "https://api.kimi.com/coding/v1"),
        (Responses, "https://api.kimi.com/coding/v1")
    ),
    preset!(
        "minimax",
        "MiniMax",
        Api,
        None,
        (Messages, "https://api.minimax.io/anthropic", Minimax),
        (Chat, "https://api.minimax.io/v1"),
        (Responses, "https://api.minimax.io/v1", Minimax)
    ),
    preset!(
        "minimax-cn",
        "MiniMax 中国",
        Api,
        None,
        (Messages, "https://api.minimax.cn/anthropic", Minimax),
        (Chat, "https://api.minimax.cn/v1"),
        (Responses, "https://api.minimax.cn/v1", Minimax)
    ),
    preset!(
        "qwen",
        "Alibaba Cloud Model Studio",
        Api,
        None,
        (
            Chat,
            "https://dashscope-intl.aliyuncs.com/compatible-mode/v1",
            Qwen
        ),
        (
            Responses,
            "https://dashscope-intl.aliyuncs.com/compatible-mode/v1",
            Qwen
        ),
        (
            Messages,
            "https://dashscope-intl.aliyuncs.com/apps/anthropic"
        )
    ),
    preset!(
        "qwen-cn",
        "阿里云百炼",
        Api,
        None,
        (
            Chat,
            "https://dashscope.aliyuncs.com/compatible-mode/v1",
            Qwen
        ),
        (
            Responses,
            "https://dashscope.aliyuncs.com/compatible-mode/v1",
            Qwen
        ),
        (Messages, "https://dashscope.aliyuncs.com/apps/anthropic")
    ),
    preset!(
        "qwen-cn",
        "百炼 Coding Plan",
        Api,
        CODING,
        (Chat, "https://coding.dashscope.aliyuncs.com/v1"),
        (
            Messages,
            "https://coding.dashscope.aliyuncs.com/apps/anthropic"
        )
    ),
    preset!(
        "volcengine",
        "火山方舟",
        Api,
        None,
        (
            Responses,
            "https://ark.cn-beijing.volces.com/api/v3",
            Volcengine
        ),
        (Chat, "https://ark.cn-beijing.volces.com/api/v3")
    ),
    preset!(
        "volcengine",
        "火山方舟 Coding Plan",
        Api,
        CODING,
        (Chat, "https://ark.cn-beijing.volces.com/api/coding/v3"),
        (Responses, "https://ark.cn-beijing.volces.com/api/coding/v3"),
        (Messages, "https://ark.cn-beijing.volces.com/api/coding")
    ),
    preset!(
        "qianfan",
        "百度千帆",
        Api,
        None,
        (Chat, "https://qianfan.baidubce.com/v2", Qianfan)
    ),
    preset!(
        "tokenhub",
        "腾讯 TokenHub",
        Api,
        None,
        (Responses, "https://tokenhub.tencentmaas.com/v1", Tokenhub),
        (Chat, "https://tokenhub.tencentmaas.com/v1", Tokenhub)
    ),
    preset!(
        "stepfun",
        "StepFun",
        Api,
        None,
        (Chat, "https://api.stepfun.ai/v1")
    ),
    preset!(
        "stepfun-cn",
        "阶跃星辰",
        Api,
        None,
        (Chat, "https://api.stepfun.com/v1")
    ),
    preset!(
        "stepfun",
        "StepFun Step Plan",
        Api,
        Some("step"),
        (Chat, "https://api.stepfun.ai/step_plan/v1"),
        (Messages, "https://api.stepfun.ai/step_plan")
    ),
    preset!(
        "stepfun-cn",
        "阶跃星辰 Step Plan",
        Api,
        Some("step"),
        (Chat, "https://api.stepfun.com/step_plan/v1"),
        (Messages, "https://api.stepfun.com/step_plan")
    ),
    preset!(
        "xiaomi",
        "Xiaomi MiMo",
        Api,
        None,
        (Chat, "https://api.xiaomimimo.com/v1"),
        (Messages, "https://api.xiaomimimo.com/anthropic")
    ),
    preset!(
        "xiaomi",
        "小米 MiMo Token Plan 中国",
        Api,
        Some("token-cn"),
        (Chat, "https://token-plan-cn.xiaomimimo.com/v1"),
        (Messages, "https://token-plan-cn.xiaomimimo.com/anthropic")
    ),
    preset!(
        "siliconflow",
        "SiliconFlow",
        Api,
        None,
        (Chat, "https://api.siliconflow.com/v1")
    ),
    preset!(
        "siliconflow-cn",
        "硅基流动",
        Api,
        None,
        (Chat, "https://api.siliconflow.cn/v1")
    ),
    preset!(
        "openrouter",
        "OpenRouter",
        Api,
        None,
        (Chat, "https://openrouter.ai/api/v1", Openrouter)
    ),
    preset!(
        "opencode-go",
        "OpenCode Go",
        Api,
        None,
        (Chat, "https://opencode.ai/inference/go/openai/v1"),
        (Responses, "https://opencode.ai/inference/go/openai/v1"),
        (Messages, "https://opencode.ai/inference/go/anthropic")
    ),
    preset!(
        "mistral",
        "Mistral",
        Api,
        None,
        (Chat, "https://api.mistral.ai/openai/v1")
    ),
    preset!(
        "groq",
        "Groq",
        Api,
        None,
        (Chat, "https://api.groq.com/openai/v1"),
        (Responses, "https://api.groq.com/openai/v1")
    ),
    preset!(
        "perplexity",
        "Perplexity Agent API",
        Api,
        None,
        (Responses, "https://api.perplexity.ai/v1", Perplexity)
    ),
    preset!(
        "perplexity-orchestrator",
        "Perplexity Orchestrator",
        Api,
        None,
        (Chat, "https://api.perplexity.ai/orchestrator/v1"),
        (Responses, "https://api.perplexity.ai/orchestrator/v1"),
        (Messages, "https://api.perplexity.ai/orchestrator")
    ),
    preset!(
        "cohere",
        "Cohere",
        Api,
        None,
        (Chat, "https://api.cohere.ai/compatibility/v1")
    ),
    preset!(
        "together",
        "Together AI",
        Api,
        None,
        (Chat, "https://api.together.ai/v1"),
        (Responses, "https://api.together.ai/v1")
    ),
    preset!(
        "fireworks",
        "Fireworks AI",
        Api,
        None,
        (Chat, "https://api.fireworks.ai/inference/v1")
    ),
    preset!(
        "cerebras",
        "Cerebras",
        Api,
        None,
        (Chat, "https://api.cerebras.ai/v1")
    ),
    preset!(
        "nvidia",
        "NVIDIA NIM",
        Api,
        None,
        (Chat, "https://integrate.api.nvidia.com/v1")
    ),
    preset!(
        "magpie",
        "Magpie",
        Gateway,
        None,
        (Chat, MAGPIE),
        (Responses, MAGPIE),
        (Messages, MAGPIE),
        (Gemini, MAGPIE)
    ),
    preset!(
        "cc-switch",
        "CC Switch",
        Gateway,
        None,
        (Responses, CC_SWITCH),
        (Messages, CC_SWITCH),
        (Chat, CC_SWITCH),
        (Gemini, CC_SWITCH)
    ),
    preset!(
        "ollama",
        "Ollama",
        Local,
        None,
        (Chat, "http://127.0.0.1:11434/v1"),
        (Messages, "http://127.0.0.1:11434")
    ),
    preset!(
        "lm-studio",
        "LM Studio",
        Local,
        None,
        (Chat, "http://127.0.0.1:1234/v1")
    ),
    preset!(
        "vllm",
        "vLLM",
        Local,
        None,
        (Chat, "http://127.0.0.1:8000/v1")
    ),
    preset!(
        "llama-cpp",
        "llama.cpp",
        Local,
        None,
        (Chat, "http://127.0.0.1:8080/v1")
    ),
    preset!(
        "mlx",
        "MLX",
        Local,
        None,
        (Chat, "http://127.0.0.1:8080/v1")
    ),
];

pub(crate) fn preset(provider: &str, plan: Option<&str>) -> Option<&'static Preset> {
    PRESETS
        .iter()
        .find(|p| p.provider == provider && p.plan == plan)
}

pub(crate) fn describe() -> Value {
    json!({"type":"providers","version":1,"providers":PRESETS})
}

impl Preset {
    pub fn route(&self, api: Option<&Api>) -> Result<&Route> {
        match api {
            Some(api) => self
                .routes
                .iter()
                .find(|r| r.api == *api)
                .ok_or_else(|| "protocol is not configured for this provider and plan".into()),
            None => Ok(&self.routes[0]),
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Connection {
    provider: String,
    plan: Option<String>,
    api: Option<Api>,
    base_url: Option<String>,
    local: Option<bool>,
    #[serde(default)]
    allow_lan_http: bool,
    timeout_ms: Option<u64>,
    proxy_url: Option<String>,
    #[serde(default)]
    use_system_proxy: bool,
    ca_cert_path: Option<std::path::PathBuf>,
    headers: Option<std::collections::BTreeMap<String, String>>,
}

impl Connection {
    fn selected(&self) -> Result<Option<&'static Preset>> {
        let p = preset(&self.provider, self.plan.as_deref());
        if self.plan.is_some() && p.is_none() {
            return Err("unknown provider plan".into());
        }
        Ok(p)
    }

    fn endpoint(&self) -> Result<(Api, String, bool)> {
        if self.provider == "cc-switch" && self.api.is_none() {
            return Err("CC Switch requires an explicit api to select the correct route".into());
        }
        let preset = self.selected()?;
        let route = preset.map(|p| p.route(self.api.as_ref())).transpose()?;
        let api = self
            .api
            .clone()
            .or_else(|| route.map(|r| r.api.clone()))
            .ok_or("custom endpoints need an explicit api")?;
        let base = self
            .base_url
            .as_deref()
            .or_else(|| route.map(|r| r.base_url))
            .filter(|v| !v.is_empty())
            .ok_or("this provider needs an explicit baseUrl")?;
        let url = reqwest::Url::parse(base).map_err(|_| "invalid endpoint")?;
        let built_in_local = preset.is_some_and(|p| p.access != Access::Api);
        let local = self
            .local
            .unwrap_or(built_in_local && config::is_loopback(&url));
        if self.allow_lan_http && !local {
            return Err("allowLanHttp requires local: true".into());
        }
        let lan_allowed = self.allow_lan_http && config::is_lan_host(&url);
        if local
            && !config::is_loopback(&url)
            && !lan_allowed
            && (built_in_local || self.base_url.is_none())
        {
            return Err("anonymous local gateways require a loopback address".into());
        }
        config::endpoint_with_lan(base, local, self.allow_lan_http)?;
        let mut resolved = base.trim_end_matches('/').to_owned();
        if preset.is_some_and(|p| p.access == Access::Gateway) {
            if let Some(root) = resolved
                .strip_suffix("/v1")
                .or_else(|| resolved.strip_suffix("/v1beta"))
            {
                resolved = root.to_owned();
            }
            if api == Gemini {
                resolved.push_str("/v1beta");
            }
        }
        Ok((api, resolved, local))
    }
}

pub(crate) async fn resolve(
    mut doc: Value,
    handoff: bool,
    search_handoff: bool,
) -> Result<(
    config::Config,
    Option<config::SecretKey>,
    config::SearchCredentials,
)> {
    let mut conn: Connection = serde_json::from_value(doc.clone())?;
    let search: Option<crate::search::SearchConfig> = match doc.get_mut("search").map(Value::take) {
        None | Some(Value::Null) | Some(Value::Bool(false)) => None,
        Some(Value::Bool(true)) => {
            return Err("search configuration requires an object or false".into());
        }
        Some(value) => Some(serde_json::from_value(value)?),
    };
    if let Some(policy) = &search {
        policy.preflight(conn.selected()?)?;
    }
    let discover = conn.provider == "magpie"
        && (conn.api.is_none()
            || doc.get("contextWindow").is_none()
            || doc.get("maxTokens").is_none());
    let mut key = None;
    if discover {
        let (_, _, local) = conn.endpoint()?;
        let model = doc["model"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or("missing model")?;
        key = config::startup_key(handoff)?;
        if !local && key.is_none() {
            return Err("remote model discovery needs a gateway key".into());
        }
        let list = discovery::fetch(&conn, key.as_deref().map(|k| k.as_str())).await?;
        let row = list
            .iter()
            .find(|r| r.id == model)
            .ok_or("selected model is not advertised by Magpie")?;
        if conn.api.is_none() {
            conn.api = Some(
                row.recommended
                    .clone()
                    .ok_or("gateway has no native protocol preference, specify api")?,
            );
        }
        if doc.get("contextWindow").is_none() {
            doc["contextWindow"] = json!(row
                .context_window
                .ok_or("model does not advertise a context window")?);
        }
        if doc.get("maxTokens").is_none() {
            if row
                .max_tokens
                .zip(doc["contextWindow"].as_u64())
                .is_some_and(|(output, context)| output >= context)
            {
                return Err(
                    "gateway output cap leaves no input space, set a smaller maxTokens".into(),
                );
            }
            doc["maxTokens"] = json!(row
                .max_tokens
                .ok_or("model does not advertise max output tokens")?);
        }
    }
    let (api, base, local) = conn.endpoint()?;
    doc["baseUrl"] = json!(base);
    doc["api"] = json!(api);
    doc["local"] = json!(local);
    let mut config: config::Config = serde_json::from_value(doc)?;
    config.search = search.map(|policy| policy.resolve(&config)).transpose()?;
    config.validate()?;
    if !discover {
        key = config::startup_key(handoff)?;
    }
    let search_keys = config::startup_search_keys(search_handoff)?;
    Ok((config, key, search_keys))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_coding_plans_have_their_own_api_routes() {
        for (id, ordinary, plan) in [
            (
                "zai",
                "https://api.z.ai/api/paas/v4",
                "https://api.z.ai/api/coding/paas/v4",
            ),
            (
                "zhipu",
                "https://open.bigmodel.cn/api/paas/v4",
                "https://open.bigmodel.cn/api/coding/paas/v4",
            ),
            (
                "qwen-cn",
                "https://dashscope.aliyuncs.com/compatible-mode/v1",
                "https://coding.dashscope.aliyuncs.com/v1",
            ),
            (
                "volcengine",
                "https://ark.cn-beijing.volces.com/api/v3",
                "https://ark.cn-beijing.volces.com/api/coding/v3",
            ),
        ] {
            for (choice, expected) in [(None, ordinary), (Some("coding"), plan)] {
                let request: Connection = serde_json::from_value(
                    json!({"provider":id,"plan":choice,"api":"openai-completions"}),
                )
                .unwrap();
                let (api, base, local) = request.endpoint().unwrap();
                assert_eq!(api, Chat);
                assert_eq!(base, expected);
                assert!(!local);
                assert!(request.selected().unwrap().unwrap().access == Access::Api);
            }
        }
    }

    #[test]
    fn unresolved_or_incompatible_connections_fail_before_authentication() {
        for invalid in [
            json!({"provider":"zai","plan":"unknown"}),
            json!({"provider":"azure-openai"}),
            json!({"provider":"cc-switch"}),
            json!({"provider":"magpie","baseUrl":"http://gateway.invalid","local":true}),
            json!({"provider":"magpie","plan":"coding"}),
            json!({"provider":"anthropic","api":"openai-responses"}),
            json!({"provider":"custom","baseUrl":"https://example.org/v1"}),
            json!({"provider":"openai","local":true}),
        ] {
            let request: Connection = serde_json::from_value(invalid.clone()).unwrap();
            assert!(request.endpoint().is_err(), "{invalid}");
        }
    }
}
