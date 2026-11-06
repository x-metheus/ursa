---
status: accepted
---

# Provider 与路由分开配置，火山 Agent Plan 只是一个 provider

服务端原先用三组独立的 URL、API key 和 model 描述听写、文本和合成，并用 URL 子串猜火山协议。这会把同一把凭据复制到每个能力，也无法在同一个部署里注册多个供应商。现在配置分两层：`URSA_PROVIDER_<NAME>_*` 注册一个凭据与协议族（`KIND` 默认 `openai`，`volc_agent_plan` 是火山 Agent Plan 语音协议）；`URSA_TRANSCRIBE_*`、`URSA_TEXT_*`、`URSA_SYNTHESIZE_*`、`URSA_CORRECTION_*` 是路由，引用 provider、URL 和模型。适配器只看 `KIND`，不再嗅探主机名。

## Consequences

- 新增一个 provider 只需加一把 key；同一 provider 的多个路由共用凭据。
- 换文本供应商不影响语音路由；纠错是可选文本路由，provider 与 URL 默认沿用文本路由。
- 旧的三组 `*_API_KEY` 删除；启动缺项会报新的 provider/route 变量名。
