# 架构与协议细节

## 桌面壳（Windows）

- `codebuddy-bridge-tray.exe`（`src/bin/codebuddy-bridge-tray.rs`）是托盘管理器：读取/生成 `%LOCALAPPDATA%\codebuddy-bridge\codebuddy-bridge.toml`，以 `--config` 启动并托管 `codebuddy-bridge.exe`（无窗口、日志追加到 `logs\bridge.log`），托盘菜单提供状态查看、复制 API 地址、打开配置/日志、重启、开机自启动（HKCU Run）与退出。
- 桥接进程被放入 `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` 的 Job Object：托盘退出或崩溃时会连带结束桥接进程及其 `codebuddy --serve` 子进程；桥接进程异常退出时托盘延迟 2.5 秒自动重启，60 秒内连续快速失败超过 3 次则停止重试。
- 单实例通过命名互斥量 `Local\CodeBuddyBridgeTray` 保证。
- `installer/codebuddy-bridge.nsi` 生成按用户安装的 NSIS 安装包（`scripts/build-installer.ps1`），安装桥接与托盘两个 exe、图标、默认配置模板、开始菜单/桌面快捷方式和自启动项；不打包 CodeBuddy CLI。

## 组件

```
OpenAI 客户端
   │  POST /v1/chat/completions (JSON / SSE)
   ▼
axum HTTP 层 (src/server.rs)
   │  ChatRequest
   ▼
CodeBuddyBackend (src/backend/codebuddy.rs)
   │  会话池、prompt 组装、事件翻译
   ▼
AcpClient (src/upstream/acp.rs)
   │  HTTP + SSE: /api/v1/acp/connect、/api/v1/acp
   ▼
codebuddy --serve（src/upstream/process.rs 托管，或外部启动）
   │
   ▼
CodeBuddy 模型服务
```

`AgentBackend` trait（`src/backend/mod.rs`）把「回复一个 OpenAI chat 请求」抽象为事件流 `Started / TextDelta / ReasoningDelta / Usage / Done`，后续可增加 ACP stdio 或 headless `stream-json` 等其它后端而不改 HTTP 层。

### 按 system prompt 路由（`backend/router.rs`）

CodeBuddy 2.186.0 的 `codebuddy --serve` 里，系统提示只能在进程级用 `--system-prompt` / `--system-prompt-file` 设置：ACP `session/new` 的 schema 虽然带 `systemPrompt` 字段，但 `AcpAgent.newSession()` 并不读取它，实测传 `{mode:"override", content:[...]}` 无效果；把 harness 的 system 文本塞进用户消息也会被模型当作普通用户文本（实测模型可能明确拒绝把它当系统提示）。

因此默认开启 `use_harness_system_prompt`：`CodeBuddyRouter` 按请求的完整 `system_text` 做键，首次出现时懒启动一个独立的 `codebuddy --serve` 实例（端口从 `codebuddy.port` 起找空闲端口），把 system 文本写入 `<profile>/system-prompts/system-<port>.txt` 并传 `--system-prompt-file`；空 system 使用 `--system-prompt " "`。实例缓存复用，超出 `max_upstreams` 按最近使用淘汰；每个实例内部仍使用原有的 ACP client / session 池 / 事件翻译。

同一客户端多次请求的 system 内容通常保持一致（可能拆成多个 text part，实测约 1.3 万字符），因此一般一个实例即可服务该客户端的全部会话；请求里的 `tools` 数组在此模式下被忽略。非 managed 模式（外部 serve）或关闭该开关时退回单 serve，并把 system 文本以 `[System Instructions]` 块嵌入首轮 user prompt。

## 托管 serve 的启动参数

`codebuddy.bin` 在 Windows 上解析规则：优先同目录 `node.exe` + CLI 包内的 `bin/codebuddy` 脚本直启（进程树干净，可直接 kill），找不到再退回 `cmd /C <cmd 文件>`。

启动 `codebuddy --serve` 时固定附带：

- `--auth none`，只绑 `127.0.0.1`，仅本机可访问
- `--tools ""`（`disable_tools = true` 时）禁用全部内置工具
- `--strict-mcp-config --mcp-config {}` 忽略用户/项目/插件 MCP
- `--no-session-persistence`（`persist_sessions = false` 时）不写 `~/.codebuddy/projects`
- 隔离模式（`isolated_profile = true` 时）：
  - `CODEBUDDY_CONFIG_DIR=<profile_dir>`：独立配置目录，不含用户插件、技能、规则、记忆；登录信息仍从 Windows 凭据管理器读取
  - `--setting-sources none`：日志显示 `Setting sources: none (clean environment isolation)`，不加载 user/project/local 设置
  - `--system-prompt` / `--system-prompt-file`（`strip_builtin_prompt = true` 时）：替换整个 CodeBuddy 内置系统提示；单 serve 模式用 `--system-prompt`（空/空白配置用单空格），路由模式用每个请求自己的 `--system-prompt-file`。实测空字符串 `""` 会被 CLI 当作未设置并回退默认提示（约 3750 tokens），单空格 `" "` 才是空系统提示（`systemPrompt: 0`）；一次普通 turn 的 prompt 从约 3740 tokens 降到 73/61 tokens
  - `CODEBUDDY_SKIP_BUILTIN_MARKETPLACE=1`：跳过内置插件市场
  - 默认会话目录为 `<profile_dir>/workdir`，避免读取工作区里的 `CODEBUDDY.md`、规则或项目配置
- 环境变量：`CODEBUDDY_DISABLE_AUTO_MEMORY=1`、`CODEBUDDY_MEMORY_ENABLED=0`、`CODEBUDDY_MEMORY_EXTRACTION_DISABLED=1`、`CODEBUDDY_MEMORY_RELEVANCE_DISABLED=1`、`CODEBUDDY_CODE_DISABLE_BACKGROUND_TASKS=1`、`CODEBUDDY_DEFER_TOOL_LOADING=0`（关闭延迟工具加载，使会话挂载的 MCP 工具直接可见，不经 ToolSearch/DeferExecuteTool）
- `--permission-mode <permission_mode>`（不再传 `--model`，初始模型由 CodeBuddy 自己决定；请求指定模型时经 `session/set_model` 切换）

隔离模式下仍保留的 CodeBuddy 影响：云端产品配置（账号登录、可用模型目录、额度）和 HTTP 协议本身，但系统提示、插件、技能、规则、记忆都不再进入请求。启动流程见 `src/upstream/process.rs`。

启动后轮询 `GET /api/v1/health`（需 `X-CodeBuddy-Request: 1`），30 秒内不健康则失败并带上 serve stderr 末尾若干行。进程带 `kill_on_drop`，Bridge 退出时一并结束。

## ACP-over-HTTP 调用序列

1. `POST /api/v1/acp/connect` → `{ connectionId, sessionToken }`
2. `POST /api/v1/acp`（Header：`X-CodeBuddy-Request: 1`、`acp-connection-id`、`Accept: application/json, text/event-stream`）
   - `initialize`：`clientCapabilities.fs/terminal` 均为 false，表示不代理文件系统与终端工具
3. 每个 CodeBuddy 会话：
   - `session/new`，参数 `{ "cwd": ..., "mcpServers": [] }`（注意实际报文用 `cwd`，不是文档写的 `workingDirectory`）
   - 若请求模型与 `result.models.currentModelId` 不同，调用 `session/set_model`
   - `session/prompt`，参数 `{ "sessionId": ..., "prompt": [{ "type": "text", ... }, { "type": "image", "data": ..., "mimeType": ... }] }`
4. HTTP 响应本身是 SSE：`event: message` + `data: <JSON-RPC 消息>`，包含 `session/update` 通知和最后一个与请求 `id` 对应的响应

## 请求归一化与 prompt 组装

- `system` / `developer` 消息按顺序合并为 `system_text`；内容数组里的多个 text part 之间用换行连接（常见第二段以 `# Session-specific guidance` 开头，不补换行会粘连）
- 其余消息保留为 `ChatTurn { role, text }`；内容数组里的 `text` 拼接，`image_url` 的 data URL 解析为 `ImagePart` 并在文本历史里写占位符 `[image:<mime>:<hash16>]`，保证下一轮前缀匹配稳定
- 最后一条必须是 `user` 或 `tool`（连续工具结果），否则 400。`tool_results` 只在消息列表以连续 `tool` 消息结尾时提取；只要末尾是 `user`（包括工具结果后的用户插话、追问或 harness 内部压缩摘要指令），一律保留完整 `messages_before` 走 `start_turn`（复用历史匹配的池会话或新建会话重放），绝不把 user 文本拼进工具结果字符串里
- `tool` 消息内容数组里的 `image_url` data URL 解析为 `ImagePart` 存入 `ToolResult.images`，随 MCP `tools/call` 响应以 `{ "type": "image", "data", "mimeType" }` 块转发给 CodeBuddy（CodeBuddy 会把它转成 `image_url` 送给模型）；文本历史里仍保留占位符
- 新会话的 prompt：
  - 路由模式（`embed_system_prompt = false`）：system 已是真实系统提示，无历史时直接发最后一条 user；有历史时发 `[Conversation History] ... [Current User Message] ...`；若请求携带未经挂起续接的尾部 `tool_results`（如压缩后保留段重放了工具结果），会把这些工具结果一并渲染为 `Tool:` 轮次并以 `[Current Instruction]` 收尾（不重复输出 `last_user`），`prepare` 也不复用池会话以免漏发工具结果
  - 回退模式（`embed_system_prompt = true`）：无历史且 `system_text` 非空时发 `[System Instructions] ... [User Message] ...`；有历史时把 system 块放在历史前
- 复用会话的 prompt：只发最后一条 user 的文本与图片，CodeBuddy 原生历史续接

## 会话池

- 键：`model` + `system_text` + 客户端 `user` 字段 + `tools_fingerprint`（工具定义按函数名排序后计算，与下发顺序无关）+ `messages_before`
- 匹配成功：跳过正在挂起工具回合的 session（`suspended` 标记），拿该 session 的 turn 锁后二次校验历史；精确相等优先，否则走兼容匹配：回合数、角色序列、`tool_calls`/`tool_call_id` 与 assistant/tool 回合文本必须相等，user 回合允许因客户端每轮重渲染附件或 `<system-reminder>` 上下文块造成的差异（一方是另一方后缀，或剥离 `system-reminder` 块后相等）
- 匹配失败：先取消本后端所有已放弃的挂起工具回合（释放 serve 的 prompt 槽位并发送 `session/cancel`），再 `session/new`（并按需 `session/set_model`）后新建，把请求历史记为初始 `history`
- 成功结束后 `history = 本次 all_turns + assistant 文本`
- 出错、refusal 或客户端断开：移除该 session，并异步发送 `session/cancel` 通知
- TTL（默认 1800s）与数量上限（默认 64）按最近使用时间淘汰
- 准备会话（池匹配、`session/new`、`session/set_model`）和等待 serve 接受 `session/prompt` 都受 `stream_idle_timeout_secs` 限制，超时返回 504 `timeout_error`

## 模型列表与默认模型（实时目录）

配置中不包含任何静态模型名。`GET /v1/models` 与省略 `model`（或 `model = "default"`）的聊天请求都从 CodeBuddy 实时目录获取：

- 首次查询经 ACP `session/new` 读取 `result.models.availableModels`（每项含 `modelId`、`name`）与 `currentModelId`；`/v1/models` 映射成 OpenAI `model` 对象（`id`/`object`/`created`/`owned_by`，有名称时附带 `name`）
- 默认模型取 `currentModelId`（未上报时取 `availableModels` 第一项）；HTTP 层在 `normalize_request` 前把它解析成具体模型 ID，请求显式指定 `model` 时不查询目录
- 成功结果缓存 600 秒；查询失败或返回空目录时沿用最近一次成功快照并改为 30 秒后重试；从未成功过则返回 502 `upstream_error`
- 路由模式优先复用已有 serve 实例（不额外拉起进程），没有实例时才通过空 system prompt 键启动一个；单 serve 模式直接复用现有 ACP 连接
- `session/new` 查询会在 serve 内留下一个未使用会话（`session/delete` 未在此 ACP 端点实现），仅存在于内存且受上述缓存限制

## 工具调用（OpenAI tools → MCP）

请求里的 OpenAI `tools` 不直接传给 CodeBuddy 模型接口，而是由 bridge 转成一个按会话隔离的本地 MCP 服务：

1. `normalize_request` 解析 `tools`（仅 `type = "function"`）并计算 `tools_fingerprint`；会话池键加入该指纹，工具集变化时新建 CodeBuddy session。
2. 每个 `CodeBuddyBackend`（即每个 serve 实例）创建时生成一个稳定的 MCP token（`serve-<uuid>`），同一 serve 上所有 session 的 `session/new` 都挂载同一个 `{ "type": "http", "name": "bridge", "url": "http://<bridge>/mcp/<token>", "headers": [] }`，并在建 session 前把 `req.tools` 写入该 token 的工具目录。CodeBuddy CLI 的 dynamic MCP 配置是进程级单槽，URL 变化会替换并关闭旧 MCP 连接，所以不能按 session 换 URL；相同 URL 下 reconcile 会保留运行中的 MCP 连接。serve 以 `--tools ""` 保持内置工具禁用，`CODEBUDDY_DEFER_TOOL_LOADING=0` 让 MCP 工具直接进入模型工具列表；`--permission-mode dontAsk` 下 MCP 工具可直接调用（实测）。
3. bridge 的 `/mcp/{token}` 端点实现 MCP JSON-RPC 子集：`initialize`、`notifications/initialized`（202）、`ping`、`tools/list`、`tools/call`；GET 返回 405，CodeBuddy 的 MCP 客户端接受。
4. 模型调用 MCP `tools/call` 时，HTTP handler 生成 `call_<uuid>`、在 `ToolBridge` 登记一个等待结果的 oneshot，并把调用发给当前聚焦的回合 channel（同一 token 可能同时有多个等待中的 `drive_turn`，每个回合收到上游事件时都会重新聚焦自己，serve 一次只执行一个 prompt）。回合循环 `select!` 到该调用后，再等 80ms 收集并行调用，生成 `ToolCall` 列表，然后把 CodeBuddy 的 `RpcStream`、回合锁和清理守卫移入 `SuspendedTurn`（按工具调用 ID 建索引），再向 OpenAI 客户端发出 `ToolCalls`、usage（若有）和 `finish_reason: "tool_calls"`。
5. 挂起回合在 `SuspendedTurn` 中记录 `expected_before`（挂起时的 `all_turns` 加上本轮工具调用的 assistant 轮次）。下一请求到达时，`find_and_take_suspended` 只做**只读前置校验、全部满足才原子取出**：消息以纯 `tool` 结尾、全部 `tool_call_id` 属于同一未消费挂起回合且数量一致、`model`/`tools_fingerprint`/`client_key` 相同、`history_matches(expected_before, req.messages_before)` 成立。满足时走 `resume_turn`，触发 `ToolBridge` 的 oneshot（`ToolCallOutput { text, images }`）让挂起的 MCP 响应返回 CodeBuddy，并在**同一个** `session/prompt` SSE 流上继续读作为本次响应。任一条件不满足（如请求属于压缩摘要 fork、压缩后保留段重放了旧 `tool_result`、重试或改写了历史）时不消费挂起状态、不报错 400，直接走 `start_turn` 新建会话完整渲染历史（含工具结果），并由 `prepare` 取消遗留挂起回合释放 serve 串行 prompt 槽位。模型继续发起新的工具调用时会再次挂起，直到给出最终文本。
6. 回合最终完成时历史更新为「本次请求的 `all_turns` + 最终 assistant 文本」，会话继续留在池中供后续普通请求复用。挂起回合超过 `session_ttl_secs` 由后台 reaper（30s 周期）清理并取消 session；新建 session（匹配失败走新回合）前会取消本后端遗留的挂起回合，避免已放弃的回合占住 serve 的 prompt 槽位、让后续 prompt 永久排队；`SuspendedTurn` 被丢弃时清理守卫会发送 `session/cancel` 并让挂起 MCP 调用返回错误。CodeBuddy MCP 工具默认超时为 1 小时（`MCP_TOOL_TIMEOUT` 可调），足以等待客户端执行和授权。

## 事件映射

| ACP 事件 | OpenAI 输出 |
| --- | --- |
| `agent_message_chunk.content.text` | `choices[0].delta.content` |
| `agent_thought_chunk.content.text` | `choices[0].delta.reasoning_content` |
| `usage_update._meta.usage`（按 `codebuddy.ai/messageId` 去重求和） | `usage.prompt_tokens/completion_tokens/total_tokens` |
| 最终 `result.stopReason` + `_meta["codebuddy.ai/finishReason"]` | `finish_reason`（`stop` / `length` / `content_filter` / `tool_calls`） |
| MCP `tools/call`（挂起回合） | `choices[0].delta.tool_calls` / 非流式 `message.tool_calls`，`finish_reason: "tool_calls"` |
| `interruption_request` | 自动以 `decision: "deny"` 调 `_codebuddy.ai/resolveInterruption` 并继续 |

流式响应：先发 `role: "assistant"` 分片，随后内容/思考分片；工具调用时每个调用发一条带 `id`/`type`/`function.name`/`function.arguments` 的 `delta.tool_calls` 分片（`index` 从 0 递增）；结束时发带 `finish_reason` 的分片；`stream_options.include_usage = true` 时再发一条 `choices: []` 的 usage 分片；最后 `data: [DONE]`。流中途出错会发一条 `data: {"error": {...}}` 后跟 `[DONE]`。

## 错误映射

CodeBuddy 的 ACP 会把模型错误包成 `stopReason: "refusal"`，错误详情放在 `_meta["codebuddy.ai/errorMessage"]`（JSON 序列化的 `{code, message, data:{statusCode, details, category}}`）：

- `data.statusCode = 400` 或 `code = -32602` → HTTP 400 `invalid_request_error`（如未知模型）
- `data.statusCode = 429` 或 `category = quota` → HTTP 429 `rate_limit_error`
- 其它 refusal → HTTP 502 `upstream_error`
- 上游连不上 / 流提前结束 → 502；等待事件超过 `stream_idle_timeout_secs` → 504

## 非流式与流式路径

- 非流式：消费完整事件流后拼出 `chat.completion`
- 流式：先等后端第一个事件（`Started`，表示 prompt 已被上游接受），拿到后立即返回 SSE 头；若首个事件是错误则返回对应 HTTP 状态码与 OpenAI 错误体
