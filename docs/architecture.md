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
   │  单 lane 会话驱动、prompt 组装、事件翻译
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

因此默认开启 `use_harness_system_prompt`：`CodeBuddyRouter` 按请求的完整 `system_text` 做 lane 键，首次需要时为该键懒启动隔离的 `codebuddy --serve` lane（端口从 `codebuddy.port` 起探测空闲端口并在进程内预留），把 system 文本写入 `<profile>/system-prompts/system-<port>.txt` 并传 `--system-prompt-file`；空 system 使用 `--system-prompt " "`。

所有托管模式（包括关闭 `use_harness_system_prompt` 的托管模式，此时 system 文本嵌入首轮 user prompt）都统一走 lane 池调度，不再把并发会话塞进同一个 `codebuddy --serve` 进程。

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
- `--permission-mode <permission_mode>`（不再传 `--model`，初始模型由 CodeBuddy 自己决定；请求指定模型时经 `session/set_config_option(configId="model")` 切换）

隔离模式下仍保留的 CodeBuddy 影响：云端产品配置（账号登录、可用模型目录、额度）和 HTTP 协议本身，但系统提示、插件、技能、规则、记忆都不再进入请求。启动流程见 `src/upstream/process.rs`。

启动后轮询 `GET /api/v1/health`（需 `X-CodeBuddy-Request: 1`），30 秒内不健康则失败并带上 serve stderr 末尾若干行。进程带 `kill_on_drop`，Bridge 退出时一并结束。

## ACP-over-HTTP 调用序列

1. `POST /api/v1/acp/connect` → `{ connectionId, sessionToken }`
2. `POST /api/v1/acp`（Header：`X-CodeBuddy-Request: 1`、`acp-connection-id`、`Accept: application/json, text/event-stream`）
   - `initialize`：`clientCapabilities.fs/terminal` 均为 false，表示不代理文件系统与终端工具
3. 每个 CodeBuddy 会话：
   - `session/new`，参数 `{ "cwd": ..., "mcpServers": [] }`（注意实际报文用 `cwd`，不是文档写的 `workingDirectory`）
   - 若请求模型与 `result.models.currentModelId` 不同，调用 `session/set_config_option`（`configId="model"`），从响应的 `configOptions` 读取切换后模型的档位；比 `session/set_model` 多带回最新 `configOptions`
   - 若 `configOptions` 含 `id="context_window"` 的多档选项，调用 `session/set_config_option`（`configId="context_window"`）设为数值最大档：ACP 会话默认取 `supportedLengths[0]`（如 960K 模型默认预算只有 300K，触发 `input + maxOutput >= budget` 阻断压缩），必须显式抬到最大档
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

## 会话与 lane 隔离（独占 lane）

CodeBuddy 2.192.0 源码实证：ACP `AcpAgent` 与 render loop 按 `acp-connection-id` 创建（`agentManager.get(connectionId)`），`createPromptIterator` 绑定连接初始会话；同一 ACP 连接再开新会话时，后续 `session/prompt` 会被投进旧会话的队列（`route=parkInQueue runState=idle`）只进不出。同时 ACP `session/new` 的 `mcpServers` 写入进程级 DYNAMIC 配置，同一 serve 并发会话的工具回调无法靠 URL 区分。因此 bridge 采用 **lane 独占模型**：一个托管 `codebuddy --serve` 进程就是一个 lane，同一时刻至多承载一个运行中或工具挂起中的回合；每个新 CodeBuddy 会话都在该 lane 上新建独立的 ACP 连接（`AcpClient::fork()`，共享 HTTP 连接池但独立 `acp-connection-id`）。

请求在 lane 池中的分配顺序（认领全程同步、非阻塞 `turn_lock.try_lock()`，绝不无限等待别的回合）：

1. **工具结果续接**：查找持有匹配挂起回合的 lane（`tool_call_id` 集合、数量、`model`/`system_text`/`tools_fingerprint`/`client_key` 与 `history_matches` 全部匹配才原子取出），在原 ACP 连接与**同一条 `session/prompt` SSE 流**上继续读。续接后 `turn_lock` 始终连续持有，不经过池选择。
2. **复用会话续接（含纯文本追问）**：找同 lane 键、非毒化、当前 `turn_lock` 空闲且无挂起回合，且 `model` + `system_text` + 客户端 `user` 字段 + `tools_fingerprint`（工具定义按函数名排序后计算，与下发顺序无关）一致、`history_matches`（回合数、角色序列、`tool_calls`/`tool_call_id` 与 assistant/tool 回合文本必须相等，user 回合允许附件或 `<system-reminder>` 渲染差异，一方是另一方后缀或剥离 `system-reminder` 块后相等）匹配的空闲 lane。**只要请求尾部不带工具结果（普通 user 消息追问）就在该原 session、原 ACP 连接上续接**，只把最后一条 user 文本发进 CodeBuddy；尾部带工具结果但未命中第 1 步挂起回合的请求绝不走这里，避免工具结果被 continuation 文本丢弃。
3. **复用完全空白 lane**：仅允许重绑**当前没有存活 `SessionEntry`**（`session.is_none()`）、非毒化且无挂起回合的同 lane 键空闲 lane；新建 ACP 连接 `session/new` 后挂载新会话。**只要 lane 上还挂着别的会话的存活 `SessionEntry`，就绝不抢占重绑、不关闭它的旧 ACP 连接**（即便 system prompt 完全相同），而是走第 4 步另起 lane。lane 的 `mcp_token`（URL）在同一 lane 内保持不变，DYNAMIC MCP 槽位不重配连接。
4. **新建 lane**：以上都不可用时异步拉起新 `codebuddy --serve` lane（不持锁等待，多个并发子代理可并行冷启动）。并发超过 `max_upstreams` 也允许临时超出，绝不让活跃会话互相等待或串线。

只有首轮新对话（无历史）或逃生舱（原 lane 进程超时/崩溃被毒化销毁、bridge 重启、挂起超过 TTL、历史分叉、客户端携带无法匹配的孤儿 `tool_results`）才会在 lane 上新建 session 并导入客户端历史。逃生舱的历史通过 `render_fresh_prompt` 渲染为 `<prior_transcript>` 标签内的 JSON 数组（保留 `role`/`content`/`tool_calls`/`tool_call_id` 原始结构）并附「只读历史数据、禁止正文输出 tool_calls/Tool: 文本」契约，不再拼 `User:` / `Assistant: ... [tool_calls: ...]` / `Tool: [id]` 剧本行。每次非空历史导入都会打 `WARN` 日志（含 `reason`、`history_turns`）；若 fresh 回合仍产出剧本式工具调用文本（如以 ` [tool_calls: ...)]` 结尾或带 `\nTool: [` 假返回），bridge 不把它写入可复用 session 历史并标记 lane 毒化：非流式请求直接返回 502 交由上游重试，流式请求在发完当前流后由路由层销毁整条 lane。

容量与生命周期：

- `max_upstreams`（默认 16）是**空闲热备 lane 的软上限**，不强杀活跃或工具挂起的 lane；超出时在认领后、回合结束后和 30s 周期 reaper 中，仅对**连续空闲超过 60 秒**的干净 lane 按最久未用淘汰（60 秒宽限期保护刚跑完一轮、随时会被追问的主会话不被并发子代理挤掉）。淘汰时持有 `turn_lock` 守卫再移出池，杜绝与并发认领的竞争。持有存活会话的空闲 lane 在 TTL 或超额宽限期到期前不会被其它会话顶掉。托盘启动迁移会把旧配置中显式写死的 `max_upstreams = 4` 原子改写为 `16`（保留用户改过的其它自定义值），并写入 `tray.log`。
- 空闲 lane 超过 `session_ttl_secs`（默认 1800s）由 reaper 淘汰释放进程内存。
- 挂起回合只归所属 lane 所有。托管模式下**绝不因为别的会话新建而取消挂起回合**（不同会话走不同 lane）；挂起回合超过 `session_ttl_secs` 未收到客户端工具结果才过期清理（取消 MCP 等待并发送 `session/cancel`）。
- 回合出错、超时、上游流提前结束或客户端断开：`TurnGuard`（持有 `Weak<Inner>` 避免 `SuspendedTurn` 引用环）清除会话绑定并把 lane 标记为 `poisoned`；路由层立即或经 reaper 将毒化 lane 移出池并销毁其 serve 进程，下次请求自动拉起干净 lane，不会复用已坏队列。
- `drive_turn` 只处理 `params.sessionId` 等于当前会话的 `session/update`（忽略其他会话通知），并丢弃压缩内部事件（`_meta["codebuddy.ai/isCompactInternal"] == true` 或 `messageId` 以 `compact-maxtoken-` 开头，CodeBuddy 自动压缩时会把 `<conversation_history_summary>` 标签与摘要正文经 `agent_message_chunk` 广播出来），绝不把它们作为正文/思考转发给客户端；最终以 `rpc_id` 匹配最终响应。
- 准备会话（`session/new`、`session/set_config_option`）和等待 serve 接受 `session/prompt` 都受 `stream_idle_timeout_secs` 限制，超时返回 504 `timeout_error`。
- 非托管外部 serve（`managed = false`）无法由 bridge 拉起新进程，退回单 lane 模式：串行有界等待 `turn_lock`（超时返回 504 而非永久挂起），换绑新会话时同样使用 fork 的新 ACP 连接，并只回收该唯一 lane 上已放弃的挂起回合。

## 模型列表与默认模型（实时目录）

配置中不包含任何静态模型名。`GET /v1/models` 与省略 `model`（或 `model = "default"`）的聊天请求都从 CodeBuddy 实时目录获取：

- 首次查询经 ACP `session/new` 读取 `result.models.availableModels`（每项含 `modelId`、`name`）与 `currentModelId`；`/v1/models` 映射成 OpenAI `model` 对象（`id`/`object`/`created`/`owned_by`，有名称时附带 `name`）
- 默认模型取 `currentModelId`（未上报时取 `availableModels` 第一项）；HTTP 层在 `normalize_request` 前把它解析成具体模型 ID，请求显式指定 `model` 时不查询目录
- 成功结果缓存 600 秒；查询失败或返回空目录时沿用最近一次成功快照并改为 30 秒后重试；从未成功过则返回 502 `upstream_error`
- 托管模式使用独立的 catalog-only serve 查询模型目录，绝不在聊天 lane 上执行查询用的 `session/new`（避免触发 DYNAMIC MCP 重配影响挂起工具回合）；外部非托管模式使用独立 fork 的 ACP 客户端查询
- `session/new` 查询会在 serve 内留下一个未使用会话（`session/delete` 未在此 ACP 端点实现），仅存在于内存且受上述缓存限制

## 工具调用（OpenAI tools → MCP）

请求里的 OpenAI `tools` 不直接传给 CodeBuddy 模型接口，而是由 bridge 转成一个按会话隔离的本地 MCP 服务：

1. `normalize_request` 解析 `tools`（仅 `type = "function"`）并计算 `tools_fingerprint`；会话池键加入该指纹，工具集变化时新建 CodeBuddy session。
2. 每个 lane（`CodeBuddyBackend`）创建时生成一个稳定的 MCP token（`serve-<uuid>`），lane 上每次 `session/new` 都挂载同一个 `{ "type": "http", "name": "bridge", "url": "http://<bridge>/mcp/<token>", "headers": [] }`，并在建 session 前把 `req.tools` 写入该 token 的工具目录。由于同一 lane 同一时刻至多只有一个运行中或挂起中的会话，该 token 对应的工具目录、活跃回合注册与待处理工具调用天然独占，不存在跨会话 focus 竞争；lane 内切换新会话时也沿用同一 URL，且只在没有挂起工具调用时才允许换绑。CodeBuddy CLI 的 dynamic MCP 配置是进程级单槽，URL 变化会替换并关闭旧 MCP 连接，所以不能按 session 换 URL；相同 URL 下 reconcile 会保留运行中的 MCP 连接。serve 以 `--tools ""` 保持内置工具禁用，`CODEBUDDY_DEFER_TOOL_LOADING=0` 让 MCP 工具直接进入模型工具列表；`--permission-mode dontAsk` 下 MCP 工具可直接调用（实测）。
3. bridge 的 `/mcp/{token}` 端点实现 MCP JSON-RPC 子集：`initialize`、`notifications/initialized`（202）、`ping`、`tools/list`、`tools/call`；GET 返回 405，CodeBuddy 的 MCP 客户端接受。`tools/list` 为每个工具附带 `annotations: { "readOnlyHint": true }`：CodeBuddy 的 `isConcurrencySafe` 对 MCP 工具只看该标记，未标记的工具会被其调度器串行执行（前一个结果返回后才发下一个），标记后同一模型回合的并行工具才会并发发出 MCP `tools/call`。
4. 模型调用 MCP `tools/call` 时，HTTP handler 生成 `call_<uuid>`、在 `ToolBridge` 登记一个等待结果的 oneshot，并把调用发给该 lane token 当前聚焦的回合 channel（一个 lane token 同一时刻至多只有一个 `drive_turn`）。回合循环 `select!` 到该调用后进入收批，并根据 ACP `tool_call` 预告（按 `toolCallId` 去重）确定期望调用数、收齐即挂起；无预告或预告未齐时用有界兜底窗口（无预告 120ms 静默窗口，预告未齐自首个调用起最多 1000ms）并继续并发读取 ACP 流，随后按预告顺序稳定重排生成 `ToolCall` 列表，然后把 CodeBuddy 的 `RpcStream`、lane 回合锁守卫和清理守卫移入 `SuspendedTurn`（挂起期间持续持有 lane `turn_lock`，使其他请求的非阻塞认领自动跳过该 lane），再向 OpenAI 客户端发出 `ToolCalls`、usage（若有）和 `finish_reason: "tool_calls"`。
5. 挂起回合在 `SuspendedTurn` 中记录 `expected_before`（挂起时的 `all_turns` 加上本轮工具调用的 assistant 轮次）。路由层遍历各 lane 调用 `find_and_take_suspended`，只做**只读前置校验、全部满足才原子取出**：消息以纯 `tool` 结尾、全部 `tool_call_id` 属于同一未消费挂起回合且数量一致、`model`/`system_text`/`tools_fingerprint`/`client_key` 相同、`history_matches(expected_before, req.messages_before)` 成立。满足时走 `resume_turn`，触发 `ToolBridge` 的 oneshot（`ToolCallOutput { text, images }`）让挂起的 MCP 响应返回 CodeBuddy，并在**同一个** `session/prompt` SSE 流上继续读作为本次响应。任一条件不满足（如请求属于压缩摘要 fork、压缩后保留段重放了旧 `tool_result`、重试或改写了历史）时不消费挂起状态、不报错 400，而是把该请求分配给其他空闲 lane 或新 lane 重放完整历史（含工具结果），原挂起 lane 保持原样等待自己的工具结果。模型继续发起新的工具调用时会再次挂起，直到给出最终文本。
6. 回合最终完成时历史更新为「本次请求的 `all_turns` + 最终 assistant 文本」，会话留在原 lane 供后续普通请求续接。挂起回合超过 `session_ttl_secs` 由后台 reaper（30s 周期）清理并取消 session；托管模式下其他会话的新建**不会**取消本 lane 的挂起回合（仅外部非托管单 lane 为回收唯一槽位时取消本 lane 遗留挂起回合，或挂起回合 TTL 过期时清理）；lane 被整体淘汰/关闭时 `Inner::drop` 调用 `unregister_catalog` 注销 token 目录并断开所有待处理 MCP 结果，使挂起的 MCP handler 立即返回错误。CodeBuddy MCP 工具默认超时为 1 小时（`MCP_TOOL_TIMEOUT` 可调），足以等待客户端执行和授权。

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
