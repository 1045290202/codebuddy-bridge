# codebuddy-bridge

把 CodeBuddy 变成一个 OpenAI 兼容的本地接口，让支持自定义 OpenAI 模型的客户端直接使用 CodeBuddy 的模型。

## 有什么用

- 本机运行，只监听 `127.0.0.1:8321`，请求转发给已登录的 CodeBuddy 账号
- 支持普通/流式对话、思考过程（`reasoning_content`）、token 用量和 OpenAI 工具调用
- 模型列表和默认模型实时跟随 CodeBuddy 账号，无需在配置里写死模型名
- 常驻系统托盘，支持开机自启动、状态查看、配置/日志打开、异常自动重启
- 自动从 GitHub Releases 检查更新（每天一次，也可右键托盘手动「检查更新」），支持直接下载安装包升级
- 安装包不包含 CodeBuddy CLI 本体，使用前需自行安装并登录 CodeBuddy CLI

## 怎么用

### 1. 安装

1. 确认本机已安装并登录 CodeBuddy CLI（`codebuddy --version` 可用）
2. 运行 `dist\CodeBuddyBridge-Setup-<version>.exe`，按向导完成安装（可勾选开机自启动、快捷方式）
3. 安装完成后右下角会出现托盘图标，右键可查看状态、复制 API 地址、打开配置/日志、重启服务、开关开机自启动

- 程序目录：`%LOCALAPPDATA%\Programs\codebuddy-bridge`
- 配置文件：`%LOCALAPPDATA%\codebuddy-bridge\codebuddy-bridge.toml`
- 日志文件：`%LOCALAPPDATA%\codebuddy-bridge\logs\bridge.log`
- 卸载：Windows「设置 → 应用」或安装目录下的 `uninst.exe`（会保留配置和日志）

### 2. 在客户端里接入

在支持自定义 OpenAI 模型的客户端中新建模型：

- Base URL：`http://127.0.0.1:8321/v1`
- API Key：默认不校验，随便填；如配置里设置了 `server.api_key` 则填该值
- Model：从模型列表中选择（客户端会请求 `/v1/models`），也可以留空或填 `default` 使用 CodeBuddy 当前默认模型

也可以直接用 HTTP 请求测试：

```pwsh
# 非流式
curl.exe -s http://127.0.0.1:8321/v1/chat/completions `
  -H "Content-Type: application/json" `
  -d '{"messages":[{"role":"user","content":"请只回复两个字：收到"}]}'

# 流式
curl.exe -N http://127.0.0.1:8321/v1/chat/completions `
  -H "Content-Type: application/json" `
  -d '{"stream":true,"messages":[{"role":"user","content":"你好"}]}'
```

### 3. 修改配置

安装版通过托盘菜单「打开配置文件」编辑 `%LOCALAPPDATA%\codebuddy-bridge\codebuddy-bridge.toml` 后，「重启服务」生效。各字段含义见示例文件 [config.example.toml](config.example.toml)，常用项：

- `server.listen`：监听地址，默认 `127.0.0.1:8321`
- `server.api_key`：访问口令，留空不校验
- `codebuddy.bin`：CodeBuddy 命令名或路径，默认自动查找 `codebuddy`

模型目录不需要配置，由 CodeBuddy 账号实时提供。

## 从源码运行

需要 Rust 1.85+：

```pwsh
cargo build --release
.\target\release\codebuddy-bridge.exe
```

打包 Windows 安装包（需要 NSIS）：

```pwsh
pwsh -File scripts\build-installer.ps1
```

协议与实现细节见 [docs/architecture.md](docs/architecture.md)。

## License

MIT
