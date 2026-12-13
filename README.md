# dsh-worker

> 非官方项目：与 DeepSeek 无隶属关系。实现依赖 dsh 桌面版的 `--expose-internals` 与 `app.asar` 内部路径，dsh 升级后可能失效。

Hermes Agent 插件：把编程任务派给 DeepSeek Harness（下称 dsh）作为异构子代理执行。

Hermes 负责派活、审批、收结果；dsh 用自己的 agent 循环动手改代码、跑测试。任务在后台执行，完成或失败后结果自动发回派发它的会话。

## 特性

- **受管会话**：一次任务 = 一个独立 dsh 进程 + 一个 ACP 会话，可新建，也可用 `session_id` 续接之前的持久化会话（上下文延续）。
- **取消控制**：`dsh_cancel` 发送 `session/cancel`，取消优先于结果竞态，最终结算状态可查。
- **审批桥**：dsh 执行敏感操作时发 `session/request_permission`，插件把它转成一条 Hermes 审批请求，走和手动审批完全相同的通道（本会话允许 / 始终允许 / 拒绝）。
- **严格结果验收**：只认「正常结束 + 正文非空」为成功；其余按 `stage + category`（startup / prompt / teardown × limit / product-error / invalid-result / process / unknown）输出结构化失败诊断，便于排查。
- **完成通知**：任务结算后把结果注入回派发会话（需开启 `allow_gateway_injection`）。
- **并发上限**：默认同时最多 3 个 dsh 进程。
- **分层 teardown**：session/close → 关 stdin → terminate → kill。

## 前置要求

- Hermes Agent（自带插件机制，插件通过 `register(ctx)` 注册工具）。
- Windows。dsh 桌面版是 Electron 应用，插件通过 `ELECTRON_RUN_AS_NODE=1` 把它的 `cli.js` 当 Node 入口启动（当前只在 Windows 上验证）。
- 已安装 dsh 桌面版，并在 dsh 中准备好一个用于派活的 profile（默认名 `hermes-worker`）。

## 安装

用 Hermes 插件安装器（推荐）：

```bash
hermes plugins install 147ml/dsh-worker-for-hermes
# 锁定提交时加：--ref <40 位 commit sha>
```

或手动安装：

1. 把本目录放到 `$HERMES_HOME/plugins/dsh-worker`。
2. 在 Hermes config 中启用插件并允许注入：

```yaml
plugins:
  enabled:
    - dsh-worker
  entries:
    dsh-worker:
      allow_gateway_injection: true
```

3. 重启网关（插件在启动时加载）。

## 配置

| 环境变量 | 说明 | 默认 |
| --- | --- | --- |
| `DSH_INSTALL_DIR` | dsh 桌面版安装目录 | `%LOCALAPPDATA%\Programs\DeepSeek Harness` |
| `HERMES_HOME` | Hermes 主目录（任务状态快照写到 `cache/dsh-worker/`） | 系统推导 |

插件内常量（`tools.py`）：

| 常量 | 说明 | 默认 |
| --- | --- | --- |
| `DEFAULT_TIMEOUT` / `MAX_TIMEOUT` | 任务默认 / 最大超时（秒） | 86400 |
| `MAX_CONCURRENT` | 同时运行的 dsh 进程上限 | 3 |
| `REASONING_EFFORT` | 每个会话显式设置的思考档位 | `max` |

插件配置（`plugins.entries.dsh-worker`）：

| 键 | 说明 | 默认 |
| --- | --- | --- |
| `allow_gateway_injection` | 允许插件把任务结果注入回派发会话 | `false` |

## 工具

### `dsh_delegate`

派一个编程任务给 dsh，在后台执行，立即返回 `task_id`。

| 参数 | 必填 | 说明 |
| --- | --- | --- |
| `goal` | 是 | 任务目标、验收标准、期望产出位置 |
| `context` | 否 | 背景与约束；dsh 看不到 Hermes 会话历史，需自包含 |
| `cwd` | 否 | 工作目录（绝对路径），dsh 被限制在此目录内写入 |
| `timeout_s` | 否 | 超时秒数，默认 86400 |
| `profile` | 否 | dsh profile 名，默认 `hermes-worker` |
| `session_id` | 否 | 传之前的会话 id 则续接；续接时建议同时传该会话创建时的 `cwd` |
| `wait` | 否 | true = 阻塞等跑完再返回（长时间编译不要用） |

### `dsh_status`

查任务进度与结果；`task_id` 留空列出所有在跑的任务。

### `dsh_cancel`

取消一个运行中的任务（`session/cancel`），取消优先于结果。

## 工作原理

插件与 dsh 之间走 ACP（Agent Client Protocol），stdio 上是换行分隔的 JSON-RPC 帧：

- 启动：`DeepSeek Harness.exe --expose-internals <app.asar>/dsh/node_modules/@deepseek-ai/dsh-desktop-host/lib/cli.js --profile <name>`（`ELECTRON_RUN_AS_NODE=1`）。
- 会话：`session/new` 或 `session/resume`（resume 必须带创建时的绝对 cwd）。
- 流式收集：`session/update` 通知里的 `agent_message_chunk` / `agent_thought_chunk` / `tool_call` 事件。
- 审批：`session/request_permission` 是 server→client 请求，插件同步回 `allow-once` / `reject-once`。
- 结束：`stopReason == "end_turn"` 且正文非空才算成功。

实现参照 dsh 官方 subagent provider（`@deepseek-ai/dsh-subagent-claude-code`）的治理模式。

## 安全边界

- dsh 在 `cwd` 内可以读写文件、执行命令；派任务前确认工作目录范围，建议在独立的工作副本或 worktree 中运行。
- 审批桥把 dsh 的敏感操作转成 Hermes 审批请求；选择「始终允许」会按合成命令的 pattern 前缀写入 allowlist，后续同类操作不再询问。
- 开启 `allow_gateway_injection` 表示信任插件把 dsh 的输出注入回会话。

## 已知限制

- dsh 看不到 Hermes 会话历史，`goal` 和 `context` 必须自包含。
- 每个任务是独立 Electron 进程，内存占用较大，因此有并发上限。
- 同一 ACP 会话同一时刻只允许一个进行中的 prompt。
- `session/list` / `session/resume` / `session/close` 依赖 dsh 的持久化层，老版本可能不支持续接。
- 任务状态在内存中，以进程 pid 判定是否被网关重启打断（显示 `interrupted`）。

## 故障排查

- 找不到 dsh 可执行文件或归档：设置 `DSH_INSTALL_DIR` 指向安装目录。
- 首次派活提示 profile 不存在：在 dsh 中创建默认 profile，或用 `profile` 参数指定已存在的 profile。
- 网关重启后任务显示 `interrupted`：任务线程随进程结束，属预期行为，重新派发即可。
- 收不到完成通知：确认 `plugins.entries.dsh-worker.allow_gateway_injection: true`，且来源会话的 `session_key` 仍有效。

## 兼容性

在 dsh 桌面版 0.2.2-rc.5（Windows）上实测。

## 反馈

欢迎通过 Issue 反馈问题与改进建议。

## License

MIT
