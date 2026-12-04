# plugin 版本记录

> 约定：每次提交前，先在本文件顶部新增一条 `## <版本号> — <YYYY-MM-DD HH:MM>`，列出这次提交里本模块的改动。版本号是平台级的（取 `ui/package.json` 的 `version`），每次提交 +1；改动落在哪个模块，就写进哪个模块的记录。**插件自身的发布版本号另见 `plugin/plugin.yaml` 的 `version`**（对 GitHub Release 用的那个），两份不要混。

## 0.6.26 — 2026-12-04 12:20
- 回复上限 4000 → 40960（`HARNESS_MATE_MAX_MESSAGE_LENGTH` 可覆盖），与平台 schema 对齐
- 工具步骤采集改走官方 `pre/post_tool_call` hook；删除失效的 `_HANDLERS` 补丁（运行时发的是 `tool.started/tool.completed`，与旧 key 对不上）
- `_HM_HOOK_CALL_IDS` 按 thread 分桶、每桶上限 200，缺 id 时只在同 thread 内配对

## 0.6.25 — 2026-11-28 22:10
- 修复：一步一帧改造后日志仍引用已删除的 snap 变量，导致每步抛 NameError（帧已发出但日志刷错误）

## 0.6.24 — 2026-11-28 21:40
- 工具步骤改为一步一帧：每完成一个工具立即推 1 条 progress（带单调 seq 与显式 status），去掉 30 步快照与 MAX_STEPS 截断
- done 帧不再回灌 tool_events/agent_thoughts，步骤只走增量帧
- done 发送失败重试 30 次（500ms），仍失败落盘 pending_done，WS 重连/入站后按 chat+thread 重新解析目标补发
- 移除运行态心跳（30s heartbeat 帧）
- 工具失败状态按 is_error / 异常 / error 字段判定

## 0.6.22 — 2026-11-26 18:05
- 修复（多图/多附件丢失）：入站附件从「只取 files[0]」改为全量提取（新增 `_extract_inbound_files`，去重、上限 `MAX_INBOUND_FILES=9`），`media_urls`/`media_types` 全部上抛，正文补齐每一个 URL 兜底；实测「正文 + 3 张图」改前只有第 1 张到 Hermes，改后 3 张全到
- 兼容：`_extract_inbound_file()` 保留为薄封装（取第一个），其余调用点零改动
- 校验：用平台真实 payload 复刻（files 3 张）单测，返回 3 条且去重正常；纯媒体 kind+content 形态仍返回 1 条
- 发布版本：插件 `0.6.21` → `0.6.22`

## 0.6.21 — 2026-11-24 10:25
- 修复（工具步骤跨会话串台）：步骤归属改为「turn → thread」显式绑定（入站 `bind_turn`），pre/post tool hook 用 `thread_of_turn(turn_id)` 反查会话，并把 `thread_id/turn_id` 显式传给 `record_start/record_complete/_push_tool_progress`，不再依赖会被其它会话入站覆盖的全局 `_current_thread`
- 实测：A 会话跑工具期间 B 会话入站，A 的后续步骤仍记在 A 桶、B 桶为空（改前 A 的 4→15 步全部记到 B 并推到 B）
- 发布版本：插件 `0.6.20` → `0.6.21`

## 0.6.20 — 2026-11-23 23:05
- 修复（彻底隔离工具步骤归属）：步骤桶从 `thread` 单键改为 `thread|turn` 双键，`set_turn()` 在每轮开始绑定 message_id；`drain(thread_id, turn_id)` 只取本轮、并清理同线程旧轮残留
- 修复（进度帧串步）：`_push_tool_progress` 的 `snapshot()` 传入本轮 turn_id，不再把旧轮步骤带进新轮
- 实测：三轮并发（T1/A、T2/B、T1/C）下 `drain(T1,A)` 只返回 A 的步骤，T2/B 完整保留
- 发布版本：插件 `0.6.19` → `0.6.20`

## 0.6.19 — 2026-11-23 22:50
- 修复（工具步骤跨轮串台）：新一轮开始（`_turn_message_id(renew=True)`）时清空该线程及空桶的残留步骤，避免上一轮未取走的 `tool_events` 挂到本轮消息上（表现为「旧工具消息出现在无关的新回复里」）
- 发布版本：插件 `0.6.18` → `0.6.19`

## 0.6.18 — 2026-11-23 19:00
- 新增：工具提示文本帧带 `status: "tool"`（仅命中工具动作词时打标），客户端可直接丢弃，不再靠 emoji 白名单猜
- 修复：`TOOL_STATUS_MARKERS` 补齐 🦎/💻/🖥，本地控制台不再把工具提示当正文打印
- 文档：`hermes_channel_protocol.md` 新增「工具过程文本与状态帧」一节（10 条约定）

## 0.6.17 — 2026-11-22 21:17
- 修复（多会话并发消息串台）：删除 `_last_thread_by_chat` 账号级「最近私聊线程」兜底——同进程多 DM 并发时不再把 A 会话回复投进 B
- 调整：房间归位仅在 `metadata` 完全未给 `thread_id` 时启用（`not meta_thread`）；有明确线程绝不被「最近入站房间」覆盖
- 调整：`thread_id` 解析不出时 `_send_reply` 拒绝投递（`error=thread_id not resolved`）并 warning，宁丢不串
- 新增：`_dump_undeliverable()` 将无法归属的回复落盘 `~/.hermes/cache/harness_mate_undeliverable.jsonl`（时间 / chat_id / metadata），供事后补发
- 核查：`tool_trace._steps` 已按 thread 分桶，`drain(thread_id)` 调用点均传入 thread_id
- 优化：正文流式帧改增量（`delta=true` 只发新增后缀），done / 一次性消息 / 群聊仍发全量，客户端按 `prev + text` 拼接，长回复不再整段重传
- 修复：工具步骤进度帧改全量快照替换，避免客户端重复追加同一步
- 发布版本：插件 `0.6.16` → `0.6.17`

## 0.6.16 — 2026-11-13 00:22
- 新增：工具执行过程中实时推送进度帧——`post_tool_call` hook 每完成一步就 `_push_tool_progress()` 发一帧 `status=thinking`（`message_id=prog-<thread_id>`，带 `agent_thoughts` + `tool_events` 全量快照，`done=false`），客户端据此在正文尚未出现时先渲染执行过程
- 修复：`tool_trace._steps` 由模块级全局 list 改为按 `thread_id` 分桶的 dict，`record_start/record_complete` 记住步骤所属线程，`drain(thread_id)` 只取本线程——同进程多会话并发时不再互相抢步、串步
- 新增 `tool_trace.current_thread() / set_thread() / snapshot() / _bucket()`；入站解析时登记当前线程，回包 `_build_reply_data` 透传 `thread_id` 给 `drain()`
- 修复：`record_complete()` 返回构造出的 step，供实时推送复用
- 发布版本：插件 `0.6.15` → `0.6.16`
## 0.6.14 — 2026-11-09 23:20
- 修复（带附件消息整条报 RuntimeStoreError('invalid_params')）：平台下发的附件是 COS https URL，0.6.12 起把它直接塞进 `MessageEvent.media_urls`，而 Hermes 准入层（`gateway/session_ingress_media.py` 的 `_open_regular`）只接受本机绝对路径的常规文件 —— 校验抛错后整条消息（含正文文字）被丢弃，客户端只看到「抱歉，我遇到了一个错误（RuntimeStoreError）」，图片和文字一起消失
- 新增 `materialize_inbound_file()`：入站附件先下载落地（image/audio/video/file 分别走 Hermes 的 `cache_*_from_bytes`），`media_urls` 只放本地绝对路径
- 落地失败（404 / 超限 / SSRF / 网络）静默降级为空串，正文里仍保留原 URL，消息不再整条丢
- 下载先走环境代理、失败改直连重试一次（本机代理未开时 COS 附件仍能落地）
- 发布版本：插件 `0.6.13` → `0.6.14`

## 0.6.13 — 2026-11-09 18:42
- 修复（群聊回复落到单聊）：`_resolve_target` 增加「最近一次入站线程」兜底与房间归位——回包 metadata 缺 thread_id 或仍带旧私聊 thread 时，若最近入站是房间消息（TTL 600 秒），强制回到 `room:<room_id>` 并打归位日志；`to_ws_session` 解析逻辑不变
- 发布版本：插件 `0.6.12` → `0.6.13`

## 0.6.12 — 2026-11-06 21:05
- 修复：群聊里用户发的图片/文件，智能体只收到一串 URL 文本
  - `_extract_inbound_file` 增加 `kind ∈ {image,file,audio,video}` + `content` 为 http(s) URL 的分支（`extra.name` 作文件名、`kind` 作 media_type）
  - `_extract_inbound_text` 媒体消息不再把 `content` 当用户话术（返回 `extra.name` 作说明）
- 发布版本：插件 `0.6.11` → `0.6.12`

## 0.6.11 — 2026-11-01 23:33
- 新增：回复帧附带 `plugin_version`（读 plugin.yaml）与 `hermes_version`（hermes_cli.__version__ → 包元数据 → VERSION 文件，三级兜底），模块级缓存，取不到则不带该字段、绝不影响发消息
- 用途：平台把版本写进 agent_info，智能体详情「扩展信息」展示 Hermes 版本与插件版本
- 发布版本：插件 `0.6.10` → `0.6.11`




## 0.6.10 — 2026-11-01 21:35
- 移除：审批决策 HTTP 轮询与 `HARNESS_MATE_INTERNAL_TOKEN` 配置项 —— 插件现在**只需要 `bot_id` + `bot_key`**，不需要任何平台内部令牌
- 保留兜底：本地 300 秒超时按拒绝、对话 `/approve` `/deny`、App 回 `#approval`
- 文档同步：INSTALL / README 删除 internal_token 说明
- 发布版本：插件 `0.6.9` → `0.6.10`

## 0.6.9 — 2026-11-01 21:20
- 新增：入站识别平台下行推送的 `approval_result` 帧（`_on_approval_result`），按 `client_approval_id` 命中本地等待立即 `resolve_gateway_approval`，批准后不再依赖 2 秒轮询
- 说明：轮询与本地 300 秒超时保留为兜底；status 1 通过 / 2 拒绝 / 3 超时
- 发布版本：插件 `0.6.8` → `0.6.9`

## 0.6.8 — 2026-10-31 11:40
- 同步：把平台仓库 `plugin/hermes` 上已生效但没回推本仓库的补丁补齐 —— ①`_ensure_tool_trace_patch()` 三个调用点（turn 开始前、reply 组装前、room 回复前）②done 帧同时上报 `agent_thoughts` 与 `tool_events`（私聊前端读的是 tool_events）③drain 条数日志
- 发布版本：插件 `0.6.7` → `0.6.8`；本次代码与 `harness-mate-plat/plugin/hermes` 完全一致

## 0.6.7 — 2026-10-30 09:10
- 新增：采集 GatewayAgent 工具事件，随 done 帧上报 agent_thoughts（供平台侧 AgentThought 展示执行过程）
- 发布版本：插件 `0.6.6` → `0.6.7`
- 文档：安装/更新命令改用独立插件仓库 `liaosiliangCodeLife/harness-mate-hermes`（原路径指向平台仓库 GitHub 冻结副本，停在 0.6.2）；README 版本号同步 `0.6.5` → `0.6.7`

## 0.6.6 — 2026-10-29 21:16
- 修复：房间里 agent 发图片/文件失败 —— 房间消息的 `thread_id` 是 `room:<id>`，平台没有对应 conversation，免登录上传接口按 `Conversation.thread_id` 查会话必定 404（`thread_id 对应的会话不存在或不属于该智能体`）。`upload_open_api_file` 新增可选 `room_id` 形参并写入 multipart；`_deliver_local_file` 从 `_room_fields(thread_id)` 取出 room_id 透传，后端据此按「该 agent 是该房间已加入成员」兜底放行
- 配套服务端：`/open-api/upload-file` 接受可选 `room_id`（平台 0.3.37+），仅在 thread_id 查不到会话时启用兜底，越权仍拒
- 发布版本：插件 `0.6.5` → `0.6.6`

## 0.6.5 — 2026-10-29 21:02
- 新增：风险审批 —— 覆写 `_send_exec_approval_prompt`，发 `data.approval` 帧到网关（由网关上报平台 `/internal/approvals`），并发送文本兜底；后台轮询 `GET /internal/approvals/lookup`，决策后调用 `tools.approval.resolve_gateway_approval` 解阻塞
- 新增可选环境变量：`HARNESS_MATE_INTERNAL_TOKEN`（审批轮询）、`HARNESS_MATE_API_BASE`（缺省 `https://harness.alltman.com/api`）
- 发布版本：插件 `0.6.4` → `0.6.5`

## 0.6.4 — 2026-10-29 19:10
- 修复：插件发送图片/文件时平台前端显示空白气泡 —— reply 帧补 `files` 数组（`{url, name, media_kind, is_image}`），与平台 `save_reply` 的 `inner["files"]` 契约对齐；原来只发 `url`/`file_name`/`media_type`，平台不读这三个字段，导致 `message_info` 为空、附件丢失（保留旧字段兼容老平台）

## 0.6.3 — 2026-10-29 16:30
- 新增（P3）：Hermes 插件支持房间 —— 入站带 `room_id` 时用 `room:<room_id>` 作为独立会话键（房间与私聊上下文隔离），出站 reply / 文件帧原样带回 `room_id` + `reply_to` + `bot_id`
- 调整：房间会话不写「最近线程」`_last_thread_by_chat`，避免顶掉私聊的线程兜底
- DSH 插件：出站信封增加 `bot_id`（平台据此在房间里定位是哪个 agent 回的话），发布版本 `0.2.7`

## 0.3.6 — 2026-10-27 00:05
- 修复：DSH 插件上传文件时只传 `session_id`、没传必填的 `thread_id`，线上报「thread_id 不能为空」，手机端收不到文件
- 调整：`uploadToGateway` 改为传 `thread_id`（与 Hermes 插件 0.6.1 对齐）；新增 `resolveThreadId()` 兜底（入参 → `ownedAgents` 同 peer 的 threadId → `replyTargets` 反查），对齐 Hermes 插件 0.6.2 的出站兜底策略
- 发布版本：DSH 插件 `0.2.0` → `0.2.1`

## 0.6.2 — 2026-10-26 17:05
- 修复：主动出站（cron 推送、非回复触发）时 `_resolve_target()` 取不到 `thread_id`（只读 `metadata["thread_id"]`），导致上传接口报「thread_id 不能为空」，图片/文件发不出去
- 调整：`thread_id` 兜底顺序改为 `metadata.thread_id` → `metadata.session_id` → 该账号最近一次收消息的 `thread_id`（新增 `_last_thread_by_chat`）→ 从 `_reply_targets` 反查
- 发布版本：插件 `0.6.1` → `0.6.2`

## 0.6.1 — 2026-10-26 11:45
- 修复：发送本地图片/文件时，上传接口传错参数（把 peer 的 `ws_session_id` 当成了 `thread_id`），线上报「thread_id 对应的会话不存在或不属于该智能体」，图片发不出去；改为传真实会话 `thread_id`（`td-...`）
- 发布版本：插件 `0.6.0` → `0.6.1`

## 0.2.0 — 2026-10-26 09:06
- 调整：上传表单同时带 `session_id` 与 `thread_id`，兼容 Hub 架构（WS 连接下沉到后端后不再有 `ws_session_id`），修复发图片报「session_id 不能为空」
- 新增：`plugin/README.md`、`plugin/hermes/README.md`、`plugin/dsh/README.md` 三份文档（架构、安装、协议索引）
- 发布版本：插件发布版本 `0.5.5` → `0.6.0`（`plugin.yaml`）

## 0.1.8 — 2026-10-10 08:35
- 新增：插件在 Hermes 里的渠道图标从 🔗 换成 🧩
- 新增：上传白名单支持主流压缩包（zip、rar、7z、tar、gz、tgz、bz2、tbz、tbz2、xz、txz、zst、zipx、cab、jar、war），压缩包上限 100MB，其它文档仍 16MB、音视频 1024MB
- 优化：安装指引与文档路径统一到 plugin/hermes

## 0.1.5 — 2026-10-08 22:14
- 修复：上传接口偶发失败（连接被对端 reset，实测失败率 12%-25%）时不再直接放弃，改为自动重试最多 4 次（退避 0.5s / 1.5s / 3s）
- 优化：服务端业务错误（session_id 不存在、bot_key 校验失败等）仍只请求一次，不重试
- 优化：重试耗尽后的报错带上最后一次底层原因，便于定位

## 0.1.4 — 2026-10-08 21:29
- 新增：适配器实现 send_video / send_voice，Hermes 侧可直接发送视频与音频（reply 帧 media_type=video/audio）
- 新增：上传支持音频/视频扩展名，大小分级 普通文件 16MB、音视频 1024MB；音视频上传超时 1800 秒
- 优化：multipart 改写临时文件并按块拷贝、带 Content-Length，大文件不再整段读进内存
- 新增：入站按 media_type 映射 PHOTO / VIDEO / AUDIO / DOCUMENT；协议文档同步 media_type 取值

## 0.1.1 — 2026-10-08 18:59
- 建立本模块的版本记录（插件发布版本见 `plugin/plugin.yaml`，当前 0.5.4）
