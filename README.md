# local-download-telegram-files

转发即下载、下完即删的 Telegram Bot（Rust）。

- 免 Telegram API ID：走 Bot API，只需 @BotFather 发的 bot token
- 平台无关：网络请求用 Rust（reqwest + rustls，无 openssl/C 库依赖）；文件下载调用系统 `curl` 可执行文件（需在 PATH 中），可在 NAS / 电脑 / Termux 构建
- 自动去重与并发锁：以 Telegram 的 `file_unique_id` 为指纹，状态存 `downloads/state.json`（tasks 分节）；
  同一文件重复转发只下一份；进程内 Mutex + 锁目录双重互斥，防止并发下同一个文件（含多个 bot 进程）；
  中断的半成品标记 `downloading`，下次用 curl `-C -` 续传而非重下
- 白名单：只处理授权群，避免 bot 被拉进任意群就下载
- 按群开关（0.2.4）：白名单群默认**不下载**，需群管理员发 `/switch on` 才开启；`/switch off` 关闭，`/switch` 查询状态
- 按来源群分类：按被转发的原始群建子文件夹，目录名格式可配置
- 0.2.6 真正断点续传：只要是 `.part` 存在且非空就让 curl 带 `-C -`，重新转发同一文件也续传；
  断流（curl18/56）自动从断点重试，HTTP 429/5xx 直接换站；直链解析成功即写完整 URL 日志，
  中断时也把直链与断点大小存进状态表供下次续传（无需等下载成功）

## 前置准备（Telegram 侧）

1. @BotFather `/newbot` 创建 bot，拿 token
2. `/setprivacy` 选该 bot → **Disable**（否则收不到群里普通文件消息）
3. 建群 → 拉 bot 进群 → 设管理员 → 打开**删除消息**权限

## 快速开始

```bash
# 1. 填配置
cp env.example .env
#   编辑 .env，填入 TELEGRAM_BOT_TOKEN

# 2. 拿群 id 并加入白名单（关键，白名单为空会拒绝所有消息）
#    把 bot 拉进群后，在群里发 /mychatid，bot 回复该群 id
#    把该 id 填入 .env 的 ALLOWED_CHAT_IDS（多个用逗号分隔）

# 3. 启动代理（Telegram 直连不通时必做）
#    把订阅地址写进 config/subscription.txt（一行 URL），然后：
bash tool/start-proxy.sh

# 4. 构建并运行
bash build.sh
setsid ./target/release/local-download-telegram-files
```

也可用 `cargo run --release`（需先保证 C 工具链环境变量已配，见 build.sh）。

## 构建配置

`build.sh` 自探测工具链：有系统 `cargo` + `cc/gcc` 时零配置直接构建；没有系统 C 编译器时，
若项目根存在 `sysroot/`（用户态 gcc，本仓库不附带），会自动用它。
工具链不在默认位置时，复制 `build.env.example` 为 `build.env` 并填写路径（`build.env` 不入库）：

```bash
cp build.env.example build.env
# 按需填 CARGO_BIN / RUSTUP_HOME / CARGO_HOME / CC / SYSROOT_DIR
bash build.sh
```

探测不到 cargo 或 cc 时，脚本会明确报错并提示怎么配，不会静默失败。

## 去重、并发锁与续传

- `downloads/state.json` 的 `tasks` 分节是状态表：`{file_unique_id: "done"|{status:"downloading",...}}`
- 下载前先占用锁（进程内 Mutex + `downloads/.locks/<uid>/` 锁目录）：
  - 已 `done` 或正在下载 → 跳过，不会重复下
  - 状态 `downloading` 但进程已崩（锁目录 pid 失效）→ 续传
- 下载先写 `文件名.part`，完整后 rename 为最终名；半成品一眼可见
- 拿到真实直链时会写到下载文件旁的 `文件名.url`（与最终文件同目录、同名加 `.url`），内容仅直链一行，
  手动续传/复制时直接看这个文件（完整 URL 含签名，不进常规日志）；每次解析覆盖更新，下载失败也保留
- 大文件用 `curl -C -` 从 `.part` 断点续传，不会从头重下
- **重启自动恢复**：状态表里 `downloading` 任务含完整上下文（file_id/message_id/文件名/路径），
  bot 启动时自动重建任务续传，无需用户重新转发；两站都失败时优雅降级、保留消息待下次重试
- 状态文件损坏时扫残留 `.part` 告警（推不出 message_id，无法自动换站，需人工处理）
- 锁目录在 `downloads/` 内（已 gitignore）
- 下载并发在 `.env` 配：`CURL_DOWNLOAD_CONCURRENCY`（curl 直链，默认 8）、`BOT_API_DOWNLOAD_CONCURRENCY`（Bot API 文件体，默认 2）
- 分流阈值在 `.env` 配：`BOT_API_MAX_DOWNLOAD_MB`（超过此值跳过 Bot API 走解析站，默认 20，官方云上限）；
  自建/兼容 Bot API 服务可调高（如 2000）以接住大文件
- `TELEGRAM_API_BASE` 可指向自建或兼容 Bot API 服务；getFile 返回完整 file_path（如 MTProto 兼容服务）时会自动适配，无需额外拼 `/file/bot...`

## 单元测试

```bash
bash build.sh test
```

24 条测试覆盖消息解析（document/photo、字段兜底）、来源群与发送者识别（转发/隐藏/兜底）、
路径决策（分组子目录、文件名清洗、同名冲突后缀）、大文件手动链接拼接。
全程不连网络、不读配置、不用真实凭证。
组织方式（Rust 惯例的混合式）：21 条通过公开 API 验证的用例在独立文件 `tests/message.rs`；
3 条需访问私有函数的用例内联在 `src/message.rs` 的 `#[cfg(test)] mod tests`；大文件下载模块的私有函数用例在 `src/download/tests.rs`。

## 白名单与共享

- `ALLOWED_CHAT_IDS` 逗号分隔，**可填多个群**（如 `-1001111111111,-1002222222222`），空 = 拒绝所有（安全默认）
- 使用者自助：拉 bot 进群 → 发 `/mychatid` → 把回复的 id 填进配置
- 共享场景：一个 bot 服务多个使用者时，运营者把所有使用者的群 id 列进白名单即可；使用者无需自己申请 bot

## 按来源群分类

- `GROUP_BY_SOURCE=true` 时，文件存到 `DOWNLOAD_DIR/<来源子目录>/`
- 目录名由 `SOURCE_DIR_TEMPLATE` 决定，占位符：
  - `{name}`=来源群标题、`{id}`=来源群数字 id
  - `{sender_id}`=发送者数字 id、`{sender_name}`=发送者用户名/名字
  - 模板里的 `/` 表示多级子目录
  - 默认 `{name}-{id}/[{sender_id}]{sender_name}` → 如 `资源群--1001234567890/[123456789]Alex`
  - 可改为 `(id){name}` → 如 `(-1001234567890)资源群`
- 来源群取自 Telegram 官方 `forward_origin` 字段：
  - 官方文档原文："forward_origin: Optional. Information about the original message for forwarded messages."
  - 从群转发（`MessageOriginChat`）：取 `sender_chat`（原始群）
  - 从频道转发（`MessageOriginChannel`）：取 `chat`（频道）
  - 转发者隐藏来源（`MessageOriginHiddenUser`，官方原文 "the sender of the message decided to hide their identity"）：取不到，退回当前中转群
- 发送者取自转发的 `forward_origin.sender_user`（官方原文 "The message was originally sent by a known user"），
  兜底本群直接发送消息的 `from` 字段；隐藏转发只有 `sender_user_name`（官方原文 "Name of the user that sent the message originally"），无 id（模板中 `{sender_id}` 为 0）

## 画质与文件大小说明（重要限制）

**Bot API 拿到的是 Telegram 服务器上的原文件，不是客户端显示的压缩版。**
实测中客户端显示的大小可能明显小于 Bot API 的 `file_size`，超过 20MB 上限时只能走解析站。
客户端显示的是它本地压缩/流式版本，Bot API 拿不到。
日志里的 `size_hint=Some(N)` 是 Bot API 视角的真实字节数，可用于判断为什么某个文件走解析通道。

**视频按"转发到群里时的那份画质"下载，无法取回原始最高画质。**

原理（Telegram Bot API 官方机制）：bot 收到的 `file_id` 指向"这条转发消息里承载的文件版本"，getFile 下载的就是它。转发时如果没选"原画质"，Telegram 客户端发送的是压缩版本，那个版本就是 bot 能拿到的全部；原始上传文件不会被 `file_id` 暴露。想要原画质，只能在转发时勾选"作为原画质发送"——这是发送方客户端的选择，程序无法补救。

## 大文件（>20MB）：公开链接 + 手动拉取（已实测可行）

官方云端 Bot API 下载上限约 20MB，超过的文件 bot 会下载失败。项目用一条**不需要 api_id**的路兜底：

1. 群设为公开并设一个 username（群设置里的公开链接名）
2. 群名自动获取：从每条消息的 `chat.username` 读取（不按群写死配置，无需在 `.env` 里填群名）
3. 转发大文件 → bot 下载失败时会打印：
   ```
   下载失败 (file=xxx.zip, message_id=29): Bad Request: file is too big
     → 大文件请手动下载: https://t.me/<群用户名>/29
   ```
   大文件下载失败的消息**不会被删除**，链接一直可用。
4. 复制 `config/resolvers.json.example` 为 `config/resolvers.json`，按站点实际协议填条目：
   ```json
   [
      { "priority": 2, "base": "https://站点A", "protocol": "json_same_host" },
      { "priority": 1, "base": "https://站点B", "protocol": "form_token" }
   ]
   ```
    `priority` 大者优先、同级按配置顺序轮转；`protocol` 只有 `json_same_host`（两步 JSON 换直链）和
    `form_token`（token + 表单换直链）两种，代码只按协议分派，不认域名；
    `interval_ms` 是该站两次解析之间的最小冷却毫秒数（缺省 0 = 不冷却）。
   某站报错/限流自动临时降权换站，轮到冷却中的站会直接跳到下一个可用站；恢复后回到原优先级。
   文件不存在或损坏 = 不启用自动解析，只打印 t.me 链接供手动处理；
   路径可用环境变量 `RESOLVERS_CONFIG_DIR` 覆盖（默认 `./config`）。

    各站配额/直链有效期不同，按站点实际说明填写；每站冷却间隔写在各自条目的
    `interval_ms`（默认 0 = 不冷却），调得太小可能触发站点限流。

私密群没有 username（`chat.username` 为空）→ 无法拼 t.me 链接，大文件只打印失败日志，自动解析站也不可用。

## 只读 Web API（0.7.0 起）

可选功能：给网页/安卓端提供状态查询，**纯只读**，不触发任何写操作。配置 `.env` 才启用：

```env
WEB_TOKEN=<长随机串>   # 必填；不配就不启动 API（安全默认）
WEB_PORT=8080          # 可选，默认 8080
```

所有请求带 `Authorization: Bearer <token>`，否则 401。token 用 32 字节以上随机串，别写进 URL/日志。

```bash
curl -H "Authorization: Bearer $WEB_TOKEN" http://<本机IP>:8080/api/tasks
```

端点：`/api/health`（版本+运行时长）、`/api/tasks`（任务列表+进度）、`/api/stats`（完成/失败计数）、
`/api/switches`（各群开关）、`/api/resolvers`（解析站配置）。返回 JSON。

浏览器打开 `http://<本机IP>:8080/` 是一个只读仪表盘静态页（单文件，已编译进二进制，无需额外部署）。
页面首次要输入 WEB_TOKEN（存浏览器 localStorage，不进 URL），之后每 5 秒自动刷新。

实现在 `src/web/` + `web/static/index.html`，详情见 `docs/待办-WebAPI.md`。API 能看到所有下载文件路径，token 务必保密。

## 日志（0.2.0）

结构化 JSONL 日志（tracing）：控制台 + `logs/<包名>.<日期>.jsonl` 按天滚动、非阻塞写盘，
每行一条 JSON，控制台和文件同一格式，可直接用 `jq` 解析。
文件名前缀默认为项目包名（`local-download-telegram-files`），可用环境变量 `LOG_NAME` 覆盖；
扩展名固定为 `.jsonl`，只保留最近 14 天。日期后缀按 UTC 当天。

```bash
# 例如包名默认、UTC 日期 2026-12-14
tail -f logs/local-download-telegram-files.2026-12-14.jsonl | jq -C .
# 不想记日期可用通配符
tail -f logs/*.jsonl | jq -C .
```

每个下载任务带 `message_id` / `unique_id` 的 Span，日志可按任务过滤。
默认级别 info，用 `RUST_LOG` 调整（如 `RUST_LOG=debug bash build.sh`）。
日志中的 bot token 已脱敏（替换为 `bot:<redacted>`）。

## 直链复用（0.2.1）

解析成功的直链连过期时间存入 `downloads/state.json`。下次下载同一文件先查缓存，
未过期直接复用，**不重复消耗解析站额度**（免费站每日限额有限）。
缓存命中/失效都记日志（cache=hit/miss），便于核对。

## 串行解析与错误分发（0.2.2）

- 解析全局串行（Semaphore(1)）：一次性转发几十个文件时按顺序解析，不会同时冲击解析站
- 每站冷却间隔写在 `config/resolvers.json` 条目的 `interval_ms`（缺省 0 = 不冷却）
- 错误工厂分类（429 限流 / 5xx 站点故障 / curl18 传输中断 / 确定性失败 / 未知），
  按类别决定降权时长（15min/5min/1min）与是否换站；确定性失败不降权
- 复合错误按严重度取最高（429 > 5xx > curl18 > 404）；字节数里的 500/503 不会误判为 HTTP 码

## 通知注册表（0.6.0）

通知按「事件 → 通知类型」注册表分发，业务代码只上报事件，不自己判断发不发。
每种类型声明自己的投递策略（`src/notify/mod.rs`）：

- `read`（已读取消息）：默认**静音**，只记日志
- `queued`（已添加下载）/ `completed`（已完成）：默认**批量聚合**——8 秒窗口或满 10 条合并成一条发，30 秒后自毁
- `failed`（下载失败）/ `manual_large`（需手动下载，带链接）：立即发且**常驻不删**
- `duplicate`（跳过重复）：默认**静音**，但仍记入待清理记录供 `/dedup` 使用

批量聚合把一次转发几百个文件的消息数从 N 条压到约 N/10 条，避免刷屏和撞单群限流。

按 id 覆盖投递策略（不改代码），在 `config/message_policy.json`：

```json
{
  "notify": {
    "read": { "delivery": { "immediate": { "ttl_secs": 20 } } },
    "queued": { "delivery": { "batch": { "window_secs": 5, "max_items": 3, "ttl_secs": 15 } } }
  }
}
```

`delivery` 取值：`"silent"` / `{"immediate":{"ttl_secs":N}}`（0=常驻）/ `{"batch":{...}}`；
也可覆盖 `delete_original`（是否删原消息）。文案属于代码，配置不覆盖。

命令回复（`/switch`、`/dedup`、`/mychatid` 等请求-响应）不进注册表，保持独立立即回复 + 30 秒自毁。

## 按群开关 /switch（0.2.4）

白名单群默认**不下载**，需群管理员开启后才自动下载：

- `/switch on`：开启本群自动下载（仅群管理员/群主）
- `/switch off`：关闭本群自动下载（仅群管理员/群主）
- `/switch`：查询当前状态（任何人可用）

关闭期间转发的文件不会被下载、也不会被删除消息，bot 只回一条
「自动下载已关闭，已跳过」的临时状态消息；关闭期间的消息不补处理。
状态存 `config/switches.json`（结构参照 `config/switches.json.example`），
可用 `SWITCHES_CONFIG_DIR` 环境变量改配置目录；文件损坏时按空表（全部关闭）处理。
所有 `/switch` 回复与状态回复一致，**30 秒后自动销毁**。

## 去重命令 /dedup（0.3.0）

所有操作仅群管理员/群主可用，回复 30 秒自毁：

- `/dedup`（无参数）：手动清理一次——删除本群已记录的「重复文件消息 + bot 的
  "跳过重复"回复」两条，回 `已清理 N 组`。清理后记录即清空，不会重复删。
- `/dedup on`：开启自动去重——检测到重复时直接删重复文件消息，并发一条提示后自动销毁（不常驻）。
- `/dedup off`：关闭自动去重（默认关）——重复时照旧发常驻"跳过重复"回复。
- `/dedup status`：查询当前自动去重开关状态。

自动去重默认关。待清理记录与开关状态存 `downloads/state.json`（dedup 分节）
（可用 `DEDUP_CONFIG_DIR` 改目录），进程重启后仍保留；文件损坏时按空态处理。
注意：自动去重发的提示 TTL 由 `config/message_policy.json` 的
`status_reply_ttl_secs.dedup_notice` 控制（默认 30 秒，0=不发）。
手动模式（默认）的"跳过重复"回复由通知注册表的 `duplicate` 控制，0.6.0 起默认静音，
但仍记入待清理记录，`/dedup` 照常能清掉重复文件消息。

**限制**：Telegram Bot API 没有"列出群消息"接口，本命令只能清理功能上线后、
已记录 message_id 的重复消息；上线前已存在的重复消息无法删除。

## 热重载命令 /reload（0.5.1）

群管理员/群主在白名单群内发 `/reload`，热重载解析站配置，无需重启：

- 重载成功：回复 `解析站配置已重载：N 个站点`。
- 配置损坏/不可读：保留内存中的当前配置，并把当前配置写回 `config/resolvers.json` 覆盖坏文件，回复「已保留原配置并重建文件」。

下载任务在下次解析时使用新配置；正在下载中的任务不受影响。

## 文档索引

- [协议命名](docs/协议命名.md)
- [解析站调度](docs/解析站调度.md)
- [异步下载与定时删除](docs/异步下载与定时删除.md)
- [版本记录](docs/版本记录.md)

## 目录结构

- `src/main.rs`：流程编排（长轮询 → 白名单过滤 → 命令处理 → 下载 → 删除）
- `src/lib.rs`：模块声明
- `src/logging.rs`：JSONL 日志初始化与轮转
- `src/tasks.rs`：任务编排（下载结果处理、通知派发）
- `src/api/`：Telegram Bot API 调用（getUpdates/getFile/download/delete/sendMessage）
- `src/config/`：配置读取与状态持久化（config/storage/inbox/switches/dedup_store/pending_deletes/resolver_store）
- `src/dedup/`：下载状态机 + 进程内 Mutex + 跨进程锁目录（do not modify while another bot is running）
- `src/download/`：下载引擎（解析站协议、curl 续传、文件提交）
- `src/message/`：消息解析（文件提取、来源群识别、路径决策、错误分类、脱敏）
- `src/notify/`：通知注册表（mod.rs 注册表与批量聚合，policy.rs 命令回复策略与 JSON 覆盖）
- `src/runtime/`：运行时（轮询、调度、命令处理）
- `src/web/`：只读 HTTP API（0.7.0 起，axum + Bearer token）
- `tool/`：代理与构建工具（mihomo、用户态 gcc 脚本，均不入库）
- `downloads/`：下载落盘目录（自动生成，被忽略）

## 安全说明

- token、订阅地址都只在本地 `.env` / `config/subscription.txt` / `bot_TOKEN`，均已 gitignore
- 这些文件不要发给任何人，也不要提交到任何仓库
