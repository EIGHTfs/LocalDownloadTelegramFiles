# 待办：Web HTTP API（只读，纯后端，无前端）

> 状态：2026-12-21 **阶段 1 已完成**（只读 API + token 认证 + 单文件静态仪表盘，未重启生效）。项目当前是纯服务端（Telegram 长轮询客户端），
> 没有 HTTP server；hyper 只是 reqwest 的传递依赖，不能直接当 server 用。

## 目标与边界

- 只加后端 HTTP API，**不做前端网页**（以后 web/安卓端都连同一 API）
- 第一版**只读**：5 个端点，不触发任何写操作（switch/dedup/reload 留待以后）
- 认证：固定 token + 局域网绑定；token 未配置则不启动 HTTP server（安全默认）

## 目录设计

`src/api/` 是「调用 Telegram」（发消息/下载），新 HTTP server 是「暴露服务给客户端」，
方向相反，不能混用。新建 `src/web/`：

```text
src/web/
├── mod.rs       axum Router 构建 + serve() 启动
├── auth.rs      Bearer token 校验中间件
├── state.rs     WebState（从 AppState 提取 API 需要的 Arc 字段）
├── dto.rs       显示用结构（TaskView / StatsView / SwitchView 等）
├── routes.rs    路由定义
└── handlers.rs  各端点实现（读 state.json / 扫 .part / 聚合数据）
```

## 端点（5 个，全只读）

| 端点 | 返回 | 数据源 |
|---|---|---|
| `GET /api/health` | 版本、运行时长 | `CARGO_PKG_VERSION` |
| `GET /api/tasks` | 任务列表 + 进度 + 通道 | coordinator pending 快照 + 扫 `.part` |
| `GET /api/stats` | 大小分布、速度、完成/失败计数 | 日志/state 聚合 |
| `GET /api/switches` | 各群 switch 状态 | state.json switches 分节 |
| `GET /api/resolvers` | 当前解析站列表 | resolver_store.snapshot() |

## 配置

```env
WEB_PORT=8080        # 默认 8080，可配
WEB_TOKEN=<长随机串>  # 必填；没配就不启动 HTTP server
```

所有 API 请求带 `Authorization: Bearer <token>`，不匹配返回 401。

## 数据流

```text
客户端 → GET /api/tasks (Bearer token)
  → auth 中间件校验
  → handlers::tasks 读 coordinator 快照 + 扫 .part 长度算进度
  → dto::TaskView 序列化
  → JSON 响应
```

## 关键原则

- **复用现有 Arc**：WebState 从 AppState clone 需要的 Arc（coordinator/resolver_store/switches/config），零复制
- **DTO 解耦**：内部状态结构不直接 expose，用 TaskView 等显示结构，以后改 state.json 不绑死安卓端
- **main.rs 改动小**：`tokio::spawn(web::serve(...))` 与 run_loop 并行；HTTP server 挂了不影响 bot
- **依赖**：只加 axum（第一版无静态页，不引 tower-http）
- **测试**：handlers 是纯读函数，临时目录 + mock 数据即可测，不起 HTTP server（browser-test-last-resort 纪律）

## 分阶段（以后）

1. **阶段 1（本轮）**：只读 API + token 认证 + 单文件静态页（`web/static/index.html`，
   `include_str!` 编译进二进制，浏览器输入 token 存 localStorage，5 端点仪表盘，5 秒轮询）
2. 阶段 2（✅ 已完成 0.8.1）：服务层 actions.rs + POST /api/switch、/api/reload（WEB_TOKEN 即管理员）；dedup 手动清理因需 Telegram 身份未开放
3. 阶段 3：静态页（web/static/）+ 安卓端连同一 API；实时进度可考虑 WebSocket（先轮询够用）

## 风险

- 认证是最大风险：token 要长随机串（32 字节+），绑定 0.0.0.0 但必须有 token 才启动
- API 能看到所有下载文件路径（含敏感内容），token 绝不写进 URL/日志
- 第一版全只读，无写操作，风险面最小
