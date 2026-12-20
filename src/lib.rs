// 库入口：把各职责模块暴露为 pub，供 bin 入口与集成测试共用。
// 需求：项目既有可执行入口（src/main.rs），又要有独立测试文件（tests/*.rs）能访问公开函数。
// 思路：Rust 约定 bin crate 无法被集成测试 import，故把实现放 lib crate，main 只做编排；
//       pub 模块里的函数对集成测试可见，私有函数仍只能由内联单测覆盖。

pub mod api;
pub mod config;
pub mod message;
// 兼容路径：message/error_policy/model/redact 已收进 message/ 目录，保持根路径引用可用。
pub use message::{error_policy, model, redact};
// 兼容路径：这些模块已收进 config/ 目录，但外部代码仍用 crate::storage 等根路径引用。
// 用根级 re-export 保持调用点零改动。
pub use config::{storage, resolver_store, switches, dedup_store, pending_deletes, inbox};
pub mod dedup;
pub mod download;
pub mod notify;
pub mod web;
