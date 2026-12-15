// 库入口：把各职责模块暴露为 pub，供 bin 入口与集成测试共用。
// 需求：项目既有可执行入口（src/main.rs），又要有独立测试文件（tests/*.rs）能访问公开函数。
// 思路：Rust 约定 bin crate 无法被集成测试 import，故把实现放 lib crate，main 只做编排；
//       pub 模块里的函数对集成测试可见，私有函数仍只能由内联单测覆盖。

pub mod api;
pub mod config;
pub mod dedup;
pub mod dedup_store;
pub mod error_policy;
pub mod inbox;
pub mod large_file;
pub mod message;
pub mod message_policy;
pub mod model;
pub mod pending_deletes;
pub mod redact;
pub mod resolver_store;
pub mod storage;
pub mod switches;
