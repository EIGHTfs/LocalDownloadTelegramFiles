// 数据模型层：定义在模块间流转的数据结构。
// 需求：文件元数据要被消息解析层构造、被主流程消费，放在独立模块避免层级间循环依赖。
// 思路：只放纯数据结构，不放行为；字段公开供构造方填写、消费方读取。

// 一条文件的元数据。file_unique_id 是 Telegram 对同一文件跨转发、跨消息稳定的指纹，
// 用它做去重键；file_id 每次转发都不同，只能用于本次下载，不能当去重依据。
// 需求：同一文件转发两次只下载一份。
// 思路：把三个字段收进一个结构体，避免散落 (file_id, name) 元组，新增字段只改一处。
pub struct FileMeta {
    pub file_id: String,
    pub file_unique_id: String,
    pub name: String,
    // Bot API 视角的文件字节数（服务器原文件），与客户端显示的压缩版大小可能不同。
    // 需求：客户端显示 14MB 但 getFile 报 too big 时，需要知道服务端真实大小来定位。
    pub file_size: Option<u64>,
}
