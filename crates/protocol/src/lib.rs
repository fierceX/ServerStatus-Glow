//! ServerStatus-Glow wire protocol。
//!
//! - `pb`：`report.proto` 生成的报文类型（prost 直接生成，无 gRPC 依赖）。
//! - `hmac`：M0 定义的 HMAC-SHA256 签名/校验（规范化签名串、头常量、时间窗）。
//! - `policy`：序号策略（严格 `seq == seq_last + 1`）。

pub mod hmac;
pub mod policy;

pub mod pb {
    include!(concat!(env!("OUT_DIR"), "/glow.report.v1.rs"));
}
