//! 构建时由 `protoc` 生成 protobuf 类型（替代旧的 gRPC 通道；不引入 protobuf-src 源码编译）。
//! CI 保证 protoc ≥ 3.21（见 .github/workflows/ci.yml）。

fn main() {
    println!("cargo:rerun-if-changed=proto/report.proto");

    protoc();
    prost_build::Config::new()
        .type_attribute(".", "#[derive(::serde::Serialize, ::serde::Deserialize)]")
        .compile_protos(&["proto/report.proto"], &["proto"])
        .expect("protoc compile failed");
}

fn protoc() {
    // 允许用 PROTOC 环境变量覆盖（交叉编译场景）；默认 PATH 上的 protoc。
    if let Ok(p) = std::env::var("PROTOC") {
        std::env::set_var("PROTOC", p);
    }
}
