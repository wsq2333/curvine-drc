# DRC 隔离回归

## 准备

在 Linux 独立目录解包待测提交的 Git 归档。单独设置构建目录、临时目录、依赖缓存与工具链。使用仓库要求的 Rust 1.98 系列、Protobuf 编译器及项目构建依赖。离线时按 Cargo.lock 校验依赖，禁用外部凭据注入，不连接真实对象存储、挂载或集群。测试中的受控 HTTP 源仅在回环地址监听。

## A 与 A.1 最小矩阵

以下 Bash 命令从仓库根执行。每次记录提交或源码树、工具链、开关、退出码、测试数、忽略数及失败详情。

```bash
set -eo pipefail
p=(-p curvine-model -p curvine-config -p curvine-ufs-opendal)
f=(--features distributed-read-cache)
cargo fmt --all -- --check
cargo test --locked "${p[@]}"
cargo test --locked "${p[@]}" "${f[@]}"
cargo test --locked -p curvine-ufs-opendal --features distributed-read-cache,opendal-s3 --lib
cargo test --locked -p curvine-model "${f[@]}" --lib million_keys -- --ignored --nocapture
for k in 0 1024 4096; do
  DRC_PAGE_KIB=$k cargo test --locked -p curvine-ufs-opendal "${f[@]}" --lib page_size_replay -- --ignored --nocapture
done
cargo clippy --locked -p curvine-ufs-opendal "${f[@]}" --all-targets -- --deny warnings --allow clippy::uninlined-format-args
```

- 默认与开启两组同时跑，另查 S3 共存。逐项核对 R1～R4，特别是链接与未知对象、环境令牌、签名身份、重定向、错误范围、短读、跨页换版和取消。
- 忽略的慢测要单独执行。百万键检查四节点等权、三节点异权以及四扩五只迁往新增节点，各节点相对期望偏差至多 10%。
- 三档分别表示固定版本范围直读、1 MiB 页和 4 MiB 页。每档六种访问轨迹。对照 TRACE 的页长、轨迹、每次 GET 数、源字节、需求字节，逐字节断言以夹具真值为准。耗时与峰值内存仅供同机观察，不能用于生产性能承诺。

## 社区基线与质量检查

```bash
cargo test --locked -p curvine-rpc --lib server_monitor
cargo test --locked -p curvine-s3-gateway --test list_response_xml
cargo test --locked -p curvine-s3-gateway --lib s3::dto::object
```

检查过滤器确实执行了目标用例。同步社区更新时，按实际差异增补回归。另在第二份干净快照运行 `make format`，该命令会自动修复，需确认源文件没有被改写。保存日志到源树外。禁止把机器地址、业务清单或凭据带入提交。

## 后续验证

按[任务拆分](ROADMAP.md)增加可控并发屏障、断链、崩溃切点和独立客户端验证。B 先证明只读 RPC 的正确性，C 再证明发布和回收，D 验证默认路径隔离，E 在另行授权后验证集群。外部压测须按[规格](DRC-SPEC.md)统计完整需求，区分内存共享、落盘命中与源端流量。
