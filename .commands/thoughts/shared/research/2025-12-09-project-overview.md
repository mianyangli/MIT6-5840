---
date: "2025-12-09T21:37:51+08:00"
researcher: "assistant"
git_commit: "8de621bfe72480579619417b9a711ef22fbd45d3"
branch: "master"
repository: "mit6-5840"
topic: "项目整体概览"
tags: [research, codebase, mit6-5840]
status: complete
last_updated: "2025-12-09"
last_updated_by: "assistant"
---

# Research: 项目整体概览

**Date**: 2025-12-09T21:37:51+08:00  
**Researcher**: assistant  
**Git Commit**: 8de621bfe72480579619417b9a711ef22fbd45d3  
**Branch**: master  
**Repository**: mit6-5840

## Research Question
希望对整个项目（MIT 6.5840 实验框架）做一个详细概览，包括主要组件、目录结构、关键文件与它们的职责。

## Summary
- 项目是 MIT 6.5840 分布式系统课程的实验框架，Go 模块名 `6.5840`，Go 1.22 (`src/go.mod`).
- 提供通用库（`labgob`, `labrpc`, `tester1`）支撑各实验；核心实验包括 MapReduce（Lab1）、Raft（Lab2/3）、KV 服务及分片 KV（Lab3/4），并有测试/模型工具。
- 源码大多是骨架和测试，需学生补全；MapReduce 和部分二进制入口在 `src/main` 与 `src/mrapps`。

## Detailed Findings

### Go 模块与依赖
- `src/go.mod:1-4` 定义模块 `6.5840`，依赖 `github.com/anishathalye/porcupine` 用于线性化测试。

### 基础库
- `src/labgob/labgob.go:1-177`：对 `encoding/gob` 的包装，检查 RPC/持久化结构字段大写并警告非默认值，避免编码/解码隐患。
- `src/labrpc/labrpc.go:1-200`（以及后续部分）：模拟可丢包/乱序/断连的 RPC 网络，提供 `ClientEnd`、`Network`、`Server` 等抽象，供 Raft/KV 测试使用。
- `src/tester1/`：集群测试基建，包括 RPC client/server、持久化封装、配置与测试驱动（如 `config.go`, `srv.go`, `tester_test.go`）。

### Raft 接口与骨架
- 接口：`src/raftapi/raftapi.go:1-38` 定义 `Raft` 必需方法（`Start`、`GetState`、`Snapshot`、`PersistBytes`、`Kill`）和 `ApplyMsg`。
- 实现骨架：`src/raft1/raft.go:1-200` 定义 `Raft` 结构体和核心方法的空实现（`GetState`, `Start`, `persist`, `readPersist`, `Snapshot`, `RequestVote`, `ticker` 等），导入 `labrpc`、`tester1`。需学生按论文 Figure 2 补全。
- 其他支持文件：`src/raft1/server.go`, `test.go`, `util.go`, `raft_test.go`（测试用例覆盖选举、日志复制、持久化等）。

### 简单 KV 服务（非 Raft）
- RPC 定义：`src/kvsrv1/rpc/rpc.go:1-39` 给出 `PutArgs/Reply`, `GetArgs/Reply` 和错误枚举（`OK`, `ErrNoKey`, `ErrVersion`, `ErrMaybe` 等）。
- 服务器骨架：`src/kvsrv1/server.go:1-57` 定义 `KVServer`，`MakeKVServer`、`Get`、`Put` 为空实现。
- 客户端骨架：`src/kvsrv1/client.go:1-56` 定义 `Clerk`，`Get`/`Put` 未实现，示例 RPC 调用方式在注释中。

### KV 测试与模型
- 线性化模型：`src/models1/kv.go:1-80` 使用 porcupine 定义分区策略、状态转移和操作描述（按 key 分区；支持 get/put 版本化）。
- 测试工具：`src/kvtest1/kvtest.go:1-200` 定义 `Test` 驱动、`IKVClerk` 接口、随机值生成、并发 put/get 检查等；`porcupine.go` 集成模型检查。

### Raft 支持的 KV（kvraft）
- 状态机层：`src/kvraft1/rsm/rsm.go:1-90` 定义 `Op` 占位、`StateMachine` 接口（`DoOp`/`Snapshot`/`Restore`）、`RSM` 结构体与 `Submit` 骨架，调用 `raft1` 或可插拔 Raft。
- KV 服务器：`src/kvraft1/server.go:1-85` 定义 `KVServer`（含 `rsm *rsm.RSM`），`DoOp`/`Snapshot`/`Restore` 以及 RPC 处理 `Get`/`Put` 的占位实现；`StartKVServer` 注册 gob 类型并返回服务列表。
- 客户端与测试：`src/kvraft1/client.go`, `kvraft_test.go`, `test.go`（未展开，含 Raft 集成测试）。

### 分片 KV 客户端骨架
- `src/shardkv1/client.go:1-50`：面向分片 KV 的客户端，依赖 `shardctrler` 查询配置并向 shard group clerk 发请求，结构体与 `Get`/`Put` 均需补全。
- 测试与控制器代码在 `src/shardkv1/` 其他文件（未逐行展开）。

### MapReduce 框架
- RPC 定义与 socket 名称：`src/mr/rpc.go:1-37`，包含示例 RPC 参数/返回和 `coordinatorSock()`。
- Coordinator 骨架：`src/mr/coordinator.go`（未实现字段/逻辑，需学生编写任务分发、完成检测等）。
- Worker 骨架：`src/mr/worker.go`，包含调用示例/注释。
- MapReduce 应用：`src/mrapps/` 提供 `wc.go`, `indexer.go`, crash/计时等变体作为 Map/Reduce 函数示例。
- 入口程序：`src/main/mrcoordinator.go:1-29` 启动 coordinator；`mrworker.go`、`mrsequential.go` 运行 worker/顺序版。测试脚本 `src/main/test-mr.sh`, `test-mr-many.sh`。

### 其他二进制/示例
- `src/main/` 下还有 `diskvd.go`, `lockd.go`, `lockc.go`, `pbc.go`, `pbd.go`, `viewd.go` 等小程序，为课程其他练习提供入口或演示。

## Code References
- `src/go.mod:1-4` — 模块与 Go 版本、依赖声明。
- `src/labgob/labgob.go:1-177` — gob 编码安全检查。
- `src/labrpc/labrpc.go:1-200` — 模拟网络与 RPC 基元。
- `src/raftapi/raftapi.go:1-38` — Raft 接口定义。
- `src/raft1/raft.go:1-200` — Raft 核心骨架。
- `src/kvsrv1/rpc/rpc.go:1-39` — KV RPC 类型与错误码。
- `src/kvsrv1/server.go:1-57`, `src/kvsrv1/client.go:1-56` — 非 Raft KV 服务与客户端骨架。
- `src/models1/kv.go:1-80` — KV 线性化模型。
- `src/kvtest1/kvtest.go:1-200` — KV 测试工具与工作负载。
- `src/kvraft1/rsm/rsm.go:1-90`, `src/kvraft1/server.go:1-85` — Raft 支持的 KV 状态机与服务器骨架。
- `src/shardkv1/client.go:1-50` — 分片 KV 客户端骨架。
- `src/mr/rpc.go:1-37`, `src/mr/coordinator.go`, `src/mr/worker.go` — MapReduce 框架骨架。
- `src/main/mrcoordinator.go:1-29` — 启动 MR coordinator 的入口。
- `src/mrapps/*.go` — MR 示例应用。

## Architecture Documentation
- 实验分层：基础库（labgob/labrpc/tester1）→ 分布式协议实现（Raft, KV, Sharded KV）→ 测试/模型（porcupine, kvtest）→ 示例/入口（mrapps, main）。
- 通信统一通过 `labrpc` 抽象，KV 与 Raft 通过接口 `raftapi.Raft` 解耦。
- 状态机复用：`kvraft1/rsm` 通过 `StateMachine` 接口将具体业务（KV）接入 Raft。

## Historical Context (from thoughts/)
- 未发现 `.commands/thoughts/` 现有文档，目录新建用于本次研究。

## Related Research
- 暂无其他研究文档。

## Open Questions
- 课程骨架中大量 `// Your code here` 需要按实验要求补全；具体实现取决于实验阶段与提交要求。
