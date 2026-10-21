# MIT 6.5840 分布式系统实验实现

基于 MIT 6.5840（Distributed Systems）课程实验完成的 Go 分布式系统项目。项目实现了 MapReduce、Raft 共识算法、支持快照恢复的容错键值存储，以及支持在线分片迁移的分布式 KV 服务。

> 课程提供测试框架、模拟 RPC 网络和部分接口定义。本仓库本人完成的：mapreduce模块、raft共识协议模块、kvserver状态机kv服务模块、kv分片与迁移模块；仅用于学习和个人作品展示。 

## 技术栈

- Go 1.21
- 并发：goroutine、channel、`sync.Mutex`、原子操作
- 通信：课程提供的模拟 RPC 网络
- 一致性：Raft 共识算法
- 验证：Go test、Porcupine 线性一致性检查

## 核心实现

### MapReduce 调度

- 通过 RPC 实现 Worker 注册、任务获取与完成上报。
- 按 Map / Reduce 两阶段调度，全部 Map 任务完成后才开始 Reduce。
- 分别维护空闲、运行中和已完成任务集合。
- 对运行超时的任务重新入队，容忍 Worker 故障或失联。
- Worker 先生成临时输出，再由 Coordinator 重命名提交，避免暴露不完整结果。

| 文件 | 内容 |
| --- | --- |
| `src/mr/coordinator.go` | 调度器、任务状态管理、超时恢复和 RPC 服务 |
| `src/mr/worker.go` | Worker 的 Map / Reduce 执行逻辑 |
| `src/mr/task.go` | 任务与 Worker 状态定义 |
| `src/mr/rpc.go` | RPC 协议定义 |

### Raft 共识模块

- 实现 Follower、Candidate、Leader 三种角色和随机选举超时。
- 实现 `RequestVote` 投票 RPC、任期切换与 Leader 选举。
- 实现心跳及 `AppendEntries` 日志复制。
- 在日志冲突时返回冲突任期与索引，加速 Leader 回退和日志修复。
- 维护 `nextIndex` / `matchIndex`，在多数副本确认后推进提交索引。
- 持久化任期、投票和日志，支持节点恢复。
- 支持日志压缩、快照生成与快照安装。

| 文件 | 内容 |
| --- | --- |
| `src/raft1/raft.go` | 选举、日志复制、提交、持久化与快照的核心实现 |
| `src/raft1/server.go` | Raft RPC 服务封装 |
| `src/raftapi/raftapi.go` | 面向状态机的 Raft 接口 |

### 容错 KV 服务

- 将读写请求提交给 Raft，只有已提交日志才驱动状态机执行。
- 实现通用复制状态机（RSM），按日志索引关联请求和执行结果。
- 在 Leader 变更或任期变化时快速返回重试信号。
- 使用版本号实现条件写入，避免并发写入覆盖。
- 当 Raft 持久化状态超过阈值时创建快照，并支持重启后恢复数据。

| 文件 | 内容 |
| --- | --- |
| `src/kvraft1/rsm/rsm.go` | 通用 Raft 状态机、请求等待和快照触发 |
| `src/kvraft1/server.go` | KV 请求执行、状态快照与恢复 |
| `src/kvsrv1/client.go` | 客户端重试逻辑 |
| `src/kvsrv1/rpc/rpc.go` | 请求、响应与错误码定义 |

### 分片 KV 与在线迁移

- 根据 key 路由到对应 shard，仅由拥有该 shard 的副本组处理请求。
- 为每个 shard 维护所属关系、冻结状态、配置版本和本地 KV 数据。
- 配置控制器持久化当前配置和待迁移配置，以支持迁移中断后的恢复。
- 迁移流程为：源组冻结分片 → 目标组安装状态 → 源组删除分片。
- 以配置编号、幂等 RPC 和版本化写入处理重复、过期和竞争请求。

| 文件 | 内容 |
| --- | --- |
| `src/shardkv1/shardctrler/shardctrler.go` | 配置管理与分片迁移编排 |
| `src/shardkv1/shardgrp/server.go` | 分片状态机及冻结、安装、删除操作 |
| `src/shardkv1/shardgrp/client.go` | 分片组客户端 |
| `src/shardkv1/shardgrp/shardrpc/shardrpc.go` | 分片迁移 RPC 定义 |
| `src/shardkv1/shardcfg/shardcfg.go` | 分片配置及 key 路由 |

## 项目结构

```text
src/
├── mr/                 # MapReduce Coordinator 与 Worker
├── raft1/              # Raft 共识
├── kvraft1/            # 基于 Raft 的 KV 服务与通用状态机
├── kvsrv1/             # KV 服务客户端、服务端与 RPC 定义
├── shardkv1/           # 分片 KV、配置控制器与在线迁移
├── labrpc/             # 项目框架，模拟 RPC 网络
├── labgob/             # 项目框架， 序列化工具
├── tester1/            # 项目框架，测试集群和持久化测试支持
└── main/               # 项目框架， MapReduce 示例程序
```

## 本地运行

环境要求：Go 1.21。

```bash
cd src
go test ./...
```

也可按模块测试：

```bash
cd src
go test ./raft1
go test ./kvraft1
go test ./shardkv1
```

运行 MapReduce 词频示例：

```bash
cd src/main
go build -buildmode=plugin ../mrapps/wc.go
go run mrcoordinator.go pg-*.txt
go run mrworker.go wc.so
```

## 设计重点

- 在网络分区、节点故障和重复 RPC 下维持一致性。
- 用多数派复制和任期机制实现容错共识。
- 通过幂等操作、版本号与 CAS 处理并发竞争。
- 分离共识层、复制状态机和业务状态机。
- 用快照限制 Raft 日志增长，并缩短服务恢复时间。
- 在不停机条件下完成分片冻结、状态转移和所有权切换。

## 致谢与说明

本项目基于 MIT 6.5840 课程实验框架完成。课程框架、测试工具与部分接口由课程提供；仓库中的核心协议逻辑、状态机、KV 服务和分片迁移实现用于学习及个人项目展示。
