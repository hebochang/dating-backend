# 99 相亲服务端

这个仓库用 Git 子模块记录一套可以一起联调的服务端版本。每个模块都有独立的提交历史，客户端单独维护在 [dating-app](https://github.com/hebochang/dating-app)。

| 模块 | 职责 |
| --- | --- |
| [dating-account](https://github.com/hebochang/dating-account) | 注册、登录、个人资料和发现 |
| [dating-interaction](https://github.com/hebochang/dating-interaction) | 喜欢、匹配、聊天和双人游戏 |
| [dating-verification](https://github.com/hebochang/dating-verification) | 身份与学历认证、举报和审核 |
| [dating-gateway](https://github.com/hebochang/dating-gateway) | 面向客户端和管理端的 HTTP 与 WebSocket 入口 |
| [dating-workers](https://github.com/hebochang/dating-workers) | 事件投递、通知、索引和分析任务 |
| [dating-shared](https://github.com/hebochang/dating-shared) | 接口契约、生成代码和公共库 |
| [dating-platform](https://github.com/hebochang/dating-platform) | 启动脚本、数据库迁移和部署配置 |

拆分前的完整服务端保存在历史子模块 [legacy/dating-app-server](https://github.com/hebochang/dating-app-server)。

## 克隆并联调账号服务

联调完整聊天功能时，在 `dating-platform` 目录运行 `bash deploy/local-stack.sh up`，再启动客户端。完整环境包含 Kafka、Cassandra、Redis、消息投递进程和 WebSocket 网关。端口与启动参数见客户端 README，部署和故障测试见 [部署手册](dating-platform/deploy/README.md)。

从本仓库根目录运行 `go run tools/trace-chat.go -conversation <会话ID> -client <客户端消息ID>` 可追踪同一条消息在 Kafka 中的记录。[只读 Kafka 控制台](tools/compose.kafka-ui.yaml) 默认使用 `dating-app-server_platform` 网络，可通过 `DATING_PLATFORM_NETWORK` 指定实际网络。使用本地 `dating-app-dev` 环境时设为 `dating-app-dev_platform`。

启动 Docker 后，在终端克隆总仓库并启动账号服务。

```sh
git clone --recurse-submodules https://github.com/hebochang/dating-backend.git
cd dating-backend
make -C dating-platform dev-account
```

本地账号 API 地址为 `http://127.0.0.1:18080`。已经克隆过总仓库时，可在根目录运行 `git submodule update --init --recursive`，检出当前总仓库记录的各模块版本。

## 单独推送模块

桌面已有的模块仓库可以在各自目录提交后直接运行 `git push`。递归克隆的子模块最初处于游离 HEAD。要开发账号模块，先在总仓库根目录将它切换到 `main` 并同步远端。

```sh
git -C dating-account switch main
git -C dating-account pull --ff-only
```

修改并提交账号代码后，先推送模块，再更新总仓库记录的版本。

```sh
git -C dating-account push
git add dating-account
git commit -m "Update dating-account revision"
git push
```
