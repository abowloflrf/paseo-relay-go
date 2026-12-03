# paseo-relay-go 修复待办

目标是让当前 Paseo v2 客户端和 daemon 在单机自建 relay 上稳定运行。官方对照为 Elixir relay 的 [`74de39d`](https://github.com/getpaseo/paseo-relay/tree/74de39d0498525436fababc49868ddebac6f8d2e)。审查时 Go 核心包的语句覆盖率为 93.3%（252/270），下列三个 P1 均用本地真实 WebSocket 复现。

## P1 连接恢复与清理

- [x] **旧控制连接清理时保留新会话。** 只有注册表仍指向被清理的会话实例时才删除。回归测试验证延迟清理后，当前控制连接仍能收到 `connected`，新配对可以双向转发。[会话清理](relay/connection.go#L110) · [回归测试](relay/routing_test.go#L368)

- [x] **新控制连接接手待配对客户端时重启 watchdog。** 初始 `sync` 后，每个仍缺 data socket 的客户端重新计时。10 秒后仍未配对则重发 `sync`，再过 5 秒仍未配对则以 `1011` 关闭该控制连接。[watchdog](relay/control.go#L125) · [客户端先到与控制连接替换测试](relay/limits_test.go#L135)

- [x] **给阻塞写入设截止时间并回收配对。** 每条消息的写入时限默认为 30 秒。回归测试覆盖两个直通方向和缓冲回放，并验证控制连接收到一次 `disconnected`、同一 daemon 的另一配对继续双向转发。[写入时限](relay/socket.go#L47) · [回归测试](relay/relay_test.go#L93)

## P2 兼容边界与测试

- [ ] **统一帧上限的实现、文档和测试。** Go 当前接受 33 MiB payload，README 写的是 32 MiB 线上帧。官方的 32 MiB 线上上限对应带掩码帧的 `32 MiB - 14` 字节 payload。先确认单机 v2 采用的上限，再覆盖上限前 1 字节、恰好到上限和超出 1 字节，以及分片重组。超限应关闭连接并返回 `1009`。 [Go 限制](relay/relay.go#L45) · [Go 边界测试](relay/limits_test.go#L14) · [官方帧限制](https://github.com/getpaseo/paseo-relay/blob/74de39d0498525436fababc49868ddebac6f8d2e/README.md#L171)

- [ ] **补控制队列满的回归用例。** 验证控制连接的关闭码和重连后的初始 `sync`。两个直通方向和缓冲回放的写超时清理已由 P1 回归测试覆盖。[控制队列](relay/control.go#L65)

- [ ] **修共享 E2E 的大附件成功用例。** `supportsDrain=true` 用例里的 PNG 超过 provider 的附件预算。直连 daemon 也得到创建失败和空 Agent 列表。使用能通过业务校验、同时仍能跨越单帧上限的测试输入。先断言 `createWorkspace` 返回成功和预期的 workspace、Agent，再检查列表及连接状态。用 `PASEO_RELAY_E2E_PORT` 指向本地 Go relay 复跑该文件，继续覆盖 `supportsDrain=false` 的超限拒绝。 [共享 E2E](https://github.com/getpaseo/paseo/blob/8d7676a5af79c0702317082b59c2c01344ca0fdb/packages/server/src/server/daemon-e2e/relay-transport.e2e.test.ts#L596) · [本地运行方式](README.md#test)

## 扩大兼容范围时再评估

- [ ] **确认旧客户端的支持范围。** Go 支持 v2 和 WebSocket ping/pong。官方还支持 v1 和旧版控制连接的 JSON ping/pong。当前 Paseo 的连接路径默认使用 v2。 [Paseo 版本默认值](https://github.com/getpaseo/paseo/blob/8d7676a5af79c0702317082b59c2c01344ca0fdb/packages/protocol/src/daemon-endpoints.ts#L77) · [官方协议测试](https://github.com/getpaseo/paseo-relay/blob/74de39d0498525436fababc49868ddebac6f8d2e/test/relay_protocol_test.exs)

- [ ] **确认重复 data socket 的契约。** Go 关闭旧 data socket 并让客户端重连、重新握手。官方保留客户端路由。按目标选定行为，并让 README 和回归断言一致。 [Go 替换测试](relay/routing_test.go#L289) · [官方替换测试](https://github.com/getpaseo/paseo-relay/blob/74de39d0498525436fababc49868ddebac6f8d2e/test/relay_protocol_test.exs#L230)

- [ ] **如果要替换官方部署，评估生产能力。** 单独确认节点容量和慢连接回收、跨节点归属与故障转移、readiness 和 metrics，以及官方的路由标识符长度与握手验收规则。 [官方运行契约](https://github.com/getpaseo/paseo-relay/blob/74de39d0498525436fababc49868ddebac6f8d2e/README.md#runtime-contract)
