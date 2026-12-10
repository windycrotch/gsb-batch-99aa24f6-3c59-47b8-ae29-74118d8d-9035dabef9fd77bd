// Package a2accept 是 attempt-2 的端到端验收测试与压测包。
//
// 它通过真实的 TCP 传输层、真实的 loopback gRPC 上游和网关公开 API
// 验证账号单连接不变量、路由保留/失效、关停时限以及 500 并发 1KB
// 负载下的转发延迟与内存表现。放在独立子包中，避免与评测注入到
// component/gateway 包内的同包测试产生符号冲突。
package a2accept
