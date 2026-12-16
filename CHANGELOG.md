# Changelog

All notable changes to this project will be documented in this file.

## Unreleased

### Added
- Add `Consumer.IssueCredits`, `Consumer.Pause` and `Consumer.Unpause` for manual credit control (consumers created with `InitialCredits: -1`), `ErrManualCreditRequired`, and the `manual_credit` example. Closes [#150](https://github.com/rabbitmq/rabbitmq-amqp-go-client/issues/150)

## [[1.6.1](https://github.com/rabbitmq/rabbitmq-amqp-go-client/releases/tag/v1.6.1)]

## 1.6.1 - 2026-12-14
- [Release 1.6.1](https://github.com/rabbitmq/rabbitmq-amqp-go-client/releases/tag/v1.6.1)

### Added
- Add `DeliveryContext.Defer(ctx, token, delay)` and `DeferAt(ctx, token, deliveryTime)` to requeue a message with a deferral token (`x-opt-deferral-token`) and a delivery time. Requires RabbitMQ 4.4+ and quorum queues; arguments are validated (token not empty and at most 256 UTF-8 bytes, delay/time in the future) and `ErrDeferralNotSupported` is returned on older brokers. By @Gsantomaggio in [#135](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/135)

### Fixed
- fix: return the error when the AMQP handshake over WebSocket fails by @alkmc in [#141](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/141)
- fix: do not recover publishers and consumers that failed to open by @alkmc in [#143](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/143)
- fix: data race on the connection ID counter in `Environment.NewConnection` by @alkmc in [#140](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/140)
- fix: copy `websocket.DefaultDialer` instead of mutating it by @alkmc in [#139](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/139)
- fix: use proper key-value pairs in log calls by @alkmc in [#142](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/142)
- fix: prevent a data race on the session during recovery by @alkmc in [#147](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/147)
- fix: return an error instead of panicking when purging a missing queue by @Gsantomaggio in [#148](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/148)

### Changed
- Fix CI setup script for bash 3.2 compatibility by @Gsantomaggio in [#138](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/138)
- fix: wait longer for the management API in the recovery-disabled test by @alkmc in [#145](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/145)
- fix: deflake connection recovery tests that wait on the management API by @alkmc in [#146](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/146)
- docs: fix outdated file names and dependencies in AGENTS.md by @alkmc in [#144](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/144)

## [[1.6.0](https://github.com/rabbitmq/rabbitmq-amqp-go-client/releases/tag/v1.6.0)]

## 1.6.0 - 2026-11-16
- [Release 1.6.0](https://github.com/rabbitmq/rabbitmq-amqp-go-client/releases/tag/v1.6.0)

### Added
- Support `stream-initial-offset` arguments for stream queues (#126) by @vedanthnyk25 in [#128](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/128)
- Timestamp for controlling the start of the reading point by @LASTInc in [#133](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/133)

### Changed
- ci: pin runners to ubuntu-24.04 by @Gsantomaggio in [#132](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/132)

## [[1.5.0](https://github.com/rabbitmq/rabbitmq-amqp-go-client/releases/tag/v1.5.0)]

## 1.5.0 - 2026-10-19
- [Release 1.5.0](https://github.com/rabbitmq/rabbitmq-amqp-go-client/releases/tag/v1.5.0)

### Added
- feat: implement consumer priority support (#125) by @vedanthnyk25 in [#129](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/129)
- Create docker image for `reliable.go` by @Gsantomaggio in [#127](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/127)

### Changed
- Bump `go.opentelemetry.io/otel/sdk` from 1.43.0 to 1.45.0 in `/tests/otelmetrics` by @dependabot in [#130](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/130)
- Bump `go.opentelemetry.io/otel/sdk` from 1.44.0 to 1.45.0 in `/docs/examples/otel_metrics` by @dependabot in [#131](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/131)

## [[1.4.0](https://github.com/rabbitmq/rabbitmq-amqp-go-client/releases/tag/v1.4.0)]

## 1.4.0 - 2026-09-09
- [Release 1.4.0](https://github.com/rabbitmq/rabbitmq-amqp-go-client/releases/tag/v1.4.0)

### Added
- feat(consumer): add consumer timeout support for quorum and JMS queues by @Gsantomaggio in [#110](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/110)

### Fixed
- fix: cap reconnect backoff to prevent int64 overflow by @alkmc in [#122](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/122)

## [[1.3.0](https://github.com/rabbitmq/rabbitmq-amqp-go-client/releases/tag/v1.3.0)]

## 1.3.0 - 2026-07-20
- [Release 1.3.0](https://github.com/rabbitmq/rabbitmq-amqp-go-client/releases/tag/v1.3.0)

### Added
- feat: add `RequeueWithAnnotationsAndFailed` and `DelayRetry` to `IDeliverContext` by @Gsantomaggio in [#120](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/120)

### Changed
- Update dependencies by @Gsantomaggio in [#119](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/119)
- Update Documentation by @Gsantomaggio in [#121](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/121)

## [[1.2.0](https://github.com/rabbitmq/rabbitmq-amqp-go-client/releases/tag/v1.2.0)]

## 1.2.0 - 2026-06-15
- [Release 1.2.0](https://github.com/rabbitmq/rabbitmq-amqp-go-client/releases/tag/v1.2.0)

### Added
- feat(queue): add `CustomQueueSpecification` with user-defined queue type by @Gsantomaggio in [#104](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/104)
- feat(queue): support quorum queue delayed retry (RabbitMQ 4.3+) by @Gsantomaggio in [#105](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/105)
- feat(example): add quorum queue delayed retry with per-message delivery time override by @Gsantomaggio in [#107](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/107)
- Add `doc.go` by @Gsantomaggio in [#117](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/117)

### Fixed
- fix: guard against short annotation key panic by @MirahImage in [#113](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/113)
- fix: check type assertions for AMQP connection properties by @MirahImage in [#114](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/114)
- Correct MD5 usage in `generateName` by @MirahImage in [#115](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/115)
- Validate message before accepting by @MirahImage in [#116](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/116)

### Changed
- Update Azure go-amqp to 1.7.0 by @Gsantomaggio in [#109](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/109)
- Update GitHub Actions to latest major versions by @Gsantomaggio in [#112](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/112)
- Update code documentation by @Gsantomaggio in [#118](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/118)
- Add GitHub Actions workflow to publish docs to pkg.go.dev by @Gsantomaggio in [#111](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/111)

## [[1.1.0](https://github.com/rabbitmq/rabbitmq-amqp-go-client/releases/tag/v1.1.0)]

## 1.1.0 - 2026-05-18
- [Release 1.1.0](https://github.com/rabbitmq/rabbitmq-amqp-go-client/releases/tag/v1.1.0)

### Breaking Changes
- fix(consumer): safe stream offset, sync options, atomic pause state by @Gsantomaggio in [#95](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/95)
- Drop support for Go 1.24 by @Gsantomaggio in [#97](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/97)

### Added
- feat(consumer): quorum SAC notifications via FLOW `rabbitmq:active` by @Gsantomaggio in [#99](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/99)
- feat: expose rejection details in `PublishResult` for RabbitMQ 4.3+ by @Gsantomaggio in [#100](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/100)

### Changed
- Update Azure go-amqp to 1.6.0 by @Gsantomaggio in [#96](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/96)
- refactor(publisher): reduce duplication and improve Close/OTEL safety by @Gsantomaggio in [#101](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/101)
- Replace `context.Background()` with `context.TODO()` by @Gsantomaggio in [#103](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/103)
- Bump `go.opentelemetry.io/otel/sdk` from 1.40.0 to 1.43.0 in `/docs/examples/otel_metrics` by @dependabot in [#98](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/98)

## [[1.0.0](https://github.com/rabbitmq/rabbitmq-amqp-go-client/releases/tag/v1.0.0)]

## 1.0.0 - 2026-04-20
- [Release 1.0.0](https://github.com/rabbitmq/rabbitmq-amqp-go-client/releases/tag/v1.0.0)
- First stable release.

### Added
- Add `release.yml` for changelog generation by @Gsantomaggio in [#89](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/89)
- Add support for JMS queue by @Gsantomaggio in [#91](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/91)
- Add `DelayedQueueSpecification` for Tanzu delayed queues by @Gsantomaggio in [#92](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/92)
- Add `PublishAsync` to Publisher for non-blocking message publishing by @Gsantomaggio in [#93](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/93)

### Changed
- Bump `go.opentelemetry.io/otel/sdk` from 1.40.0 to 1.43.0 in `/tests/otelmetrics` by @dependabot in [#94](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/94)

## [[0.7.0](https://github.com/rabbitmq/rabbitmq-amqp-go-client/releases/tag/v0.7.0)]

## 0.7.0 - 2026-03-17
- [Release 0.7.0](https://github.com/rabbitmq/rabbitmq-amqp-go-client/releases/tag/v0.7.0)

### Added
- Add `docs/examples/jms_queue` example for `JmsQueueSpecification`
- Add `Jms` queue type and `JmsQueueSpecification` for JMS queues
- Add code documentation by @Gsantomaggio in [#86](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/86)
- Add OpenTelemetry metrics support with semantic conventions by @Zerpet in [#84](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/84)
- Add settings to the stream queues by @Gsantomaggio in [#87](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/87)

## [[0.6.0](https://github.com/rabbitmq/rabbitmq-amqp-go-client/releases/tag/v0.6.0)]

## 0.6.0 - 2026-02-16
- [Release 0.6.0](https://github.com/rabbitmq/rabbitmq-amqp-go-client/releases/tag/v0.6.0)

### Added
- Add pre-settled option to consumer by @Gsantomaggio in [#80](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/80)
- Add default queue implementation by @Gsantomaggio in [#85](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/85)

### Changed
- Change consumer options by @Gsantomaggio in [#81](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/81)
- Rename Consumer Feature to Consumer SettleStrategy by @Gsantomaggio in [#82](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/82)

### Breaking changes
- Minor breaking change in [#82](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/82): Rename Consumer Feature to Consumer SettleStrategy. Unify all the AMQP 1.0 clients' interfaces.


## [[0.5.0](https://github.com/rabbitmq/rabbitmq-amqp-go-client/releases/tag/v0.5.0)]

## 0.5.0 - 2026-01-22
- [Release 0.5.0](https://github.com/rabbitmq/rabbitmq-amqp-go-client/releases/tag/v0.5.0)

### Breaking changes
- **RequesterOptions**: Replaced `DirectReplyTo bool` with `SettleStrategy ConsumerSettleStrategy`. Use `SettleStrategy: rabbitmqamqp.DirectReplyTo` for direct-reply-to, or leave zero value for default (dedicated reply queue). Aligns consumer/requester configuration with other AMQP 1.0 clients.
- **ConsumerOptions / amqp_types**: Renamed `ConsumerFeature` to `ConsumerSettleStrategy`, `DefaultSettle` to `ExplicitSettle`, and `Feature` field to `SettleStrategy`. Aligns with the unified settle strategy API used in other AMQP 1.0 clients.

### Added
- Add WebSocket transport support for AMQP 1.0 connections by @vedanthnyk25 in [#78](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/78)
- Add Sec-WebSocket-Protocol to the HTTP header by @Gsantomaggio in [#79](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/79)

## [[0.4.1](https://github.com/rabbitmq/rabbitmq-amqp-go-client/releases/tag/v0.4.1)]

## 0.4.1 - 2026-01-14
- [Release 0.4.1](https://github.com/rabbitmq/rabbitmq-amqp-go-client/releases/tag/v0.4.1)

### Changed
- Update azure to 1.5.1 by @Gsantomaggio in [#75](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/75)
  - Note: Azure 1.5.1 contains this fix [Azure/go-amqp#372](https://github.com/Azure/go-amqp/pull/372) needed for [#76](https://github.com/rabbitmq/rabbitmq-amqp-go-client/issues/76)

## [[0.4.0](https://github.com/rabbitmq/rabbitmq-amqp-go-client/releases/tag/v0.4.0)]

## 0.4.0 - 2025-18-11
- [Release 0.4.0](https://github.com/rabbitmq/rabbitmq-amqp-go-client/releases/tag/v0.4.0)

### Added
- Implement direct reply to feature by @Gsantomaggio in [#73](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/73)

### Fixed
- Fix log lines with badkey by @Zerpet in [#71](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/71)

### Breaking changes
- Rename RpcClient to Requester and RpcServer to Responder by @Gsantomaggio in [#72](https://github.com/rabbitmq/rabbitmq-amqp-go-client/pull/72)
