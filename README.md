<h1 align="center">🐇 RabbitMQ AMQP 1.0 Go Client</h1>

<p align="center">
  A modern, idiomatic Go client for <b>RabbitMQ 4.x</b> built on the native <b>AMQP 1.0</b> protocol.
</p>

<p align="center">
  <a href="https://pkg.go.dev/github.com/rabbitmq/rabbitmq-amqp-go-client/pkg/rabbitmqamqp"><img src="https://pkg.go.dev/badge/github.com/rabbitmq/rabbitmq-amqp-go-client/pkg/rabbitmqamqp.svg" alt="Go Reference"></a>
  <a href="https://github.com/rabbitmq/rabbitmq-amqp-go-client/actions/workflows/build-test.yaml"><img src="https://github.com/rabbitmq/rabbitmq-amqp-go-client/actions/workflows/build-test.yaml/badge.svg" alt="Build"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache%202.0%20%2F%20MPL%202.0-blue" alt="License"></a>
  <img src="https://img.shields.io/badge/RabbitMQ-4.x-FF6600?logo=rabbitmq&logoColor=white" alt="RabbitMQ 4.x">
</p>

---

## ✨ Features

- 📤 **Publish** — simple synchronous `Publish` or high-throughput `PublishAsync` with confirmations
- 📥 **Consume** — explicit, pre-settled and manual credit control (`IssueCredits`, `Pause`, `Unpause`)
- 🌊 **Streams** — offsets, timestamps, filtering and SQL stream filters
- 🔁 **RPC** — built-in `Requester` / `Responder` with Direct Reply-To
- 🛠️ **Topology management** — declare queues (quorum, classic, stream) and exchanges
- 🔌 **Resilience** — reconnection handling and reliable publishing patterns
- 🔐 **Secure** — TLS, OAuth2 (JWT) and AMQP over WebSocket
- 📈 **Observable** — OpenTelemetry metrics

## 🚀 Quick Start

```bash
go get github.com/rabbitmq/rabbitmq-amqp-go-client
```

Then jump into the [Getting Started example](docs/examples/getting_started) or watch the video:

[![Getting Started](https://img.youtube.com/vi/iR1JUFh3udI/0.jpg)](https://youtu.be/iR1JUFh3udI)

## 📚 Examples

All examples live in [`docs/examples`](docs/examples). Some highlights:

| Topic | Example |
|-------|---------|
| First steps | [getting_started](docs/examples/getting_started) |
| Async publishing | [publish_async](docs/examples/publish_async) |
| Reliable apps & reconnection | [reliable](docs/examples/reliable) |
| Streams | [streams](docs/examples/streams), [streams_filtering](docs/examples/streams_filtering), [sql_stream_filter](docs/examples/sql_stream_filter) |
| RPC | [rpc_echo_server](docs/examples/rpc_echo_server) |
| Manual credit control | [manual_credit](docs/examples/manual_credit) |
| TLS | [tls](docs/examples/tls) |
| WebSocket | [web_sockets](docs/examples/web_sockets) |
| Observability | [otel_metrics](docs/examples/otel_metrics) |

…and many more — browse the [full list](docs/examples).

## ⚡ Performance

A performance test lives in [`docs/perf_test`](docs/perf_test). The client offers two publishing modes:

| Method | Best for | Notes |
|--------|----------|-------|
| `Publish` | Simplicity | Waits for the broker outcome for each message |
| `PublishAsync` | High throughput | Confirmations delivered asynchronously; tune via `PublisherOptions` |

> [!NOTE]
> With a large `MaxInFlight`, memory usage grows because the library tracks every in-flight message.

## 📖 Documentation

- 🌐 [Client Guide on the RabbitMQ website](https://www.rabbitmq.com/client-libraries/amqp-client-libraries)
- 📦 [Go package docs](https://pkg.go.dev/github.com/rabbitmq/rabbitmq-amqp-go-client/pkg/rabbitmqamqp)
- 📝 [Changelog](CHANGELOG.md)

## 📦 Packages

The client is a wrapper around the [Azure go-amqp](https://github.com/Azure/go-amqp) client.

| Package | Purpose |
|---------|---------|
| `rabbitmqamqp` | The main package of the RabbitMQ AMQP client |
| `amqp` | The Azure AMQP client (you may not need to use it directly) |

## 🔨 Build from Source

```bash
./.ci/ubuntu/gha-setup.sh start   # start the broker (tested on Ubuntu 22 with Docker)
make test                         # run the tests
./.ci/ubuntu/gha-setup.sh stop    # stop RabbitMQ
```

## 🏢 Tanzu RabbitMQ

Features like AMQP 1.0 over WebSocket, JMS support, delayed queues and more are only available in **Tanzu RabbitMQ**. Get it [here](https://techdocs.broadcom.com/us/en/vmware-tanzu/data-solutions/tanzu-rabbitmq-oci/4-2/tanzu-rabbitmq-oci-image/site-overview.html).
