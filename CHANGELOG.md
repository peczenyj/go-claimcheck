# Changelog

All notable changes to this project will be documented in this file.

## [0.8.2] - 2026-12-06

### Changed

- Bump `gocloud.dev/pubsub/rabbitpubsub` from 0.45.0 to 0.49.0, in line with the other `gocloud.dev` modules (#90)
- Bump `github.com/rabbitmq/amqp091-go` from 1.14.0 to 1.17.0 (#90, #105)
- Bump `github.com/aws/aws-sdk-go-v2` from 1.48.1 to 1.49.0, `config` from 1.33.9 to 1.33.26, `credentials` from 1.21.4 to 1.21.7 and `service/s3` from 1.116.1 to 1.117.1 (#95, #96, #97, #98)
- Bump `github.com/IBM/sarama` from 1.61.1 to 1.62.0 and `github.com/klauspost/compress` from 1.20.3 to 1.20.4 (#105)
- Bump the test dependencies `github.com/johannesboyne/gofakes3` from 1.3.0 to 1.4.0 and `github.com/testcontainers/testcontainers-go` (with its RabbitMQ and Redpanda modules) from 0.42.0 to 0.45.0 (#105)

## [0.8.1] - 2026-12-06

### Security

- Bump `github.com/rabbitmq/amqp091-go` from 1.11.0 to 1.14.0, raising the minimum version for downstream modules
  ([GHSA-33mj-cw25-m34h](https://github.com/advisories/GHSA-33mj-cw25-m34h),
  [GHSA-c5pq-fr2g-9jpf](https://github.com/advisories/GHSA-c5pq-fr2g-9jpf),
  [GHSA-j497-x9hr-x34x](https://github.com/advisories/GHSA-j497-x9hr-x34x),
  [GHSA-27gv-rfvv-22mv](https://github.com/advisories/GHSA-27gv-rfvv-22mv),
  [GHSA-465g-fh3v-9jw4](https://github.com/advisories/GHSA-465g-fh3v-9jw4),
  [GHSA-4v58-74mf-rjx3](https://github.com/advisories/GHSA-4v58-74mf-rjx3),
  [GHSA-6c5v-hqjr-5xxp](https://github.com/advisories/GHSA-6c5v-hqjr-5xxp),
  [GHSA-r9c8-gcjp-xfwh](https://github.com/advisories/GHSA-r9c8-gcjp-xfwh),
  [GHSA-rm6m-hrcw-jw33](https://github.com/advisories/GHSA-rm6m-hrcw-jw33),
  [GHSA-xwwf-m8fg-p9q2](https://github.com/advisories/GHSA-xwwf-m8fg-p9q2),
  [GHSA-w6r9-248c-frg8](https://github.com/advisories/GHSA-w6r9-248c-frg8)).
  This module calls the RabbitMQ client directly only in its integration tests; applications reach it through `gocloud.dev/pubsub/rabbitpubsub` (#94)
- Bump the indirect dependencies `github.com/moby/go-archive` from 0.2.0 to 0.3.0 ([GHSA-hfg8-hc9c-6c3h](https://github.com/advisories/GHSA-hfg8-hc9c-6c3h))
  and `github.com/moby/sys/user` from 0.4.0 to 0.4.1 ([GHSA-mjcv-p78q-w5fw](https://github.com/advisories/GHSA-mjcv-p78q-w5fw)) (#94)

## [0.8.0] - 2026-12-06

### Changed

- Errors coming from blob stores, pub/sub drivers, serializers and transformers are now wrapped with a prefix naming the operation (for example `ccpubsub: receive: ...`, `claimcheck: delete blob: ...`, `gzip: new reader: ...`). `errors.Is` and `errors.As` keep working; a direct `==` comparison against the inner error no longer matches (#93)
- `MemSubscription.Receive` on a done context returns `ccpubsub: receive: <ctx.Err()>` instead of the bare context error; test it with `errors.Is` (#93)
- `GzipTransformer.WrapReader` and `ZstdTransformer.WrapWriter` return a nil interface on error instead of a typed nil pointer (#93)
- Replace the Taskfile with a Makefile: contributors run `make` targets instead of `task` (#93)

## [0.7.0] - 2026-11-28

### Changed

- Require Go 1.26 or newer (raised from 1.25 by the gocloud.dev/pubsub/kafkapubsub v0.49.0 upgrade)
- Fix gci formatting in offload_test.go

### Deprecated

- `Options.MaxBatchSize` in favour of `Options.MaxDownloadSize` (the old field is still honoured)
- `LengthPrefixedSerializer`

### Fixed

- *(core)* Apply API polish and improve reliability
- *(ccpubsub)* Improve Ack() semantic fragility
- *(ccpubsub)* Remove producer throughput bottleneck

### Documentation

- Point SLSA badge at the project attestations page
- Add per-version comparison links to CHANGELOG
- Remove deprecated Go Report Card badge

## [0.6.0] - 2026-05-25

### Bug Fixes

- Avoid redundant Attributes call and prevent orphaned blobs in Offload
- Optimize LengthPrefixedSerializer and fix README example
- Fail closed when VerifyChecksum is set but no usable MD5 is available
- Surface corrupt and unsupported control messages instead of silent inline
- Make MemSubscription.Push safe after Shutdown
- Bound zero-config buffer and decouple periodic flush timeout from interval

### Documentation

- Fix checksum claim, retitle AGENTS.md, note producer concurrency limit

### Security

- Generate SLSA build provenance for releases

## [0.5.0] - 2026-05-25

### Bug Fixes

- Add timeout to background flush to prevent deadlock
- Only verify checksum on EOF to prevent error masking
- Ensure topic shuts down even if flush fails
- Address various edge cases and coverage gaps

### Miscellaneous Tasks

- Update changelog for v0.5.0

## [0.4.0] - 2026-05-24

### Documentation

- Document conditional offload (MinSize) and correct its comment

### Features

- Send sub-MinSize messages inline instead of offloading

### Miscellaneous Tasks

- Update changelog
- Release v0.4.0

### Testing

- Strengthen MinSize=0 back-compat test with round-trip assertion

## [0.3.0] - 2026-05-24

### Bug Fixes

- Delete orphaned blob when publish fails after offload

### Documentation

- Correct unimplemented MinSize and encryption claims
- Document blob retention (ack-deletes + lifecycle policies)

### Features

- Stamp created_at into blob metadata when InjectBlobMetadata is set
- WrapSubscription takes SubscriptionOptions (adds AckDeletes flag)
- Add AckDeletes mode and Batch.AckAndDelete (ack then delete)

### Miscellaneous Tasks

- Update changelog
- Release v0.3.0

### Testing

- Add end-to-end produce-consume-ackdeletes round trip

## [0.2.0] - 2026-05-24

### Documentation

- Add tested slog Observer example
- Document Observer and OpenTelemetry adapter pattern

### Features

- Add Observer hooks for offload and read
- Fire ReadDone for inline ccpubsub batches

### Miscellaneous Tasks

- Update changelog
- Release v0.2.0

## [0.1.0] - 2026-05-24

### Documentation

- Clarify WrapTopic always-offload default and embedding caveat
- Document integration tests and CLAIMCHECK_IT_* env vars
- Add WrapTopic quick-start example and fix MinSize wording
- Add core claimcheck package (DIY offload/read) section
- Rewrite around core + ccpubsub; remove legacy extpubsub
- Replace informal "magic" wording with "Pub/Sub integration layer"
- Restructure Quick Start as progressive, tested examples

### Features

- Make WrapTopic offload large messages per-message
- *(core)* Add Message and ControlMessage envelope
- *(core)* Add Noop and Gzip transformers
- *(core)* Add Serializer interface and JSONLines streaming decoder
- *(core)* Add Options and SetDefaults
- *(core)* Add length-prefixed serializer with uint32 and size guard
- *(core)* Add Offload
- *(core)* Add Open, Read, batch-size limiter, and checksum verification
- *(core)* Add Delete
- *(ccpubsub)* Add Subscription interface, Batch, and in-memory impl
- *(ccpubsub)* Add WrapSubscription adapter over gocloud *pubsub.Subscription
- *(ccpubsub)* Add Topic interface and buffering send wrapper
- *(core)* Add zstd transformer

### Miscellaneous Tasks

- Update changelog
- Update changelog
- Update changelog
- Release v0.1.0

### Refactor

- Extract shared offload helper from topic.SendBatch

### Testing

- Cover functional WrapTopic offload, passthrough, and error path
- Assert failed WrapTopic offload publishes no control message
- Add claim-check integration test over real broker + blob
- Split integration test into Kafka, RabbitMQ, and external cases
- *(core)* Add DIY round-trip example and satisfy lint
- *(ccpubsub)* Add end-to-end receive round-trip and satisfy lint
- *(ccpubsub)* Cover background FlushInterval timer
- *(ccpubsub)* Add end-to-end send/receive round-trip and satisfy lint

### Build

- Add integration-test dependencies
- Add test:integration task

## [0.0.1] - 2026-05-22

### Bug Fixes

- Update golangci-lint config for v2 and fix lint issues
- Use full semver for golangci-lint version in CI
- Resolve testify dependency, mockery config, and improve driver reliability
- *(ci)* Use goinstall mode for golangci-lint
- *(ci)* Restore golangci-lint v2 configuration and align version

### Documentation

- Update README with installation, usage, and contribution guidelines

### Features

- Implement core claim-check pattern with dual-layer API
- *(task)* Add test:race and test:coverage tasks
- *(task)* Add clean task to remove coverage artifacts
- Implement message size threshold and update documentation

### Miscellaneous Tasks

- *(ci)* Fix action version
- *(ci)* Fix action version again
- *(buildfiles)* Create a minimalistic makefile just in case we call it
- *(deps)* Bump google.golang.org/grpc from 1.77.0 to 1.79.3
- Remove mockery
- Update badges
- Add codecov
- Update taskfile
- Update taskfile
- Update release workflow
- Bump version

### Refactor

- Rename integration tests to scenario tests

### Security

- Add explicit permissions to CI workflow

### Styling

- Fix gci formatting in tests
- Fix gci formatting in serializer_test.go

### Testing

- Increase coverage for serializers

### Ci

- *(linter)* Fix golangci configuration

[0.8.2]: https://github.com/peczenyj/go-claimcheck/compare/v0.8.1..v0.8.2
[0.8.1]: https://github.com/peczenyj/go-claimcheck/compare/v0.8.0..v0.8.1
[0.8.0]: https://github.com/peczenyj/go-claimcheck/compare/v0.7.0..v0.8.0
[0.7.0]: https://github.com/peczenyj/go-claimcheck/compare/v0.6.0..v0.7.0
[0.6.0]: https://github.com/peczenyj/go-claimcheck/compare/v0.5.0..v0.6.0
[0.5.0]: https://github.com/peczenyj/go-claimcheck/compare/v0.4.0..v0.5.0
[0.4.0]: https://github.com/peczenyj/go-claimcheck/compare/v0.3.0..v0.4.0
[0.3.0]: https://github.com/peczenyj/go-claimcheck/compare/v0.2.0..v0.3.0
[0.2.0]: https://github.com/peczenyj/go-claimcheck/compare/v0.1.0..v0.2.0
[0.1.0]: https://github.com/peczenyj/go-claimcheck/compare/v0.0.1..v0.1.0
[0.0.1]: https://github.com/peczenyj/go-claimcheck/tree/v0.0.1

<!-- generated by git-cliff -->
