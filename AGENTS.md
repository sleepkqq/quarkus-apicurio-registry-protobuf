# Agent Guidelines — quarkus-apicurio-registry-protobuf

A Quarkus extension that makes the **Apicurio Registry Kafka Protobuf serde** work in **GraalVM
native** mode (the official Quarkus Apicurio extensions only cover Avro and JSON Schema).

## Modules

```
runtime/             — extension runtime: pulls the Apicurio protobuf serde, no extension logic
deployment/          — build steps (ApicurioRegistryProtobufProcessor): native reflection,
                       runtime-init, message-class auto-scan, build-time config
integration-tests/   — Java app + @QuarkusTest/@QuarkusIntegrationTest round-trips (JVM + native)
example-model/       — STANDALONE Maven project (NOT a reactor module): example schema jar with
                       Java- and Kotlin-generated protobuf, consumed by integration-tests
```

Coordinates: `com.github.sleepkqq.quarkus-apicurio-registry-protobuf:quarkus-apicurio-registry-protobuf`
(+ `-deployment`). GitHub repo and Packages: `sleepkqq/quarkus-apicurio-registry-protobuf`.
Java packages remain under `com.sleepkqq.*`.

## Build & test

```bash
mvn clean install -DskipTests                 # runtime + deployment (reactor)
mvn -f example-model/pom.xml clean install     # the example schema jar (separate build, run first)
mvn -f integration-tests/pom.xml test          # JVM round-trips (Docker required)
mvn -f integration-tests/pom.xml verify -Dnative -Dquarkus.native.container-build=true   # native
```

- The native integration profile selects Quarkus's UBI 10 GraalVM Community Edition builder
  for JDK 25 when using Docker (`container-build`).
- `integration-tests` is NOT in the parent `<modules>` (released separately) — always build it with `-f`.
- Build `example-model` and install the extension before running the integration tests.

## Conventions

- **Java + Maven only.** Do not rewrite the extension in Kotlin/Gradle: `quarkus create extension`
  is Maven-only, and Kotlin `@BuildStep` classes silently drop from `quarkus-build-steps.list`
  (quarkusio/quarkus#35110). Target Java 21.
- **No explanatory comments in code.** Put the "why" in commits / this file, not inline.
- Every third-party dependency and plugin version lives in a pom `<properties>` block, referenced
  by `${...}`. The project version is single-sourced via the Maven CI-friendly `${revision}`
  property (parent `<version>` and every child `<parent><version>` reference it); bump `<revision>`
  to match each git tag — that is the only place the release version lives.
- Indentation: tabs.

## How the extension works (deployment build steps)

- Registers the Apicurio protobuf serde stack + `com.google.protobuf` runtime for reflection.
- **Runtime-initializes** protobuf descriptor code (`com.google.protobuf`, the Apicurio gencode
  packages, and discovered message packages) so a single consistent descriptor registry exists —
  protobuf-java 4.x cannot be build-time-initialized.
- **Auto-scans** the Jandex index for `com.google.protobuf.GeneratedMessage` subclasses and
  registers each message + `Builder`/enum for reflection (typed deserialization, no manual config).
- Config (`quarkus.apicurio.registry.protobuf.*`): `index-dependencies` (group:artifact list to
  Jandex-index schema jars that ship no index), `message-classes` (explicit FQCNs),
  `register-message-classes` (toggle auto-scan).

## Hard-won gotchas (don't regress)

- **Message classes must come from a dependency jar**, not application or reactor/workspace
  classes. The Apicurio serde resolves the return-class from Quarkus' base classloader, which sees
  dependency jars only. This is why `example-model` is a standalone build, not a reactor module.
- **Apicurio version skew**: the 3.2.4 protobuf serde pins older (3.1.x) transitive serde modules;
  the parent pom force-aligns the whole `io.apicurio` serde stack to `${apicurio.version}`.
- **Confluent serde and Kafka client**: Confluent 8.4 uses Kafka 4.4's internal `ByteUtils`.
  The runtime declares the Apache client explicitly to override Quarkus 4.0's Kafka 4.2.2
  baseline. Exclude the Confluent client from both the serializer and logical-types paths.
  Verify the consumer's resolved Kafka client and Protobuf round trip after either version changes.
- **Confluent schema rules**: the protobuf serializer needs the logical-types JAR for native
  provenance projection. Keep the optional schema-rule executors out of its transitive dependencies.
  The imported Jackson BOM keeps Jackson 3 modules and the shared annotations aligned.
- **Jackson native compatibility**: Quarkus 4.0.1 substitutes `OptionalHandlerFactory` and
  requires its `CLASS_DOM_DOCUMENT` field. Jackson 3.3 removed that field. Verify native
  compilation before advancing the Jackson BOM beyond the compatible 3.2 line.
- **protobuf gencode > runtime**: Apicurio's `schema-util-protobuf` gencode (4.34.1) must be ≤ the
  runtime protobuf-java. The runtime declares the Protobuf jars directly so Gradle consumers
  resolve the managed `${protobuf.version}` as well.
- **Docker ≥ 25/29 vs Testcontainers**: docker-java negotiates API 1.32 (rejected). The IT pins
  `-Dapi.version=1.43` in the surefire/failsafe `argLine`.
- Protobuf codegen uses the **ascopes protobuf-maven-plugin** (`kotlinEnabled` for the Kotlin DSL);
  `protocVersion` must match `${protobuf.version}`.

## Publishing

`distributionManagement` targets GitHub Packages (`sleepkqq`). `mvn deploy` with GitHub
credentials (a server entry matching the `github` repo id in `~/.m2/settings.xml`).

`jitpack.yml` (JDK 21, `mvn clean install -DskipTests`) lets JitPack build the artifacts on demand.
Quarkus resolves the deployment artifact by the Maven coordinates in the runtime JAR's extension
descriptor. Verify that JitPack serves the parent POM and both modules under the release tag.
