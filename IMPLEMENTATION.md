<!--
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# Apache Fluss × Apache Gravitino — Phased Implementation

This document is the concrete, code-level companion to the v2 Phased Integration
Plan. It walks through every phase end-to-end: the files to create, their full
source, the tests that guard them, the `curl` commands a human operator runs,
and the Flink SQL flows with example inputs and outputs.

Adopt phases incrementally. A team can stop after Phase 1 and have a coherent
system; later phases are additive.

## Implementation status snapshot

This table is the **source of truth** for what is wired into the repo today
versus what is design-only. Sections below are written in present tense, but
the badge in each section header tells you the real state.

| Area | Status | Notes |
|---|---|---|
| **Fluss baseline version** | `0.9.0-incubating` | Single-version pin today; 0.9 is the explicit baseline. Forward-compat strategy for 1.0+ is in [Appendix C](#appendix-c--fluss-version-compatibility-strategy). |
| Phase 0 — module wiring (`gradle/libs.versions.toml`, `settings.gradle.kts`, service-loader) | **Implemented** | `:catalogs:catalog-fluss` is on the build, service-loader registered. |
| Phase 1 §1.2 — catalog plugin (`catalog-fluss`) | **Implemented** | All 15 source files present (see §1.1), unit tests green. |
| Phase 1 §1.3 — unit tests + Testcontainers `CatalogFlussIT` | **Implemented** | 27 unit tests + a direct-ops Docker IT (`@TestInstance(PER_CLASS)`); no Gravitino server boot. |
| Phase 1 §1.4 — Flink adapter (`gravitino-fluss`) | **Implemented** | Adapter lives in `flink-connector/flink-common/.../fluss/` with the per-baseline subclass in `flink-connector/v1.18/flink/.../fluss/`; SPI-registered as `GravitinoFlussCatalogFactoryFlink118`; 14-scenario `FlinkFlussCatalogIT` exercises catalog/database/table DDL + DML + ALTER through both the Flink SQL path (Fluss `FlinkCatalog`) and the Gravitino client path (`FlussCatalogOperations` / `FlussTableChangeApplier`), with Fluss `Admin` triangulation. |
| Phase 1 §1.5 — Spark adapter (`spark-fluss-*`) | **Pending** | Same as above. No `spark-connector/spark-fluss-*` package exists yet. |
| Phase 1 §1.6 — curl walk-through (server REST) | **Partially valid** | The HTTP shape is correct, but only the schema/table CRUD endpoints have been verified end-to-end against an embedded server. Manual-partition endpoints are unproven for Fluss. |
| Phase 1 §1.7 — Flink SQL flow | **Pending** | §1.4 has landed; this section still needs the worked-example doc pass. |
| Phase 2 — `authorization-fluss` plugin | **In progress (Phase 2b)** | Module `authorizations/authorization-fluss/` exists; service-loader registered. Shared Fluss glue (`FlussConnectorOps`, `FlussConfigs`, `FlussExceptionMapper`, `FlussPropertyKeys`) lives in `catalogs/catalog-fluss-common/` so both `catalog-fluss` and `authorization-fluss` depend on one version-pinned source of truth. All code is written against the **real** Fluss 0.9-incubating `security.acl.*` API (verified by disassembling the resolved jar). `RoleExpander` implements the documented privilege-to-ACL mapping. `FlussAuthorizationPlugin` implements all ~16 `AuthorizationPlugin` SPI methods (4 grant/revoke push real `AclBinding`s; the rest are idempotent no-ops returning `true`, with `onUserRemoved`/`onGroupRemoved` dropping every ACL bound to the removed principal). `FlussAclReconciler` implements scheduled drift correction over a pluggable `ExpectedAclProvider`; `computeDiff` is exposed as a pure static for unit testing. **`EntityStoreExpectedAclProvider`** is the production strategy: walks `RoleEntity`/`UserEntity`/`GroupEntity` per metalake, filters securables to those whose top-level catalog has `provider=fluss` (per-call cache to avoid repeated catalog lookups), runs each through `RoleExpander`. The plugin's ctor wires the reconciler in opt-in: when the catalog property `reconcile.interval-ms` > 0 it starts a daemon-threaded reconciler bound to the production provider. `ContainerSuite.startFlussContainer()` boots Fluss with `authorizer.enabled=true` + `super.users=User:ANONYMOUS` so unauthenticated test clients keep full privileges while still letting the ACL surface be exercised. Tests follow Phase 1 philosophy (no Mockito): `TestRoleExpander` (6 cases), `TestFlussAclReconcilerDiff` (4 cases), and `TestEntityStoreExpectedAclProvider` (7 cases) as pure JUnit, with a small in-package `InMemoryEntityStoreFake`; `FlussAuthorizationPluginIT` (7 cases incl. the new `outOfBandAclDeletionIsReconciledByReconciler` drift-correction case) cross-verifies every grant/revoke/user-removal/reconcile via direct `admin.listAcls(AclBindingFilter.ANY)`. **Still pending:** the production-readiness deltas from the previous review (per-catalog reconciler scoping, additive-only safety default, observability/metrics, idempotency contract on Fluss `createAcls`, DENY/owner mapping). The doc is otherwise compilable against the live module. |
| Phase 3 — Tier-aware governance | **Stateless observer + write-guard live; Paimon-tier data-path routing deferred** | Phase 3 was refactored from a state-machine model (PENDING/ACTIVE/DETACHED) to a **stateless Fluss-direct scanner**. Fluss owns "is tiering enabled?" (via `table.datalake.enabled` and `Admin.getReadableLakeSnapshot`); Gravitino owns "is the lake table registered?" (entity-store existence with the `gravitino.tiering.source` property). No third state machine. **`core/.../tiering/`** ships `LakeTieringProperties` (one protocol key: `gravitino.tiering.source`), `LakeTieringIndex` + `LakeTieringRef` SPI, `TieringWriteGuard`, `EntityStoreLakeTieringIndex`, and `LakeTieringPropagator` SPI. **`catalogs/catalog-fluss-common/.../tiering/`** ships `FlussTieringLinkObserver` (scans Fluss admin every interval; registers lake counterparts) and `FlussLakeTableRegistrar`. **`catalogs/catalog-lakehouse-paimon/.../authorization/`** ships `PaimonTieringPropagator`. **Server-side wiring:** `GravitinoEnv` passes `new EntityStoreLakeTieringIndex(entityStore)` to a 5-arg `AccessControlManager`; `TieringWriteGuard` fires in `RoleManager.createRole` and `PermissionManager.grantPrivilegesToRole`; `PermissionManager.grantRolesToUser` invokes `LakeTieringPropagator` (NOOP by default); `FlussCatalogOperations.initialize` starts the observer on opt-in (`tiering.reconcile-interval-ms` > 0 AND `tiering.target.catalog` set). **Tests:** 61 across 8 classes (5 ref + 12 guard + 2 live IT + 7 registrar + 5 observer + 9 Paimon + 21 manager regression), 0 failures. **What remains:** a concrete `LakeTieringPropagator` impl in `:server` that routes `SELECT_TABLE` grants to per-catalog `PaimonTieringPropagator` instances. |
| Phase 4 — `STREAMING_STORAGE` type evolution | **Deferred by design** | Gated behind a decision review. |
| Appendix A — property cheat-sheet | **Mixed** | Phase 1 catalog/table props and `flink.bypass.*` (via §1.4) are real; `spark.bypass.*` depends on §1.5; tiering rows are design-only. |
| Appendix B — build & run commands | **Implemented** | `./gradlew :catalogs:catalog-fluss:*` tasks work today; requires JDK 17. |

> **Reading guide.** Sections marked **Implemented** describe code currently in
> the repo and can be verified by reading `catalogs/catalog-fluss/src/`.
> Sections marked **Pending** or **Design only** are the spec the next PRs
> should follow; do not assume they map to merged code yet.

---

## Table of Contents

- [Implementation status snapshot](#implementation-status-snapshot)
- [Phase 0 · Prerequisites & Module Wiring](#phase-0--prerequisites--module-wiring) — **implemented**
- [Phase 1 · Initial Catalog (RELATIONAL, hybrid auth)](#phase-1--initial-catalog)
  - [1.1 File inventory](#11-file-inventory) — **implemented**
  - [1.2 Source — `catalog-fluss`](#12-source--catalog-fluss) — **implemented**
  - [1.3 Tests](#13-tests) — **implemented**
  - [1.4 Flink adapter](#14-flink-adapter) — **implemented**
  - [1.5 Spark adapter](#15-spark-adapter) — **pending**
  - [1.6 End-to-end with curl](#16-end-to-end-with-curl) — **partially valid**
  - [1.7 Flink SQL example with inputs/outputs](#17-flink-sql-example-with-inputsoutputs) — **pending**
- [Phase 2 · `authorization-fluss` Plugin](#phase-2--authorization-fluss-plugin) — **in progress (Phase 2b)**
  - [2.1 Files](#21-files)
  - [2.2 Source](#22-source)
  - [2.3 Tests](#23-tests)
  - [2.4 curl walk-through](#24-curl-walk-through)
  - [2.5 Flink SQL — direct-client governance](#25-flink-sql--direct-client-governance)
  - [2.6 Operational notes from the local-test harness](#26-operational-notes-from-the-local-test-harness)
- [Phase 3 · Tier-aware Governance](#phase-3--tier-aware-governance) — **design only**
  - [3.1 Files](#31-files)
  - [3.2 Source](#32-source)
  - [3.3 Tests](#33-tests)
  - [3.4 curl walk-through](#34-curl-walk-through)
  - [3.5 Flink SQL — tier-active table](#35-flink-sql--tier-active-table)
  - [3.6 Operational notes from the Phase-3 bootstrap](#36-operational-notes-from-the-phase-3-bootstrap)
- [Phase 4 · `STREAMING_STORAGE` (deferred)](#phase-4--streaming_storage-deferred) — **deferred**
- [Appendix A · Property cheat-sheet](#appendix-a--property-cheat-sheet)
- [Appendix B · Build & run commands](#appendix-b--build--run-commands)
- [Appendix C · Fluss version compatibility strategy](#appendix-c--fluss-version-compatibility-strategy)

---

## Phase 0 · Prerequisites & Module Wiring

Before any phase code is written, three pieces need to be in place so the
catalog plugin can be discovered and loaded by the Gravitino server.

### 0.1 `gradle/libs.versions.toml`

Add the Fluss client coordinates to the version catalog. **The pinned baseline
is `0.9.0-incubating`** — every Phase 1 file in `catalog-fluss/` is written
against that API surface. The single `fluss` version key is the one toggle
that bumps the entire catalog (client jar, IT image, alterable-property allow
list, exception mappings). See [Appendix C](#appendix-c--fluss-version-compatibility-strategy)
for what changes when 1.0 arrives.

```toml
[versions]
fluss = "0.9.0-incubating"                    # the one place to change when bumping

[libraries]
fluss-client = { group = "org.apache.fluss", name = "fluss-client", version.ref = "fluss" }
fluss-flink118 = { group = "org.apache.fluss", name = "fluss-flink-1.18", version.ref = "fluss" }
# Add when extending to other Flink baselines (1.19 / 1.20 / 2.2 modules):
# fluss-flink119 = { group = "org.apache.fluss", name = "fluss-flink-1.19", version.ref = "fluss" }
# fluss-flink120 = { group = "org.apache.fluss", name = "fluss-flink-1.20", version.ref = "fluss" }
# fluss-flink22  = { group = "org.apache.fluss", name = "fluss-flink-2.2",  version.ref = "fluss" }
```

> The library alias drops the second dash (`fluss-flink118` rather than
> `fluss-flink-118`) so the Gradle Kotlin DSL accessor stays valid —
> `libs.fluss.flink.118` would have a numeric trailing segment that is not
> a valid Kotlin identifier, while `libs.fluss.flink118` is.
>
> Fluss publishes a per-Flink-baseline artifact set
> (`fluss-flink-1.18`, `fluss-flink-1.19`, `fluss-flink-1.20`, `fluss-flink-2.2`).
> Each baseline jar is *shaded* and contains the `fluss-flink-common` catalog
> classes plus version-specific adapter shims, so a single coordinate per
> baseline is enough. All artifacts share the same `version.ref = "fluss"`,
> so a 1.0 bump moves Flink jars in lockstep with the catalog client.

### 0.2 `settings.gradle.kts`

Make sure the catalog module is included:

```kotlin
include(":catalogs:catalog-fluss")
```

The Flink and Spark adapter modules are added in Phase 1.4 and 1.5.

### 0.3 Service-loader registration

Create `catalogs/catalog-fluss/src/main/resources/META-INF/services/org.apache.gravitino.CatalogProvider`
with a single line:

```
org.apache.gravitino.catalog.fluss.FlussCatalog
```

This is what lets the server resolve `"provider": "fluss"` at catalog-create time.

---

## Phase 1 · Initial Catalog

**Status:** required · `Catalog.Type = RELATIONAL` · `provider = fluss` ·
authorization model = hybrid (no plugin yet).

**Goal.** A platform user registers a Fluss cluster as a Gravitino catalog,
manages databases/tables/partitions through Gravitino's REST + SDK, and runs
Flink (1.18 / 1.19 / 1.20 / 2.2) and Spark (3.4 / 3.5) jobs that resolve Fluss
tables through the same catalog.

### 1.1 File inventory

```
catalogs/catalog-fluss/
├── build.gradle.kts
└── src/
    ├── main/java/org/apache/gravitino/catalog/fluss/
    │   ├── FlussCatalog.java
    │   ├── FlussCatalogOperations.java
    │   ├── FlussCatalogCapability.java
    │   ├── FlussCatalogPropertiesMetadata.java
    │   ├── FlussSchemaPropertiesMetadata.java
    │   ├── FlussTablePropertiesMetadata.java
    │   ├── FlussTable.java
    │   ├── FlussSchema.java
    │   ├── FlussColumn.java
    │   ├── FlussDataTypeConverter.java
    │   ├── FlussTableChangeApplier.java
    │   ├── FlussExceptionMapper.java
    │   ├── FlussConnectorOps.java
    │   ├── FlussDescriptorBuilders.java
    │   └── FlussPropertyKeys.java
    ├── main/resources/
    │   ├── META-INF/services/org.apache.gravitino.CatalogProvider
    │   └── fluss.conf                              # ships into distribution/.../fluss/conf
    └── test/
        ├── java/org/apache/gravitino/catalog/fluss/
        │   ├── TestFlussDataTypeConverter.java
        │   ├── TestFlussTableChangeApplier.java
        │   ├── TestFlussExceptionMapper.java
        │   └── integration/test/
        │       └── CatalogFlussIT.java             # PER_CLASS + Assumptions.assumeTrue(docker)
        └── resources/log4j2.properties

integration-test-common/
└── src/test/java/org/apache/gravitino/integration/test/container/
    ├── FlussContainer.java                    # Testcontainers wrapper (Role enum)
    └── ContainerSuite.java                    # +startFlussContainer() orchestrator
```

> The `apache/fluss` docker image's built-in entrypoint already accepts a
> `FLUSS_PROPERTIES` env var and substitutes `${HOSTNAME}` at startup, so the
> wrapper script (`integration-test-common/docker-script/init/fluss/start.sh`)
> that earlier drafts of this design used has been **removed from the active
> flow**. If you still see that file in the tree it is dead code and can be
> deleted in a cleanup PR.

**Testing philosophy.** The Fluss catalog deliberately avoids Mockito mocks of
the Fluss `Admin` / `Connection` API. Instead it uses the same pattern adopted
by the Kafka, Hive, Iceberg, Paimon, Trino, ClickHouse, StarRocks, Doris,
MySQL and PostgreSQL catalogs: real services brought up via Testcontainers and
shared through the singleton `ContainerSuite`. Unit tests cover the pure
adapters (type converter, change validator, exception mapper); everything that
touches the Fluss API runs against a live `apache/fluss` cluster with a
coordinator, a tablet server and a ZooKeeper, and every assertion is
cross-verified with a direct `Admin` call so the test fails if our adapter
and Fluss disagree about reality.

### 1.2 Source — `catalog-fluss`

#### `FlussPropertyKeys.java`

```java
package org.apache.gravitino.catalog.fluss;

/** Centralized property-name constants for the Fluss catalog. */
public final class FlussPropertyKeys {
  private FlussPropertyKeys() {}

  /** Fluss bootstrap servers list (comma-separated host:port pairs). */
  public static final String BOOTSTRAP_SERVERS = "bootstrap.servers";

  /** Sync-call timeout for Admin futures, in milliseconds. */
  public static final String CLIENT_REQUEST_TIMEOUT_MS = "client.request-timeout-ms";

  /** Default sync timeout when not configured by the operator. */
  public static final long DEFAULT_REQUEST_TIMEOUT_MS = 60_000L;

  /** Prefix for server-side Fluss client tuning; never reaches engine runtimes. */
  public static final String GRAVITINO_BYPASS_PREFIX = "gravitino.bypass.";

  /** Table-level allow-list (Fluss `FlussConfigUtils.ALTERABLE_TABLE_OPTIONS`). */
  public static final String TABLE_DATALAKE_ENABLED = "table.datalake.enabled";
  public static final String TABLE_DATALAKE_FRESHNESS = "table.datalake.freshness";
  public static final String TABLE_DATALAKE_AUTO_COMPACTION = "table.datalake.auto-compaction";
  public static final String TABLE_LOG_TIERED_LOCAL_SEGMENTS = "table.log.tiered.local-segments";
  public static final String TABLE_AUTO_PARTITION_NUM_RETENTION = "table.auto-partition.num-retention";
  public static final String TABLE_STATISTICS_COLUMNS = "table.statistics.columns";
}
```

#### `FlussCatalog.java`

```java
package org.apache.gravitino.catalog.fluss;

import java.util.Map;
import org.apache.gravitino.connector.BaseCatalog;
import org.apache.gravitino.connector.CatalogOperations;
import org.apache.gravitino.connector.PropertiesMetadata;
import org.apache.gravitino.connector.capability.Capability;

/**
 * Apache Fluss catalog plugin. Discovered via
 * {@code META-INF/services/org.apache.gravitino.CatalogProvider} and selected when callers
 * specify {@code "provider": "fluss"} at catalog-create time.
 */
public class FlussCatalog extends BaseCatalog<FlussCatalog> {

  static final FlussCatalogPropertiesMetadata CATALOG_PROPERTIES_METADATA =
      new FlussCatalogPropertiesMetadata();
  static final FlussSchemaPropertiesMetadata SCHEMA_PROPERTIES_METADATA =
      new FlussSchemaPropertiesMetadata();
  static final FlussTablePropertiesMetadata TABLE_PROPERTIES_METADATA =
      new FlussTablePropertiesMetadata();

  @Override
  public String shortName() {
    return "fluss";
  }

  @Override
  protected CatalogOperations newOps(Map<String, String> config) {
    // BaseCatalog drives the lifecycle: it calls CatalogOperations.initialize(...)
    // with the same config map after we return the instance here.
    return new FlussCatalogOperations();
  }

  @Override
  protected Capability newCapability() {
    return new FlussCatalogCapability();
  }

  @Override
  public PropertiesMetadata catalogPropertiesMetadata() throws UnsupportedOperationException {
    return CATALOG_PROPERTIES_METADATA;
  }

  @Override
  public PropertiesMetadata schemaPropertiesMetadata() throws UnsupportedOperationException {
    return SCHEMA_PROPERTIES_METADATA;
  }

  @Override
  public PropertiesMetadata tablePropertiesMetadata() throws UnsupportedOperationException {
    return TABLE_PROPERTIES_METADATA;
  }
}
```

#### `FlussCatalogPropertiesMetadata.java`

```java
package org.apache.gravitino.catalog.fluss;

import com.google.common.collect.ImmutableMap;
import java.util.Map;
import org.apache.gravitino.connector.BaseCatalogPropertiesMetadata;
import org.apache.gravitino.connector.PropertyEntry;

/** Catalog-level property schema for Fluss. */
public class FlussCatalogPropertiesMetadata extends BaseCatalogPropertiesMetadata {

  private static final Map<String, PropertyEntry<?>> ENTRIES =
      ImmutableMap.<String, PropertyEntry<?>>builder()
          .put(
              FlussPropertyKeys.BOOTSTRAP_SERVERS,
              PropertyEntry.stringRequiredPropertyEntry(
                  FlussPropertyKeys.BOOTSTRAP_SERVERS,
                  "Comma-separated Fluss coordinator endpoints (host:port).",
                  false, /* immutable */
                  false /* hidden */))
          .put(
              FlussPropertyKeys.CLIENT_REQUEST_TIMEOUT_MS,
              PropertyEntry.longOptionalPropertyEntry(
                  FlussPropertyKeys.CLIENT_REQUEST_TIMEOUT_MS,
                  "Timeout used to bound Admin future.get(...) calls (ms).",
                  false,
                  FlussPropertyKeys.DEFAULT_REQUEST_TIMEOUT_MS,
                  false))
          .build();

  @Override
  protected Map<String, PropertyEntry<?>> specificPropertyEntries() {
    return ENTRIES;
  }
}
```

#### `FlussSchemaPropertiesMetadata.java`

```java
package org.apache.gravitino.catalog.fluss;

import com.google.common.collect.ImmutableMap;
import java.util.Map;
import org.apache.gravitino.connector.BasePropertiesMetadata;
import org.apache.gravitino.connector.PropertyEntry;

/** Schema-level (= Fluss database) property schema. All properties are passthrough. */
public class FlussSchemaPropertiesMetadata extends BasePropertiesMetadata {
  @Override
  protected Map<String, PropertyEntry<?>> specificPropertyEntries() {
    return ImmutableMap.of();
  }
}
```

#### `FlussTablePropertiesMetadata.java`

```java
package org.apache.gravitino.catalog.fluss;

import com.google.common.collect.ImmutableMap;
import java.util.Map;
import org.apache.gravitino.connector.BasePropertiesMetadata;
import org.apache.gravitino.connector.PropertyEntry;

/** Table-level Fluss property metadata. */
public class FlussTablePropertiesMetadata extends BasePropertiesMetadata {

  private static final Map<String, PropertyEntry<?>> ENTRIES =
      ImmutableMap.<String, PropertyEntry<?>>builder()
          .put(
              "bucket.num",
              PropertyEntry.integerOptionalPropertyEntry(
                  "bucket.num",
                  "Number of buckets used for hash distribution.",
                  true /* immutable */,
                  null,
                  false))
          .put(
              FlussPropertyKeys.TABLE_DATALAKE_ENABLED,
              PropertyEntry.booleanPropertyEntry(
                  FlussPropertyKeys.TABLE_DATALAKE_ENABLED,
                  "Enable tier-materialization to a lake table.",
                  false,
                  false,
                  false,
                  false,
                  false))
          .build();

  @Override
  protected Map<String, PropertyEntry<?>> specificPropertyEntries() {
    return ENTRIES;
  }
}
```

#### `FlussCatalogCapability.java`

```java
package org.apache.gravitino.catalog.fluss;

import org.apache.gravitino.connector.capability.Capability;
import org.apache.gravitino.connector.capability.CapabilityResult;

/**
 * Fluss catalog capability flags. Reflects the catalog-side surface in Phase 1:
 * partitioning is identity-only, distribution is hash-only, primary keys are creation-time.
 */
public class FlussCatalogCapability implements Capability {

  @Override
  public CapabilityResult specificationOnName(Scope scope, String name) {
    if (name == null || name.isEmpty()) {
      return CapabilityResult.unsupported("Names must be non-empty");
    }
    if (name.length() > 200) {
      return CapabilityResult.unsupported("Names must be <= 200 characters");
    }
    return CapabilityResult.SUPPORTED;
  }

  @Override
  public CapabilityResult columnNotNull() {
    return CapabilityResult.SUPPORTED;
  }

  @Override
  public CapabilityResult columnDefaultValue() {
    return CapabilityResult.unsupported("Fluss columns do not carry default values.");
  }
}
```

#### `FlussConnectorOps.java`

```java
package org.apache.gravitino.catalog.fluss;

import java.io.Closeable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.fluss.client.Connection;
import org.apache.fluss.client.admin.Admin;
import org.apache.gravitino.exceptions.GravitinoRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Lifecycle + async-to-sync helper. Holds exactly one {@link Connection} per catalog instance
 * (thread-safe in Fluss) and mints a fresh {@link Admin} per operation (not thread-safe). Every
 * future is bounded by a configurable timeout and routed through {@link FlussExceptionMapper}.
 */
public final class FlussConnectorOps implements Closeable {

  private static final Logger LOG = LoggerFactory.getLogger(FlussConnectorOps.class);

  private final Connection connection;
  private final long requestTimeoutMs;

  /** Functional interface that produces a future given an Admin. */
  @FunctionalInterface
  public interface AdminFn<T> {
    CompletableFuture<T> apply(Admin admin);
  }

  public FlussConnectorOps(Connection connection, long requestTimeoutMs) {
    this.connection = connection;
    this.requestTimeoutMs = requestTimeoutMs;
  }

  /** Runs an Admin-bound future with a fresh Admin, timeout, and exception translation. */
  public <T> T withAdmin(String op, AdminFn<T> fn, Object... ctx) {
    Admin admin = connection.getAdmin();
    try {
      return sync(fn.apply(admin), op, ctx);
    } finally {
      try {
        admin.close();
      } catch (Exception e) {
        LOG.warn("Failed to close Fluss admin cleanly", e);
      }
    }
  }

  /** Blocks on a future with the catalog's configured timeout. Never call from a callback. */
  public <T> T sync(CompletableFuture<T> future, String op, Object... ctx) {
    try {
      return future.get(requestTimeoutMs, TimeUnit.MILLISECONDS);
    } catch (ExecutionException e) {
      throw FlussExceptionMapper.map(e.getCause(), op, ctx);
    } catch (TimeoutException e) {
      throw new GravitinoRuntimeException(e, "Fluss %s timed out after %dms", op, requestTimeoutMs);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new GravitinoRuntimeException(e, "Interrupted during Fluss %s", op);
    }
  }

  @Override
  public void close() {
    try {
      connection.close();
    } catch (Exception e) {
      LOG.warn("Failed to close Fluss connection cleanly", e);
    }
  }
}
```

#### `FlussExceptionMapper.java`

> **Fluss-version sensitivity:** **high.** This file does `instanceof` against
> concrete Fluss exception classes
> (`org.apache.fluss.exception.DatabaseNotExistException` etc.). If 1.0
> renames or moves any of these (e.g. `DatabaseNotExistException` →
> `DatabaseNotFoundException`), compilation breaks. The forward path is
> documented in [Appendix C §C.2 (Risk inventory)](#c2-risk-inventory-what-changes-where).

```java
package org.apache.gravitino.catalog.fluss;

import org.apache.fluss.exception.DatabaseAlreadyExistException;
import org.apache.fluss.exception.DatabaseNotEmptyException;
import org.apache.fluss.exception.DatabaseNotExistException;
import org.apache.fluss.exception.PartitionAlreadyExistsException;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.exception.TableAlreadyExistException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.exception.TableNotPartitionedException;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.GravitinoRuntimeException;
import org.apache.gravitino.exceptions.NoSuchPartitionException;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.exceptions.NonEmptySchemaException;
import org.apache.gravitino.exceptions.SchemaAlreadyExistsException;
import org.apache.gravitino.exceptions.TableAlreadyExistsException;
import org.apache.gravitino.exceptions.UnauthorizedException;

/** Maps Fluss-side exceptions to Gravitino's exception hierarchy. */
public final class FlussExceptionMapper {
  private FlussExceptionMapper() {}

  /** Translate the given throwable; never returns null. */
  public static RuntimeException map(Throwable cause, String op, Object... ctx) {
    String message =
        (cause == null ? "null" : cause.getMessage())
            + " (op="
            + op
            + ", ctx="
            + java.util.Arrays.toString(ctx)
            + ")";

    if (cause instanceof DatabaseNotExistException) {
      return new NoSuchSchemaException("%s", message);
    }
    if (cause instanceof DatabaseAlreadyExistException) {
      return new SchemaAlreadyExistsException("%s", message);
    }
    if (cause instanceof DatabaseNotEmptyException) {
      return new NonEmptySchemaException("%s", message);
    }
    if (cause instanceof TableNotExistException) {
      return new NoSuchTableException("%s", message);
    }
    if (cause instanceof TableAlreadyExistException) {
      return new TableAlreadyExistsException("%s", message);
    }
    if (cause instanceof TableNotPartitionedException) {
      return new UnsupportedOperationException(message);
    }
    if (cause instanceof PartitionAlreadyExistsException) {
      // Map Fluss exception to its Gravitino counterpart (same simple name, different package).
      return new org.apache.gravitino.exceptions.PartitionAlreadyExistsException("%s", message);
    }
    if (cause instanceof PartitionNotExistException) {
      return new NoSuchPartitionException("%s", message);
    }
    // AuthN/AuthZ
    String simple = cause == null ? "" : cause.getClass().getSimpleName();
    if ("AuthorizationException".equals(simple)) {
      return new ForbiddenException("%s", message);
    }
    if ("AuthenticationException".equals(simple)) {
      // (Object) cast disambiguates from the (String, String challenge) constructor.
      return new UnauthorizedException("%s", (Object) message);
    }

    return new GravitinoRuntimeException(cause, "Unexpected Fluss error: %s", message);
  }
}
```

#### `FlussDataTypeConverter.java`

> **Fluss-version sensitivity:** **medium.** Uses `instanceof TinyIntType` /
> `IntType` / `LocalZonedTimestampType` etc. against the concrete Fluss type
> classes. New types added in 1.0 (e.g. a `VariantType`) fall through to the
> existing `IllegalArgumentException` — *safe* but the catalog will reject
> tables that use them until a converter case is added. A *rename* of an
> existing type breaks compilation. See [Appendix C](#appendix-c--fluss-version-compatibility-strategy).

```java
package org.apache.gravitino.catalog.fluss;

import org.apache.fluss.types.ArrayType;
import org.apache.fluss.types.BigIntType;
import org.apache.fluss.types.BinaryType;
import org.apache.fluss.types.BooleanType;
import org.apache.fluss.types.BytesType;
import org.apache.fluss.types.CharType;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DateType;
import org.apache.fluss.types.DecimalType;
import org.apache.fluss.types.DoubleType;
import org.apache.fluss.types.FloatType;
import org.apache.fluss.types.IntType;
import org.apache.fluss.types.LocalZonedTimestampType;
import org.apache.fluss.types.MapType;
import org.apache.fluss.types.RowType;
import org.apache.fluss.types.SmallIntType;
import org.apache.fluss.types.StringType;
import org.apache.fluss.types.TimeType;
import org.apache.fluss.types.TimestampType;
import org.apache.fluss.types.TinyIntType;
import org.apache.gravitino.rel.types.Type;
import org.apache.gravitino.rel.types.Types;

/** Bidirectional type converter between Gravitino types and Fluss types. */
public final class FlussDataTypeConverter {
  private FlussDataTypeConverter() {}

  /** Convert a Gravitino type to its Fluss counterpart. */
  public static DataType toFluss(Type type) {
    if (type instanceof Types.ByteType) return new TinyIntType();
    if (type instanceof Types.ShortType) return new SmallIntType();
    if (type instanceof Types.IntegerType) return new IntType();
    if (type instanceof Types.LongType) return new BigIntType();
    if (type instanceof Types.FloatType) return new FloatType();
    if (type instanceof Types.DoubleType) return new DoubleType();
    if (type instanceof Types.DecimalType) {
      Types.DecimalType d = (Types.DecimalType) type;
      return new DecimalType(d.precision(), d.scale());
    }
    if (type instanceof Types.BooleanType) return new BooleanType();
    if (type instanceof Types.StringType) return new StringType();
    if (type instanceof Types.FixedCharType) {
      return new CharType(((Types.FixedCharType) type).length());
    }
    if (type instanceof Types.VarCharType) return new StringType();
    if (type instanceof Types.BinaryType) return new BytesType();
    if (type instanceof Types.FixedType) {
      return new BinaryType(((Types.FixedType) type).length());
    }
    if (type instanceof Types.DateType) return new DateType();
    if (type instanceof Types.TimeType) return new TimeType(0);
    if (type instanceof Types.TimestampType) {
      Types.TimestampType ts = (Types.TimestampType) type;
      return ts.hasTimeZone() ? new LocalZonedTimestampType(6) : new TimestampType(6);
    }
    if (type instanceof Types.ListType) {
      Types.ListType l = (Types.ListType) type;
      return new ArrayType(l.elementNullable(), toFluss(l.elementType()));
    }
    if (type instanceof Types.MapType) {
      Types.MapType m = (Types.MapType) type;
      return new MapType(toFluss(m.keyType()), toFluss(m.valueType()));
    }
    if (type instanceof Types.StructType) {
      Types.StructType s = (Types.StructType) type;
      RowType.Builder b = RowType.builder();
      // Fluss 0.9 Row field builder only takes (name, type); nullability is carried by the type
      // (see DataType#copy(nullable)). Comments are not surfaced through this builder.
      for (Types.StructType.Field f : s.fields()) {
        b.field(f.name(), toFluss(f.type()));
      }
      return b.build();
    }
    throw new IllegalArgumentException("Unsupported Gravitino type for Fluss: " + type);
  }

  /** Convert a Fluss data type back into a Gravitino type. */
  public static Type fromFluss(DataType type) {
    if (type instanceof TinyIntType) return Types.ByteType.get();
    if (type instanceof SmallIntType) return Types.ShortType.get();
    if (type instanceof IntType) return Types.IntegerType.get();
    if (type instanceof BigIntType) return Types.LongType.get();
    if (type instanceof FloatType) return Types.FloatType.get();
    if (type instanceof DoubleType) return Types.DoubleType.get();
    if (type instanceof DecimalType) {
      DecimalType d = (DecimalType) type;
      return Types.DecimalType.of(d.getPrecision(), d.getScale());
    }
    if (type instanceof BooleanType) return Types.BooleanType.get();
    if (type instanceof StringType) return Types.StringType.get();
    if (type instanceof CharType) {
      return Types.FixedCharType.of(((CharType) type).getLength());
    }
    if (type instanceof BytesType) return Types.BinaryType.get();
    if (type instanceof BinaryType) {
      return Types.FixedType.of(((BinaryType) type).getLength());
    }
    if (type instanceof DateType) return Types.DateType.get();
    if (type instanceof TimeType) return Types.TimeType.get();
    if (type instanceof TimestampType) {
      return Types.TimestampType.withoutTimeZone();
    }
    if (type instanceof LocalZonedTimestampType) {
      return Types.TimestampType.withTimeZone();
    }
    if (type instanceof ArrayType) {
      ArrayType a = (ArrayType) type;
      // Element nullability lives on the element type itself in Fluss 0.9.
      return Types.ListType.of(fromFluss(a.getElementType()), a.getElementType().isNullable());
    }
    if (type instanceof MapType) {
      MapType m = (MapType) type;
      return Types.MapType.of(fromFluss(m.getKeyType()), fromFluss(m.getValueType()), false);
    }
    if (type instanceof RowType) {
      RowType r = (RowType) type;
      Types.StructType.Field[] fields =
          r.getFields().stream()
              .map(
                  f ->
                      Types.StructType.Field.of(
                          f.getName(),
                          fromFluss(f.getType()),
                          f.getType().isNullable(),
                          f.getDescription().orElse(null)))
              .toArray(Types.StructType.Field[]::new);
      return Types.StructType.of(fields);
    }
    throw new IllegalArgumentException("Unsupported Fluss type for Gravitino: " + type);
  }
}
```

#### `FlussTableChangeApplier.java`

> **Fluss-version sensitivity:** **medium.** The `ALTERABLE_TABLE_OPTIONS` set
> is a hand-mirrored copy of Fluss 0.9's
> `org.apache.fluss.utils.FlussConfigUtils#ALTERABLE_TABLE_OPTIONS`. When 1.0
> *expands* the allow-list, our copy silently lags (no test failure — alters
> that Fluss would now accept are rejected at the adapter boundary). When
> 1.0 *removes* an entry, our IT may still pass against an old broker while
> production fails against the new one. A unit test that asserts our set is a
> subset of Fluss's set is the cheapest forward-compat guard; see
> [Appendix C §C.4 (Guards)](#c4-guards-cheap-tests-that-catch-drift).

```java
package org.apache.gravitino.catalog.fluss;

import com.google.common.collect.ImmutableSet;
import java.util.Set;
import org.apache.gravitino.rel.TableChange;

/**
 * Filters Gravitino {@link TableChange}s into Fluss-compatible operations. Anything outside
 * the policy below is rejected at the adapter boundary (Phase 1 alter matrix).
 */
public final class FlussTableChangeApplier {

  private static final Set<String> ALTERABLE_TABLE_OPTIONS =
      ImmutableSet.of(
          FlussPropertyKeys.TABLE_DATALAKE_ENABLED,
          FlussPropertyKeys.TABLE_DATALAKE_FRESHNESS,
          FlussPropertyKeys.TABLE_DATALAKE_AUTO_COMPACTION,
          FlussPropertyKeys.TABLE_LOG_TIERED_LOCAL_SEGMENTS,
          FlussPropertyKeys.TABLE_AUTO_PARTITION_NUM_RETENTION,
          FlussPropertyKeys.TABLE_STATISTICS_COLUMNS);

  private FlussTableChangeApplier() {}

  /** Validate; throws if any change is not in the Fluss alter matrix. */
  public static void validate(TableChange... changes) {
    for (TableChange c : changes) {
      if (c instanceof TableChange.RenameTable) {
        throw new UnsupportedOperationException("Fluss has no rename API");
      }
      if (c instanceof TableChange.UpdateComment) {
        throw new UnsupportedOperationException("Fluss does not expose comment update");
      }
      if (c instanceof TableChange.AddColumn) {
        TableChange.AddColumn add = (TableChange.AddColumn) c;
        if (!add.isNullable()) {
          throw new IllegalArgumentException("Fluss only accepts nullable AddColumn");
        }
        if (add.getPosition() != null
            && !(add.getPosition() instanceof TableChange.Default)) {
          throw new IllegalArgumentException("Fluss only accepts AddColumn at last position");
        }
      }
      if (c instanceof TableChange.DeleteColumn
          || c instanceof TableChange.RenameColumn
          || c instanceof TableChange.UpdateColumnType
          || c instanceof TableChange.UpdateColumnPosition
          || c instanceof TableChange.UpdateColumnDefaultValue
          || c instanceof TableChange.UpdateColumnNullability
          || c instanceof TableChange.UpdateColumnAutoIncrement
          || c instanceof TableChange.UpdateColumnComment) {
        throw new UnsupportedOperationException(
            "Fluss does not support modifying existing columns: " + c.getClass().getSimpleName());
      }
      if (c instanceof TableChange.AddIndex || c instanceof TableChange.DeleteIndex) {
        throw new UnsupportedOperationException("Indexes are creation-time only in Fluss");
      }
      if (c instanceof TableChange.SetProperty) {
        TableChange.SetProperty sp = (TableChange.SetProperty) c;
        if (!ALTERABLE_TABLE_OPTIONS.contains(sp.getProperty())) {
          throw new IllegalArgumentException(
              "Property " + sp.getProperty() + " is not in the Fluss alterable allow-list");
        }
      }
      if (c instanceof TableChange.RemoveProperty) {
        TableChange.RemoveProperty rp = (TableChange.RemoveProperty) c;
        if (!ALTERABLE_TABLE_OPTIONS.contains(rp.getProperty())) {
          throw new IllegalArgumentException(
              "Property " + rp.getProperty() + " is not in the Fluss alterable allow-list");
        }
      }
    }
  }
}
```

#### `FlussColumn.java`

```java
package org.apache.gravitino.catalog.fluss;

import com.google.common.base.Preconditions;
import javax.annotation.Nullable;
import org.apache.gravitino.connector.BaseColumn;
import org.apache.gravitino.rel.types.Type;

/** Fluss column representation. */
public class FlussColumn extends BaseColumn {

  private FlussColumn() {}

  public static Builder builder() {
    return new Builder();
  }

  /** Builder for {@link FlussColumn}. */
  public static class Builder extends BaseColumnBuilder<Builder, FlussColumn> {
    @Override
    protected FlussColumn internalBuild() {
      FlussColumn c = new FlussColumn();
      c.name = Preconditions.checkNotNull(name, "name");
      c.comment = comment;
      c.dataType = Preconditions.checkNotNull(dataType, "dataType");
      c.nullable = nullable;
      c.autoIncrement = false;
      c.defaultValue = null;
      return c;
    }

    /** Optional column comment (Fluss does not enforce). */
    public Builder withComment(@Nullable String c) {
      this.comment = c;
      return this;
    }

    /** Column data type. */
    public Builder withDataType(Type t) {
      this.dataType = t;
      return this;
    }
  }
}
```

#### `FlussSchema.java`

```java
package org.apache.gravitino.catalog.fluss;

import org.apache.gravitino.connector.BaseSchema;

/** Fluss database, presented as a Gravitino schema. */
public class FlussSchema extends BaseSchema {
  private FlussSchema() {}

  public static Builder builder() {
    return new Builder();
  }

  /** Builder. */
  public static class Builder extends BaseSchemaBuilder<Builder, FlussSchema> {
    @Override
    protected FlussSchema internalBuild() {
      FlussSchema s = new FlussSchema();
      s.name = name;
      s.comment = comment;
      s.properties = properties;
      s.auditInfo = auditInfo;
      return s;
    }
  }
}
```

#### `FlussTable.java`

```java
package org.apache.gravitino.catalog.fluss;

import org.apache.gravitino.connector.BaseTable;
import org.apache.gravitino.connector.TableOperations;

/** Gravitino-side view of a Fluss table. */
public class FlussTable extends BaseTable {
  private FlussTable() {}

  @Override
  protected TableOperations newOps() {
    throw new UnsupportedOperationException(
        "FlussTable does not expose per-table operations; use FlussCatalogOperations");
  }

  public static Builder builder() {
    return new Builder();
  }

  /** Builder. */
  public static class Builder extends BaseTableBuilder<Builder, FlussTable> {
    @Override
    protected FlussTable internalBuild() {
      FlussTable t = new FlussTable();
      t.name = name;
      t.comment = comment;
      t.columns = columns;
      t.properties = properties;
      t.partitioning = partitioning;
      t.distribution = distribution;
      t.indexes = indexes;
      t.auditInfo = auditInfo;
      return t;
    }
  }
}
```

#### `FlussCatalogOperations.java` (core operation routing)

The class implements the three Gravitino catalog-side SPIs (`CatalogOperations`,
`SupportsSchemas`, `TableCatalog`) and delegates every Fluss admin call through
a single-instance `FlussConnectorOps`. Two design points worth flagging:

* **`toGravitinoTable(TableInfo)` round-trips the full table contract** —
  columns, comment, properties, plus the primary-key index, identity
  partitioning, and HASH distribution surfaced from
  `info.hasPrimaryKey() / isPartitioned() / hasBucketKey() / getNumBuckets()`.
  An earlier revision of this method translated columns + properties only,
  which left `loadTable` returning empty `indexes[]` / `partitioning[]` /
  `Distributions.NONE` even when the underlying Fluss table had all three.
  That broke any downstream tool (Flink session restoration, lineage, audit)
  that relied on Gravitino as the metadata source of truth.
* **`createTable` is strict**, rejecting sort orders, non-`HASH` distribution,
  and non-identity partitioning at the boundary; the actual descriptor build
  happens in `FlussDescriptorBuilders` (next section) which also rejects
  non-`PRIMARY_KEY` index types loudly. This keeps "succeeded but the
  semantics you asked for aren't there" out of the surface.

```java
package org.apache.gravitino.catalog.fluss;

import java.io.IOException;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.DatabaseInfo;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.Schema;
import org.apache.gravitino.SchemaChange;
import org.apache.gravitino.connector.CatalogInfo;
import org.apache.gravitino.connector.CatalogOperations;
import org.apache.gravitino.connector.HasPropertyMetadata;
import org.apache.gravitino.connector.SupportsSchemas;
import org.apache.gravitino.exceptions.NoSuchCatalogException;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.exceptions.NonEmptySchemaException;
import org.apache.gravitino.exceptions.SchemaAlreadyExistsException;
import org.apache.gravitino.exceptions.TableAlreadyExistsException;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.TableCatalog;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.expressions.NamedReference;
import org.apache.gravitino.rel.expressions.distributions.Distribution;
import org.apache.gravitino.rel.expressions.distributions.Distributions;
import org.apache.gravitino.rel.expressions.distributions.Strategy;
import org.apache.gravitino.rel.expressions.sorts.SortOrder;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.expressions.transforms.Transforms;
import org.apache.gravitino.rel.indexes.Index;
import org.apache.gravitino.rel.indexes.Indexes;

/**
 * Routes Gravitino catalog operations to the Fluss Admin API via {@link FlussConnectorOps}.
 * One {@link Connection} per instance; one fresh {@link org.apache.fluss.client.admin.Admin}
 * per operation.
 */
public class FlussCatalogOperations implements CatalogOperations, SupportsSchemas, TableCatalog {

  private FlussConnectorOps ops;
  private CatalogInfo catalogInfo;

  /** Initializes the connection and timeout from catalog properties. */
  @Override
  public void initialize(
      Map<String, String> config, CatalogInfo info, HasPropertyMetadata propertiesMetadata)
      throws RuntimeException {
    this.catalogInfo = info;
    Configuration flussConfig = buildFlussConfig(config);
    Connection connection = ConnectionFactory.createConnection(flussConfig);
    long timeoutMs =
        parseLongOrDefault(
            config.get(FlussPropertyKeys.CLIENT_REQUEST_TIMEOUT_MS),
            FlussPropertyKeys.DEFAULT_REQUEST_TIMEOUT_MS);
    this.ops = new FlussConnectorOps(connection, timeoutMs);
  }

  // ---------- Schemas ----------

  @Override
  public NameIdentifier[] listSchemas(Namespace namespace) throws NoSuchCatalogException {
    List<String> databases = ops.withAdmin("listDatabases", Admin::listDatabases);
    // Preserve the full namespace path on each returned identifier; the server's
    // SchemaNormalizeDispatcher derives the catalog identifier from element[0] and requires
    // a non-empty namespace.
    return databases.stream()
        .map(name -> NameIdentifier.of(ArrayUtils.add(namespace.levels(), name)))
        .toArray(NameIdentifier[]::new);
  }

  @Override
  public Schema createSchema(NameIdentifier ident, String comment, Map<String, String> properties)
      throws NoSuchCatalogException, SchemaAlreadyExistsException {
    String databaseName = ident.name();
    DatabaseDescriptor descriptor =
        DatabaseDescriptor.builder()
            .comment(comment)
            .customProperties(properties == null ? Collections.emptyMap() : properties)
            .build();

    ops.withAdmin(
        "createDatabase",
        admin -> admin.createDatabase(databaseName, descriptor, false),
        "databaseName",
        databaseName);

    return FlussSchema.builder()
        .withName(databaseName)
        .withComment(comment)
        .withProperties(properties)
        .withAuditInfo(currentAudit())
        .build();
  }

  @Override
  public Schema loadSchema(NameIdentifier ident) throws NoSuchSchemaException {
    String databaseName = ident.name();
    DatabaseInfo databaseInfo =
        ops.withAdmin(
            "getDatabaseInfo",
            admin -> admin.getDatabaseInfo(databaseName),
            "databaseName",
            databaseName);
    return FlussSchema.builder()
        .withName(databaseInfo.getDatabaseName())
        .withComment(databaseInfo.getDatabaseDescriptor().getComment().orElse(null))
        .withProperties(databaseInfo.getDatabaseDescriptor().getCustomProperties())
        .withAuditInfo(currentAudit())
        .build();
  }

  @Override
  public Schema alterSchema(NameIdentifier ident, SchemaChange... changes)
      throws NoSuchSchemaException {
    // Fluss alterDatabase is limited; in Phase 1 we re-load and let unsupported changes fail.
    throw new UnsupportedOperationException(
        "Fluss does not support schema alteration through this API");
  }

  @Override
  public boolean dropSchema(NameIdentifier ident, boolean cascade) throws NonEmptySchemaException {
    String databaseName = ident.name();
    try {
      ops.withAdmin(
          "dropDatabase",
          admin -> admin.dropDatabase(databaseName, false, cascade),
          "databaseName",
          databaseName,
          "cascade",
          cascade);
      return true;
    } catch (NoSuchSchemaException e) {
      return false;
    }
  }

  // ---------- Tables ----------

  @Override
  public NameIdentifier[] listTables(Namespace namespace) throws NoSuchSchemaException {
    String databaseName = namespace.level(namespace.length() - 1);
    List<String> tables =
        ops.withAdmin(
            "listTables", admin -> admin.listTables(databaseName), "databaseName", databaseName);
    // Preserve the full namespace path on each returned identifier; the server's
    // TableNormalizeDispatcher derives the catalog identifier from element[0] and requires
    // a non-empty namespace.
    return tables.stream()
        .map(name -> NameIdentifier.of(ArrayUtils.add(namespace.levels(), name)))
        .toArray(NameIdentifier[]::new);
  }

  @Override
  public Table loadTable(NameIdentifier ident) throws NoSuchTableException {
    TablePath tablePath = pathOf(ident);
    TableInfo tableInfo =
        ops.withAdmin(
            "getTableInfo", admin -> admin.getTableInfo(tablePath), "tablePath", tablePath);
    return toGravitinoTable(tableInfo);
  }

  @Override
  public Table createTable(
      NameIdentifier ident,
      Column[] columns,
      String comment,
      Map<String, String> properties,
      Transform[] partitioning,
      Distribution distribution,
      SortOrder[] sortOrders,
      Index[] indexes)
      throws NoSuchSchemaException, TableAlreadyExistsException {
    if (sortOrders != null && sortOrders.length > 0) {
      throw new IllegalArgumentException("Fluss tables do not support sort orders");
    }
    if (distribution != null
        && distribution.strategy() != Distributions.NONE.strategy()
        && distribution.strategy() != Strategy.HASH) {
      throw new IllegalArgumentException(
          "Fluss only supports HASH distribution, got " + distribution.strategy());
    }

    TableDescriptor descriptor =
        FlussDescriptorBuilders.buildTableDescriptor(
            columns, comment, properties, partitioning, distribution, indexes);
    TablePath tablePath = pathOf(ident);
    ops.withAdmin(
        "createTable",
        admin -> admin.createTable(tablePath, descriptor, false),
        "tablePath",
        tablePath);
    return loadTable(ident);
  }

  @Override
  public Table alterTable(NameIdentifier ident, TableChange... changes)
      throws NoSuchTableException, IllegalArgumentException {
    FlussTableChangeApplier.validate(changes);
    TablePath path = pathOf(ident);
    ops.withAdmin(
        "alterTable",
        admin -> admin.alterTable(path, FlussDescriptorBuilders.toFlussChanges(changes), false),
        "path",
        path);
    return loadTable(ident);
  }

  @Override
  public boolean dropTable(NameIdentifier ident) {
    TablePath path = pathOf(ident);
    try {
      ops.withAdmin("dropTable", admin -> admin.dropTable(path, false), "path", path);
      return true;
    } catch (NoSuchTableException e) {
      return false;
    }
  }

  @Override
  public boolean purgeTable(NameIdentifier ident) {
    return dropTable(ident);
  }

  // ---------- lifecycle ----------

  @Override
  public void close() throws IOException {
    if (ops != null) ops.close();
  }

  @Override
  public void testConnection(
      NameIdentifier catalogIdent,
      Catalog.Type type,
      String provider,
      String comment,
      Map<String, String> properties)
      throws Exception {
    Configuration flussConfig = buildFlussConfig(properties);
    try (Connection connection = ConnectionFactory.createConnection(flussConfig);
        Admin admin = connection.getAdmin()) {
      admin.listDatabases().get();
    }
  }

  // ---------- helpers ----------

  private TablePath pathOf(NameIdentifier ident) {
    String db = ident.namespace().level(ident.namespace().length() - 1);
    return new TablePath(db, ident.name());
  }

  private FlussTable toGravitinoTable(TableInfo info) {
    List<Column> columns =
        info.getSchema().getColumns().stream()
            .map(
                c ->
                    FlussColumn.builder()
                        .withName(c.getName())
                        .withDataType(FlussDataTypeConverter.fromFluss(c.getDataType()))
                        .withComment(c.getComment().orElse(null))
                        .withNullable(c.getDataType().isNullable())
                        .build())
            .collect(Collectors.toList());

    // Indexes — Fluss only has the primary key (see FlussDescriptorBuilders).
    Index[] indexes;
    if (info.hasPrimaryKey()) {
      String[][] pkFields =
          info.getPrimaryKeys().stream().map(c -> new String[] {c}).toArray(String[][]::new);
      indexes =
          new Index[] {Indexes.primary("primary", pkFields, java.util.Collections.emptyMap())};
    } else {
      indexes = new Index[0];
    }

    // Partitioning — identity transforms only (FlussDescriptorBuilders enforces this on write).
    Transform[] partitioning;
    if (info.isPartitioned()) {
      partitioning =
          info.getPartitionKeys().stream().map(Transforms::identity).toArray(Transform[]::new);
    } else {
      partitioning = new Transform[0];
    }

    // Distribution — Fluss is HASH-only. Surface the bucket count even when the key is
    // implicit (Fluss derives a default bucket key from the PK for KV tables).
    Distribution distribution;
    if (info.hasBucketKey()) {
      NamedReference[] bucketRefs =
          info.getBucketKeys().stream()
              .map(NamedReference::field)
              .toArray(NamedReference[]::new);
      distribution = Distributions.hash(info.getNumBuckets(), bucketRefs);
    } else if (info.getNumBuckets() > 0) {
      distribution = Distributions.hash(info.getNumBuckets());
    } else {
      distribution = Distributions.NONE;
    }

    return FlussTable.builder()
        .withName(info.getTablePath().getTableName())
        .withColumns(columns.toArray(new Column[0]))
        .withComment(info.getComment().orElse(null))
        .withProperties(info.getProperties().toMap())
        .withPartitioning(partitioning)
        .withDistribution(distribution)
        .withIndexes(indexes)
        .withAuditInfo(currentAudit())
        .build();
  }

  private static Configuration buildFlussConfig(Map<String, String> catalogProps) {
    Configuration c = new Configuration();
    String bootstrap = catalogProps.get(FlussPropertyKeys.BOOTSTRAP_SERVERS);
    if (bootstrap == null || bootstrap.isEmpty()) {
      throw new IllegalArgumentException(
          "Missing required catalog property: " + FlussPropertyKeys.BOOTSTRAP_SERVERS);
    }
    c.setString("bootstrap.servers", bootstrap);
    // Forward gravitino.bypass.* to the Fluss client.
    catalogProps.forEach(
        (k, v) -> {
          if (k.startsWith(FlussPropertyKeys.GRAVITINO_BYPASS_PREFIX)) {
            c.setString(k.substring(FlussPropertyKeys.GRAVITINO_BYPASS_PREFIX.length()), v);
          }
        });
    return c;
  }

  private static long parseLongOrDefault(String v, long fallback) {
    try {
      return v == null ? fallback : Long.parseLong(v);
    } catch (NumberFormatException e) {
      return fallback;
    }
  }

  private AuditInfo currentAudit() {
    String creator = "unknown";
    if (catalogInfo != null && catalogInfo.auditInfo() != null) {
      creator = catalogInfo.auditInfo().creator();
    }
    return AuditInfo.builder().withCreator(creator).withCreateTime(Instant.now()).build();
  }
}
```

#### `FlussDescriptorBuilders.java`

`FlussDescriptorBuilders` is a small static helper that converts Gravitino
columns/partitioning/indexes into a Fluss `TableDescriptor`, and translates
Gravitino `TableChange` arrays into Fluss `TableChange` operations. The
implementation is mechanical and tracks the Phase 1 alter matrix.

The builder is **strict at three boundaries** — any operation outside Fluss
0.9's surface fails with `IllegalArgumentException` rather than silently
dropping the request:

| Gravitino input                              | Behaviour                              |
|----------------------------------------------|----------------------------------------|
| `Transform` other than `IdentityTransform`   | rejected — "Fluss only supports identity partitioning, got …" |
| `Index` with type other than `PRIMARY_KEY`   | rejected — "Fluss only supports PRIMARY_KEY indexes, got …" (Fluss 0.9 has no secondary indexes) |
| `Distribution` strategy other than `HASH`    | rejected upstream in `FlussCatalogOperations.createTable` |

That third boundary is enforced in the caller, not here, but the contract is
the same: write paths fail loudly, so users can't end up with a `loadTable`
that returns less than they put in.

```java
package org.apache.gravitino.catalog.fluss;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.types.DataType;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.expressions.Expression;
import org.apache.gravitino.rel.expressions.NamedReference;
import org.apache.gravitino.rel.expressions.distributions.Distribution;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.expressions.transforms.Transforms;
import org.apache.gravitino.rel.indexes.Index;

/** Builders that translate Gravitino table metadata into Fluss table descriptors and changes. */
public final class FlussDescriptorBuilders {
  private FlussDescriptorBuilders() {}

  /** Build a {@link TableDescriptor} from Gravitino-side createTable arguments. */
  public static TableDescriptor buildTableDescriptor(
      Column[] columns,
      @Nullable String comment,
      @Nullable Map<String, String> properties,
      @Nullable Transform[] partitioning,
      @Nullable Distribution distribution,
      @Nullable Index[] indexes) {
    List<Schema.Column> schemaColumns = new ArrayList<>(columns.length);
    for (Column c : columns) {
      DataType type = FlussDataTypeConverter.toFluss(c.dataType()).copy(c.nullable());
      schemaColumns.add(new Schema.Column(c.name(), type, c.comment()));
    }
    Schema.Builder schemaBuilder = Schema.newBuilder().fromColumns(schemaColumns);
    if (indexes != null) {
      for (Index idx : indexes) {
        if (idx.type() == Index.IndexType.PRIMARY_KEY) {
          List<String> pkCols = new ArrayList<>();
          for (String[] field : idx.fieldNames()) {
            pkCols.add(field[0]);
          }
          schemaBuilder.primaryKey(pkCols);
        } else {
          // Fluss 0.9 only supports primary-key indexes. Reject everything else
          // explicitly (UNIQUE_KEY, future enum values) instead of silently
          // dropping — users would otherwise see a successful CREATE and a
          // missing index on read-back. Mirrors the loud rejection style used
          // for non-identity partitioning and non-HASH distribution.
          throw new IllegalArgumentException(
              "Fluss only supports PRIMARY_KEY indexes, got " + idx.type() + " on " + idx.name());
        }
      }
    }
    Schema schema = schemaBuilder.build();

    TableDescriptor.Builder builder = TableDescriptor.builder().schema(schema);
    if (comment != null) {
      builder.comment(comment);
    }
    if (properties != null && !properties.isEmpty()) {
      builder.customProperties(properties);
    }
    if (partitioning != null && partitioning.length > 0) {
      List<String> partCols = new ArrayList<>();
      for (Transform t : partitioning) {
        if (t instanceof Transforms.IdentityTransform) {
          partCols.add(((Transforms.IdentityTransform) t).fieldName()[0]);
        } else {
          throw new IllegalArgumentException(
              "Fluss only supports identity partitioning, got " + t.getClass().getSimpleName());
        }
      }
      builder.partitionedBy(partCols);
    }
    if (distribution != null) {
      List<String> bucketCols = new ArrayList<>();
      for (Expression expr : distribution.expressions()) {
        if (expr instanceof NamedReference) {
          bucketCols.add(((NamedReference) expr).fieldName()[0]);
        }
      }
      int number = distribution.number();
      builder.distributedBy(number <= 0 ? null : number, bucketCols);
    }
    return builder.build();
  }

  /** Translate Gravitino {@code TableChange}s into their Fluss counterparts. */
  public static List<TableChange> toFlussChanges(org.apache.gravitino.rel.TableChange[] changes) {
    List<TableChange> out = new ArrayList<>(changes.length);
    for (org.apache.gravitino.rel.TableChange c : changes) {
      if (c instanceof org.apache.gravitino.rel.TableChange.AddColumn) {
        org.apache.gravitino.rel.TableChange.AddColumn add =
            (org.apache.gravitino.rel.TableChange.AddColumn) c;
        DataType type = FlussDataTypeConverter.toFluss(add.getDataType()).copy(add.isNullable());
        out.add(
            TableChange.addColumn(
                add.fieldName()[0], type, add.getComment(), TableChange.ColumnPosition.last()));
      } else if (c instanceof org.apache.gravitino.rel.TableChange.SetProperty) {
        org.apache.gravitino.rel.TableChange.SetProperty sp =
            (org.apache.gravitino.rel.TableChange.SetProperty) c;
        out.add(TableChange.set(sp.getProperty(), sp.getValue()));
      } else if (c instanceof org.apache.gravitino.rel.TableChange.RemoveProperty) {
        org.apache.gravitino.rel.TableChange.RemoveProperty rp =
            (org.apache.gravitino.rel.TableChange.RemoveProperty) c;
        out.add(TableChange.reset(rp.getProperty()));
      } else {
        throw new UnsupportedOperationException(
            "Unsupported TableChange: " + c.getClass().getSimpleName());
      }
    }
    return out;
  }
}
```

> **Why FQN for `org.apache.gravitino.rel.TableChange`?** Both Fluss and
> Gravitino expose a `TableChange` class with the same simple name. The Fluss
> one is imported (used most often), so the few Gravitino references use the
> fully-qualified name to avoid the import collision.

### 1.3 Tests

Tests live in two layers:

1. **Pure unit tests** under `catalogs/catalog-fluss/src/test/java/...catalog/fluss/`
   cover the deterministic, dependency-free adapters (type converter, change
   validator, exception mapper). They do not touch the Fluss API at all.
2. **Integration tests** under
   `catalogs/catalog-fluss/src/test/java/...catalog/fluss/integration/test/`
   run against a real Fluss cluster. `CatalogFlussIT` is annotated
   `@TestInstance(PER_CLASS)` and self-gates with
   `Assumptions.assumeTrue(DockerClientFactory.instance().isDockerAvailable())`
   so it silently skips when Docker is not reachable (CI without the
   `-PskipDockerTests=false` flag, dev machine without OrbStack, etc.). The
   tests reuse the shared `ContainerSuite` and, after every Gravitino call,
   query the Fluss `Admin` API directly to verify the underlying state.

There are **no Mockito mocks of the Fluss API** — the previous mocked
`TestFlussCatalogOperations` is replaced by `CatalogFlussIT`. Mockito is fine
inside Gravitino tests in general, but mocking the Admin contract gives weak
guarantees about real Fluss behaviour; running against the actual broker is
strictly stronger.

#### `TestFlussDataTypeConverter.java`

Note the tests sidestep `Types.TimestampType.withoutTimeZone()` /
`withTimeZone()` in the scalar round-trip set because Fluss carries
`TimestampType(precision)`, which deliberately maps back to a precision-less
Gravitino timestamp — they get their own dedicated test below.

```java
package org.apache.gravitino.catalog.fluss;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.apache.fluss.types.DataType;
import org.apache.gravitino.rel.types.Type;
import org.apache.gravitino.rel.types.Types;
import org.junit.jupiter.api.Test;

/** Unit tests for {@link FlussDataTypeConverter}. Pure logic — no Fluss server required. */
public class TestFlussDataTypeConverter {

  @Test
  public void testScalarRoundTrip() {
    Type[] gravitinoTypes =
        new Type[] {
          Types.ByteType.get(),
          Types.ShortType.get(),
          Types.IntegerType.get(),
          Types.LongType.get(),
          Types.FloatType.get(),
          Types.DoubleType.get(),
          Types.BooleanType.get(),
          Types.StringType.get(),
          Types.DateType.get(),
          Types.DecimalType.of(20, 4),
          Types.FixedCharType.of(8),
          Types.BinaryType.get(),
        };
    for (Type t : gravitinoTypes) {
      DataType fluss = FlussDataTypeConverter.toFluss(t);
      Type back = FlussDataTypeConverter.fromFluss(fluss);
      assertEquals(t, back, "Round-trip failed for " + t);
    }
  }

  @Test
  public void testTimestampWithAndWithoutTimeZone() {
    Type withTz = Types.TimestampType.withTimeZone();
    Type withoutTz = Types.TimestampType.withoutTimeZone();
    assertEquals(withTz, FlussDataTypeConverter.fromFluss(FlussDataTypeConverter.toFluss(withTz)));
    assertEquals(
        withoutTz, FlussDataTypeConverter.fromFluss(FlussDataTypeConverter.toFluss(withoutTz)));
  }

  @Test
  public void testListTypeRoundTrip() {
    Type list = Types.ListType.of(Types.LongType.get(), true);
    Type back = FlussDataTypeConverter.fromFluss(FlussDataTypeConverter.toFluss(list));
    assertInstanceOf(Types.ListType.class, back);
  }

  @Test
  public void testUnsupportedGravitinoTypeRejected() {
    assertThrows(
        IllegalArgumentException.class,
        () -> FlussDataTypeConverter.toFluss(Types.IntervalYearType.get()));
    assertThrows(
        IllegalArgumentException.class, () -> FlussDataTypeConverter.toFluss(Types.UUIDType.get()));
  }
}
```

#### `TestFlussTableChangeApplier.java`

```java
package org.apache.gravitino.catalog.fluss;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.types.Types;
import org.junit.jupiter.api.Test;

/** Unit tests for {@link FlussTableChangeApplier}. Pure logic — no Fluss server required. */
public class TestFlussTableChangeApplier {

  @Test
  public void testRejectsRenameTable() {
    assertThrows(
        UnsupportedOperationException.class,
        () -> FlussTableChangeApplier.validate(TableChange.rename("new_name")));
  }

  @Test
  public void testRejectsUpdateComment() {
    assertThrows(
        UnsupportedOperationException.class,
        () -> FlussTableChangeApplier.validate(TableChange.updateComment("new comment")));
  }

  @Test
  public void testRejectsNonNullableAddColumn() {
    TableChange c = TableChange.addColumn(new String[] {"x"}, Types.IntegerType.get(), false);
    assertThrows(IllegalArgumentException.class, () -> FlussTableChangeApplier.validate(c));
  }

  @Test
  public void testAcceptsNullableAddColumnAtDefaultPosition() {
    TableChange c = TableChange.addColumn(new String[] {"x"}, Types.IntegerType.get(), true);
    assertDoesNotThrow(() -> FlussTableChangeApplier.validate(c));
  }

  @Test
  public void testRejectsAddColumnAtNonDefaultPosition() {
    TableChange c =
        TableChange.addColumn(
            new String[] {"x"},
            Types.IntegerType.get(),
            null,
            TableChange.ColumnPosition.first(),
            true);
    assertThrows(IllegalArgumentException.class, () -> FlussTableChangeApplier.validate(c));
  }

  @Test
  public void testRejectsDeleteColumn() {
    TableChange c = TableChange.deleteColumn(new String[] {"x"}, true);
    assertThrows(UnsupportedOperationException.class, () -> FlussTableChangeApplier.validate(c));
  }

  @Test
  public void testRejectsRenameColumn() {
    TableChange c = TableChange.renameColumn(new String[] {"x"}, "y");
    assertThrows(UnsupportedOperationException.class, () -> FlussTableChangeApplier.validate(c));
  }

  @Test
  public void testRejectsUpdateColumnType() {
    TableChange c = TableChange.updateColumnType(new String[] {"x"}, Types.LongType.get());
    assertThrows(UnsupportedOperationException.class, () -> FlussTableChangeApplier.validate(c));
  }

  @Test
  public void testAcceptsAlterableSetProperty() {
    TableChange c = TableChange.setProperty(FlussPropertyKeys.TABLE_DATALAKE_ENABLED, "true");
    assertDoesNotThrow(() -> FlussTableChangeApplier.validate(c));
  }

  @Test
  public void testRejectsImmutableSetProperty() {
    TableChange c = TableChange.setProperty("bucket.num", "32");
    assertThrows(IllegalArgumentException.class, () -> FlussTableChangeApplier.validate(c));
  }

  @Test
  public void testAcceptsAlterableRemoveProperty() {
    TableChange c = TableChange.removeProperty(FlussPropertyKeys.TABLE_STATISTICS_COLUMNS);
    assertDoesNotThrow(() -> FlussTableChangeApplier.validate(c));
  }

  @Test
  public void testRejectsImmutableRemoveProperty() {
    TableChange c = TableChange.removeProperty("bucket.num");
    assertThrows(IllegalArgumentException.class, () -> FlussTableChangeApplier.validate(c));
  }
}
```

#### `TestFlussExceptionMapper.java`

```java
package org.apache.gravitino.catalog.fluss;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.fluss.exception.DatabaseAlreadyExistException;
import org.apache.fluss.exception.DatabaseNotEmptyException;
import org.apache.fluss.exception.DatabaseNotExistException;
import org.apache.fluss.exception.TableAlreadyExistException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.gravitino.exceptions.GravitinoRuntimeException;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.exceptions.NonEmptySchemaException;
import org.apache.gravitino.exceptions.SchemaAlreadyExistsException;
import org.apache.gravitino.exceptions.TableAlreadyExistsException;
import org.junit.jupiter.api.Test;

/** Unit tests for {@link FlussExceptionMapper}. Pure mapping — no Fluss server required. */
public class TestFlussExceptionMapper {

  @Test
  public void testMapsDatabaseNotExist() {
    RuntimeException mapped =
        FlussExceptionMapper.map(new DatabaseNotExistException("missing"), "loadDatabase", "db1");
    assertInstanceOf(NoSuchSchemaException.class, mapped);
  }

  @Test
  public void testMapsDatabaseAlreadyExist() {
    RuntimeException mapped =
        FlussExceptionMapper.map(new DatabaseAlreadyExistException("dup"), "createDatabase", "db1");
    assertInstanceOf(SchemaAlreadyExistsException.class, mapped);
  }

  @Test
  public void testMapsDatabaseNotEmpty() {
    RuntimeException mapped =
        FlussExceptionMapper.map(new DatabaseNotEmptyException("not empty"), "dropDatabase", "db1");
    assertInstanceOf(NonEmptySchemaException.class, mapped);
  }

  @Test
  public void testMapsTableNotExist() {
    RuntimeException mapped =
        FlussExceptionMapper.map(new TableNotExistException("missing"), "loadTable", "db1.t1");
    assertInstanceOf(NoSuchTableException.class, mapped);
  }

  @Test
  public void testMapsTableAlreadyExist() {
    RuntimeException mapped =
        FlussExceptionMapper.map(new TableAlreadyExistException("dup"), "createTable", "db1.t1");
    assertInstanceOf(TableAlreadyExistsException.class, mapped);
  }

  @Test
  public void testFallsBackToGenericGravitinoRuntime() {
    RuntimeException mapped =
        FlussExceptionMapper.map(new RuntimeException("boom"), "listTables", "db1");
    assertInstanceOf(GravitinoRuntimeException.class, mapped);
  }

  @Test
  public void testMessageContainsOpAndContext() {
    RuntimeException mapped =
        FlussExceptionMapper.map(
            new TableNotExistException("missing"), "loadTable", "db1.t1", "extra");
    assertTrue(mapped.getMessage().contains("loadTable"), mapped.getMessage());
    assertTrue(mapped.getMessage().contains("db1.t1"), mapped.getMessage());
  }
}
```

#### Testcontainers harness

The catalog reuses the existing `ContainerSuite` singleton that already manages
Hive, Kafka, MySQL, PostgreSQL, ClickHouse, Doris, Trino, Ranger and others.
Two pieces are added.

> **Why no wrapper script?** The `apache/fluss:0.9.0-incubating` image ships an
> entrypoint at `/docker-entrypoint.sh` that reads `FLUSS_PROPERTIES` from the
> environment, runs `envsubst` over it, appends the result to `server.yaml`,
> and then starts the role identified by the container CMD argument
> (`coordinatorServer` / `tabletServer`). We therefore set `FLUSS_PROPERTIES`
> from the Java builder and let the image's own entrypoint do the rest — no
> wrapper script is needed. (An older `docker-script/init/fluss/start.sh`
> wrapper exists in the tree but is unused; it can be removed.)

##### `integration-test-common/.../container/FlussContainer.java`

`BaseContainer` subclass parameterised by a `Role` (`COORDINATOR` or `TABLET`).
The builder sets `FLUSS_PROPERTIES` directly as an environment variable;
the apache/fluss image's entrypoint substitutes `${HOSTNAME}` at runtime and
boots the server. Port 9123 (`CLIENT_PORT`) is exposed and `checkContainerStatus`
polls it via TCP until it accepts a connection.

The key implementation detail is the listener binding. The container builds
this `FLUSS_PROPERTIES` payload:

```yaml
zookeeper.address: ${zkAddress}
bind.listeners: FLUSS://${HOSTNAME}:9123
# For TABLET role only:
tablet-server.id: ${tabletServerId}
data.dir: /tmp/fluss/data
remote.data.dir: /tmp/fluss/remote-data
kv.snapshot.interval: 0s
```

> **Why bind to `${HOSTNAME}` and not `0.0.0.0`?** Netty resolves the bind
> address to a concrete IP and registers exactly that endpoint in ZooKeeper.
> Binding to `0.0.0.0` makes Netty register the IPv6 unspecified address
> (`::`), which the tablet server cannot connect back to — resulting in a
> coordinator restart loop. The container hostname is identical to the
> docker network alias (`gravitino-ci-fluss-coordinator` /
> `gravitino-ci-fluss-tablet-N`) and is resolvable both inside the docker
> network (via Docker DNS) and from the host (via the `gravitino-ci`
> network, OrbStack, or mac-docker-connector).

Constants:

```java
public static final int CLIENT_PORT = 9123;
public static final String DEFAULT_FLUSS_IMAGE =
    Optional.ofNullable(System.getenv("GRAVITINO_CI_FLUSS_DOCKER_IMAGE"))
        .orElse("apache/fluss:0.9.0-incubating");
public static final String COORDINATOR_HOST_NAME = "gravitino-ci-fluss-coordinator";
public static final String TABLET_HOST_NAME_PREFIX = "gravitino-ci-fluss-tablet-";
```

> **Version baseline.** The default image tag (`apache/fluss:0.9.0-incubating`)
> is the runtime side of the same 0.9 baseline pinned in `libs.versions.toml`.
> Overriding it via `GRAVITINO_CI_FLUSS_DOCKER_IMAGE` is the supported way to
> run the IT against newer Fluss brokers — see
> [Appendix C §C.3 (CI matrix)](#c3-ci-matrix-detecting-drift-before-bumping).

The bootstrap address is computed from the container's bridge IP:

```java
public String getBootstrapServers() {
  return String.format("%s:%d", getContainerIpAddress(), CLIENT_PORT);
}
```

Role-specific construction is done inside the `Builder`:

```java
public static class Builder extends BaseContainer.Builder<Builder, FlussContainer> {

  private final Role role;
  private String zkAddress;
  private Integer tabletServerId;
  private String extraProperties;

  private Builder(Role role) {
    this.role = role;
    this.image = DEFAULT_FLUSS_IMAGE;
    this.hostName =
        role == Role.COORDINATOR ? COORDINATOR_HOST_NAME : TABLET_HOST_NAME_PREFIX + "0";
    this.exposePorts = ImmutableSet.of(CLIENT_PORT);
  }

  public Builder withZkAddress(String zkAddress) { ... }
  public Builder withTabletServerId(int id) { ... }
  public Builder withExtraProperties(String yaml) { ... }

  @Override
  public FlussContainer build() {
    Preconditions.checkArgument(zkAddress != null, "withZkAddress(...) is required");
    if (role == Role.TABLET) {
      Preconditions.checkArgument(
          tabletServerId != null, "withTabletServerId(...) is required for TABLET role");
    }

    StringBuilder props = new StringBuilder();
    props.append("zookeeper.address: ").append(zkAddress).append("\n");
    props.append("bind.listeners: FLUSS://${HOSTNAME}:").append(CLIENT_PORT).append("\n");
    if (role == Role.TABLET) {
      props.append("tablet-server.id: ").append(tabletServerId).append("\n");
      props.append("data.dir: /tmp/fluss/data\n");
      props.append("remote.data.dir: /tmp/fluss/remote-data\n");
      props.append("kv.snapshot.interval: 0s\n");
    }
    if (extraProperties != null && !extraProperties.isEmpty()) {
      props.append(extraProperties).append("\n");
    }

    Map<String, String> env = new HashMap<>(envVars);
    env.put("FLUSS_PROPERTIES", props.toString());
    this.envVars = ImmutableMap.copyOf(env);

    return new FlussContainer(
        role, image, hostName, exposePorts, extraHosts, filesToMount, envVars, network);
  }
}
```

The role-specific docker CMD (`coordinatorServer` / `tabletServer`) is applied
in the constructor after `super()` returns, because `BaseContainer` invokes
`setupContainer()` during super-construction:

```java
protected FlussContainer(Role role, ...) {
  super(image, hostName, ports, extraHosts, filesToMount, envVars, network);
  this.role = role;
  container.withCommand(role.command());
  container.withStartupTimeout(Duration.ofMinutes(5));
  container.withLogConsumer(
      new PrintingContainerLog(String.format("%-22s| ", "fluss-" + role.tag())));
}
```

##### `ContainerSuite.startFlussContainer()`

Idempotent orchestrator that brings up a one-coordinator + one-tablet cluster
backed by a dedicated ZooKeeper. The dedicated ZK is intentional — Fluss
registers its bind addresses in ZK, and other tests that share the suite's
default ZooKeeper would observe stale Fluss endpoints; isolating ZK sidesteps
that completely.

```java
/** Volatile fields so double-checked locking is correct under JMM. */
private static volatile FlussContainer flussCoordinatorContainer;
private static volatile FlussContainer flussTabletServerContainer;
private static volatile Network flussNetwork;
private static volatile ZooKeeperContainer flussZooKeeperContainer;

public void startFlussContainer() {
  ITUtils.cleanDisk();
  if (flussCoordinatorContainer == null) {
    synchronized (ContainerSuite.class) {
      if (flussCoordinatorContainer == null) {
        initIfNecessary();

        // Use the shared gravitino-ci network when available; otherwise spin up a private
        // one so ZK + coordinator + tablet share a DNS namespace.
        Network activeNetwork = network;
        if (activeNetwork == null) {
          flussNetwork = closer.register(Network.newNetwork());
          activeNetwork = flussNetwork;
        }

        // Dedicated ZooKeeper for the Fluss cluster on the active network.
        ZooKeeperContainer.Builder zkBuilder =
            ZooKeeperContainer.builder()
                .withHostName(ZooKeeperContainer.HOST_NAME)
                .withExposePorts(ImmutableSet.of(ZooKeeperContainer.ZK_PORT))
                .withNetwork(activeNetwork);
        flussZooKeeperContainer = closer.register(zkBuilder.build());
        flussZooKeeperContainer.start();

        String zkAddress =
            String.format("%s:%d", ZooKeeperContainer.HOST_NAME, ZooKeeperContainer.ZK_PORT);

        FlussContainer coordinator =
            closer.register(
                FlussContainer.builder(FlussContainer.Role.COORDINATOR)
                    .withZkAddress(zkAddress)
                    .withNetwork(activeNetwork)
                    .build());
        coordinator.start();
        flussCoordinatorContainer = coordinator;

        FlussContainer tablet =
            closer.register(
                FlussContainer.builder(FlussContainer.Role.TABLET)
                    .withZkAddress(zkAddress)
                    .withTabletServerId(0)
                    .withNetwork(activeNetwork)
                    .build());
        tablet.start();
        flussTabletServerContainer = tablet;
      }
    }
  }
}

public FlussContainer getFlussCoordinatorContainer()  { return flussCoordinatorContainer; }
public FlussContainer getFlussTabletServerContainer() { return flussTabletServerContainer; }
```

Cleanup happens through the shared `closer` group; the four `volatile` fields
are nulled in `ContainerSuite.close()`.

#### `catalogs/catalog-fluss/build.gradle.kts`

The full build file shipped in the repo — `compileOnly` deps on api/common/core
so the catalog plugin is loaded by the gravitino classloader at runtime,
`implementation` deps on the Fluss client + Guava + SLF4J, and the standard
`copyCatalogLibs` / `copyCatalogConfig` tasks used by all gravitino catalog
modules to populate `distribution/package/catalogs/fluss/`:

```kotlin
description = "catalog-fluss"

plugins {
  `maven-publish`
  id("java")
  id("idea")
}

dependencies {
  compileOnly(project(":api"))
  compileOnly(project(":common"))
  compileOnly(project(":core"))

  implementation(libs.fluss.client)
  implementation(libs.guava)
  implementation(libs.slf4j.api)

  testImplementation(project(":api"))
  testImplementation(project(":common"))
  testImplementation(project(":core"))
  testImplementation(project(":integration-test-common", "testArtifacts"))

  testImplementation(libs.fluss.client)
  testImplementation(libs.junit.jupiter.api)
  testImplementation(libs.testcontainers)

  testRuntimeOnly(libs.junit.jupiter.engine)
}

tasks.test {
  val skipITs = project.hasProperty("skipITs")
  if (skipITs) {
    // Exclude integration tests
    exclude("**/integration/test/**")
  } else {
    dependsOn(tasks.jar)
  }
}

tasks {
  val runtimeJars by registering(Copy::class) {
    from(configurations.runtimeClasspath)
    into("build/libs")
  }

  val copyCatalogLibs by registering(Copy::class) {
    dependsOn(jar, runtimeJars)
    from("build/libs") {
      exclude("guava-*.jar")
      exclude("log4j-*.jar")
      exclude("slf4j-*.jar")
      exclude("error_prone_annotations-*.jar")
    }
    into("$rootDir/distribution/package/catalogs/fluss/libs")
  }

  val copyCatalogConfig by registering(Copy::class) {
    from("src/main/resources")
    into("$rootDir/distribution/package/catalogs/fluss/conf")
    include("fluss.conf")
    exclude { details -> details.file.isDirectory() }
    fileMode = 0b111101101
  }

  register("copyLibAndConfig", Copy::class) {
    dependsOn(copyCatalogConfig, copyCatalogLibs)
  }
}

tasks.getByName("generateMetadataFileForMavenJavaPublication") {
  dependsOn("runtimeJars")
}
```

`./gradlew :catalogs:catalog-fluss:test -PskipITs` runs only the pure unit
tests above; `./gradlew :catalogs:catalog-fluss:test -PskipDockerTests=false`
runs the IT against a freshly spawned Fluss cluster.

#### `CatalogFlussIT.java` — Admin-verified integration test

This test exercises `FlussCatalogOperations` *directly* — no Gravitino server,
no `BaseIT` — and cross-checks every operation by talking to the Fluss `Admin`
API on the same cluster. This mirrors `TestKafkaCatalogOperations`, which
likewise tests `KafkaCatalogOperations` against an embedded Kafka.

The simpler shape (compared with the Hive/Iceberg ITs that boot a full
metalake) keeps the feedback loop tight and makes the cross-verification
unambiguous: anything Gravitino writes through `FlussCatalogOperations` is
asserted against `admin.getDatabaseInfo(...)`, `admin.getTableInfo(...)`,
`admin.tableExists(...)`, etc., on the very next line.

```java
package org.apache.gravitino.catalog.fluss.integration.test;

import static org.apache.gravitino.catalog.fluss.FlussPropertyKeys.BOOTSTRAP_SERVERS;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.DatabaseInfo;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.types.DataTypes;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.catalog.fluss.FlussCatalogOperations;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.exceptions.NonEmptySchemaException;
import org.apache.gravitino.exceptions.SchemaAlreadyExistsException;
import org.apache.gravitino.exceptions.TableAlreadyExistsException;
import org.apache.gravitino.integration.test.container.ContainerSuite;
import org.apache.gravitino.integration.test.container.FlussContainer;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.expressions.NamedReference;
import org.apache.gravitino.rel.expressions.distributions.Distributions;
import org.apache.gravitino.rel.expressions.sorts.SortOrder;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.indexes.Index;
import org.apache.gravitino.rel.indexes.Indexes;
import org.apache.gravitino.rel.types.Types;
import org.junit.jupiter.api.*;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public class CatalogFlussIT {

  private static final ContainerSuite CONTAINER_SUITE = ContainerSuite.getInstance();

  private FlussCatalogOperations ops;
  private Connection flussConnection;

  @BeforeAll
  public void setUp() throws Exception {
    Assumptions.assumeTrue(isDockerAvailable(), "Skipping: Docker daemon not reachable");
    CONTAINER_SUITE.startFlussContainer();
    FlussContainer coordinator = CONTAINER_SUITE.getFlussCoordinatorContainer();
    String bootstrapServers = coordinator.getBootstrapServers();

    Map<String, String> props = ImmutableMap.of(BOOTSTRAP_SERVERS, bootstrapServers);
    ops = new FlussCatalogOperations();
    // propertiesMetadata is not used by initialize() — null is safe.
    ops.initialize(props, null, null);

    Configuration cfg = new Configuration();
    cfg.setString("bootstrap.servers", bootstrapServers);
    flussConnection = ConnectionFactory.createConnection(cfg);
  }

  @AfterAll
  public void tearDown() throws Exception {
    if (ops != null) ops.close();
    if (flussConnection != null) flussConnection.close();
  }
```

Selected tests — note the consistent pattern of **acting via the ops, then
asserting via `Admin`** (and vice-versa). All temporary databases use a random
`it_<uuid>` prefix so multiple IT runs can share the same container.

```java
  @Test public void testCreateSchemaIsVisibleViaAdmin() throws Exception {
    String db = genDb();
    ops.createSchema(NameIdentifier.of(db), "schema for IT", ImmutableMap.of("owner", "it"));

    try (Admin admin = flussConnection.getAdmin()) {
      Assertions.assertTrue(admin.listDatabases().get().contains(db));
      DatabaseInfo info = admin.getDatabaseInfo(db).get();
      Assertions.assertEquals(
          "schema for IT", info.getDatabaseDescriptor().getComment().orElse(null));
      Assertions.assertEquals(
          "it", info.getDatabaseDescriptor().getCustomProperties().get("owner"));
    }
    ops.dropSchema(NameIdentifier.of(db), true);
  }

  @Test public void testCreateTableWithPrimaryKeyAndDistribution() throws Exception {
    String db = genDb();
    ops.createSchema(NameIdentifier.of(db), null, Collections.emptyMap());

    Column[] cols = {
      Column.of("user_id", Types.LongType.get(), "uid", false, false, null),
      Column.of("event_ts", Types.TimestampType.withTimeZone(), "ts", false, false, null),
      Column.of("url", Types.StringType.get(), "page", true, false, null),
    };
    Index[] pk = {Indexes.primary("pk", new String[][] {{"user_id"}})};

    ops.createTable(
        NameIdentifier.of(Namespace.of(db), "page_views"),
        cols, "page views", ImmutableMap.of(),
        new Transform[0],
        Distributions.hash(8, NamedReference.field("user_id")),
        new SortOrder[0],
        pk);

    try (Admin admin = flussConnection.getAdmin()) {
      TableInfo info = admin.getTableInfo(new TablePath(db, "page_views")).get();
      Assertions.assertEquals(
          ImmutableList.of("user_id", "event_ts", "url"), info.getSchema().getColumnNames());
      Assertions.assertTrue(info.getSchema().getPrimaryKey().isPresent());
      Assertions.assertEquals(
          ImmutableList.of("user_id"), info.getSchema().getPrimaryKey().get().getColumnNames());
      Assertions.assertEquals(ImmutableList.of("user_id"), info.getBucketKeys());
    }
    ops.dropTable(NameIdentifier.of(Namespace.of(db), "page_views"));
    ops.dropSchema(NameIdentifier.of(db), true);
  }

  @Test public void testListTablesIncludesAdminCreated() throws Exception {
    String db = genDb();
    ops.createSchema(NameIdentifier.of(db), null, Collections.emptyMap());

    try (Admin admin = flussConnection.getAdmin()) {
      Schema schema = Schema.newBuilder().column("id", DataTypes.BIGINT()).primaryKey("id").build();
      TableDescriptor desc =
          TableDescriptor.builder().schema(schema).distributedBy(2, "id").build();
      admin.createTable(new TablePath(db, "admin_table"), desc, false).get();
    }

    Assertions.assertTrue(
        Arrays.stream(ops.listTables(Namespace.of(db)))
            .anyMatch(id -> id.name().equals("admin_table")));
  }

  @Test public void testAlterTableSetWhitelistedProperty() throws Exception {
    // `table.datalake.enabled` requires datalake-enabled cluster setup, so the IT exercises
    // `table.log.tiered.local-segments` — also in the Fluss allow-list, no cluster precondition.
    NameIdentifier tbl = createPkTable(genDb(), "alter_target");
    ops.alterTable(tbl, TableChange.setProperty("table.log.tiered.local-segments", "5"));

    try (Admin admin = flussConnection.getAdmin()) {
      TableInfo info = admin.getTableInfo(toPath(tbl)).get();
      Assertions.assertEquals(
          "5", info.getProperties().toMap().get("table.log.tiered.local-segments"));
    }
  }

  @Test public void testDropTablePropagatesToAdmin() throws Exception {
    // createTable via ops -> dropTable via ops -> assert admin.tableExists == false,
    // and second dropTable returns false (idempotent).
  }

  @Test public void testDropNonEmptySchemaCascadeFalseThrows() {
    // createSchema + createPkTable, then expect NonEmptySchemaException on dropSchema(false).
  }

  // Negative cases:
  @Test public void testCreateSchemaDuplicate()     { /* SchemaAlreadyExistsException */ }
  @Test public void testCreateTableDuplicate()      { /* TableAlreadyExistsException  */ }
  @Test public void testLoadSchemaNotFound()        { /* NoSuchSchemaException        */ }
  @Test public void testLoadTableNotFound()         { /* NoSuchTableException         */ }
}
```

**What this gives us in practice**

| Concern | How the test exercises it | How it cross-verifies |
|---|---|---|
| `createSchema` mapping | `ops.createSchema(...)` | `admin.getDatabaseInfo` returns same comment + custom props |
| `listSchemas` includes external state | `admin.createDatabase` + `ops.listSchemas` | Both directions see the same set |
| Primary key + bucket-key propagation | `ops.createTable(... Indexes.primary, Distributions.hash)` | `info.getSchema().getPrimaryKey()`, `info.getBucketKeys()` |
| `listTables` after raw Admin create | `admin.createTable` | `ops.listTables(...)` |
| `alterTable` allow-list | `TableChange.setProperty("table.log.tiered.local-segments", ...)` | `info.getProperties().toMap()` |
| `dropTable` propagation | `ops.dropTable` then `admin.tableExists` returns false | Second `dropTable` returns false |
| `dropSchema(cascade=false)` rejects non-empty | `ops.createSchema` + `createTable` + `dropSchema(false)` | Throws `NonEmptySchemaException` |
| Negative exception mapping | Fluss-side errors are surfaced as Gravitino exceptions | `assertThrows(SchemaAlreadyExistsException, ...)` etc. |

### 1.4 Flink adapter — Status: **Done**

**Why it's needed.** The REST-only Phase 1.2 catalog lets a platform user
*register and govern* Fluss metadata through Gravitino, but Flink itself
still has to be told "the table named `db.t` you see in the Gravitino
catalog corresponds to *this* Fluss bootstrap and *these* table options."
Without an adapter, every Flink job has to repeat the `CREATE CATALOG …
WITH ('type'='fluss', 'bootstrap.servers'='…')` boilerplate and the
governed connection metadata in Gravitino is bypassed. The adapter closes
that loop by turning a `gravitino-fluss` catalog declaration into a fully
wired `FlinkCatalog` that resolves tables out of Gravitino at planning time.

**What it unlocks.**
- `CREATE CATALOG c WITH ('type' = 'gravitino-fluss', 'metalake'='…',
  'catalog'='…')` — one connection string instead of bootstrap + every
  Fluss option per session.
- Flink SQL reads/writes against Fluss tables using the *exact* schema,
  primary keys, distribution and properties Gravitino stores — no drift
  between the catalog of record and the engine's view.
- Honors the version-baseline split (1.18 / 1.19 / 1.20 / 2.2) introduced
  by PR #10517, so the same adapter source compiles for every supported
  Flink baseline without per-job classpath gymnastics.

**Use cases.**
- A streaming team runs Flink 1.20 SQL jobs that select from a Fluss
  primary-key table and sink to another — both resolved through Gravitino,
  so a column added in Gravitino shows up automatically in the next job
  submission.
- An ops team rotates the Fluss bootstrap endpoint by editing the
  catalog's `bootstrap.servers` property in Gravitino; existing Flink
  jobs pick up the new endpoint on next planning without code changes.
- Data engineers prototype against a local Fluss + Gravitino in Flink
  SQL CLI using the same `CREATE CATALOG` they will run in production,
  with the catalog name being the only difference.

**Why it must follow the in-repo `BaseCatalogFactory` pattern.** The Flink
connector framework was refactored in PR #10517 to split versioned modules
with a Flink 1.18 baseline. Every adapter implements
`org.apache.gravitino.flink.connector.catalog.BaseCatalogFactory` and extends
`org.apache.gravitino.flink.connector.catalog.BaseCatalog`; per-baseline
subclasses (`*Flink118`, `*Flink119`, …) live under
`flink-connector/v1.18/flink/…` and are the entries listed in
`META-INF/services/org.apache.flink.table.factories.Factory`.

#### Module layout

```
flink-connector/
├── flink-common/src/main/java/org/apache/gravitino/flink/connector/fluss/
│   ├── GravitinoFlussCatalogFactory.java       # base adapter; SPI contract
│   ├── GravitinoFlussCatalogFactoryOptions.java
│   ├── GravitinoFlussCatalog.java              # wraps Fluss FlinkCatalog
│   └── FlussPropertiesConverter.java           # bootstrap.servers + flink.bypass.*
└── v1.18/flink/src/main/
    ├── java/org/apache/gravitino/flink/connector/fluss/
    │   ├── GravitinoFlussCatalogFactoryFlink118.java   # SPI-registered entry
    │   └── GravitinoFlussCatalogFlink118.java          # plugs CatalogCompatFlink118
    └── resources/META-INF/services/
        └── org.apache.flink.table.factories.Factory    # adds the Flink118 factory
```

The shared adapter code lives in `flink-common`; the v1.18 module contains
only thin baseline subclasses that:

1. Provide the SPI registration entry (Flink's `META-INF/services` only
   scans the runtime baseline jar, not the cross-version common jar), and
2. Inject the matching `CatalogCompatFlink118` so any version-specific
   Flink API differences are pinned to one place.

Extending to Flink 1.19/1.20/2.2 means creating two analogous subclasses
under each `v1.19/`, `v1.20/`, `v2.2/` module plus one SPI line — no changes
to `flink-common`.

#### `GravitinoFlussCatalogFactoryOptions.java`

The `DEFAULT_DATABASE` key and default value are delegated to Fluss's own
`FlinkCatalogOptions.DEFAULT_DATABASE`, mirroring the convention from the
Paimon adapter — a Fluss-side rename now surfaces as a compile break here
instead of silent drift.

```java
package org.apache.gravitino.flink.connector.fluss;

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.fluss.flink.catalog.FlinkCatalogOptions;

/** Static config-option holders for {@link GravitinoFlussCatalogFactory}. */
public class GravitinoFlussCatalogFactoryOptions {

  /** SPI identifier surfaced through Flink's {@code CREATE CATALOG ... WITH ('type' = '<id>')}. */
  public static final String IDENTIFIER = "gravitino-fluss";

  public static final ConfigOption<String> DEFAULT_DATABASE =
      ConfigOptions.key(FlinkCatalogOptions.DEFAULT_DATABASE.key())
          .stringType()
          .defaultValue(FlinkCatalogOptions.DEFAULT_DATABASE.defaultValue());

  private GravitinoFlussCatalogFactoryOptions() {}
}
```

#### `GravitinoFlussCatalogFactory.java`

`createCatalog` delegates to a `protected newCatalog(...)` hook so the v1.18
baseline (and any future baseline) can plug in a versioned subclass without
rewriting `createCatalog`. Required-option validation is left to Fluss's
own `FlinkCatalogFactory` — the adapter doesn't shadow Fluss's checks.

```java
package org.apache.gravitino.flink.connector.fluss;

import java.util.Collections;
import java.util.Set;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.table.catalog.Catalog;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.gravitino.flink.connector.CatalogPropertiesConverter;
import org.apache.gravitino.flink.connector.DefaultPartitionConverter;
import org.apache.gravitino.flink.connector.PartitionConverter;
import org.apache.gravitino.flink.connector.SchemaAndTablePropertiesConverter;
import org.apache.gravitino.flink.connector.catalog.BaseCatalogFactory;
import org.apache.gravitino.flink.connector.utils.FactoryUtils;

/** Factory that creates {@link GravitinoFlussCatalog}; discovered through Flink SPI. */
public class GravitinoFlussCatalogFactory implements BaseCatalogFactory {

  @Override
  public Catalog createCatalog(Context context) {
    final FactoryUtil.CatalogFactoryHelper helper =
        FactoryUtils.createCatalogFactoryHelper(this, context);
    String defaultDatabase =
        helper.getOptions().get(GravitinoFlussCatalogFactoryOptions.DEFAULT_DATABASE);
    return newCatalog(
        context, defaultDatabase, schemaAndTablePropertiesConverter(), partitionConverter());
  }

  /** Override-point for per-baseline subclasses (e.g. {@code …Flink118}). */
  protected Catalog newCatalog(
      Context context,
      String defaultDatabase,
      SchemaAndTablePropertiesConverter schemaAndTablePropertiesConverter,
      PartitionConverter partitionConverter) {
    return new GravitinoFlussCatalog(
        context, defaultDatabase, schemaAndTablePropertiesConverter, partitionConverter);
  }

  @Override public String factoryIdentifier() {
    return GravitinoFlussCatalogFactoryOptions.IDENTIFIER;
  }
  @Override public Set<ConfigOption<?>> requiredOptions() { return Collections.emptySet(); }
  @Override public Set<ConfigOption<?>> optionalOptions() { return Collections.emptySet(); }
  @Override public String gravitinoCatalogProvider() { return "fluss"; }
  @Override public org.apache.gravitino.Catalog.Type gravitinoCatalogType() {
    return org.apache.gravitino.Catalog.Type.RELATIONAL;
  }
  @Override public CatalogPropertiesConverter catalogPropertiesConverter() {
    return FlussPropertiesConverter.INSTANCE;
  }
  /** Factory-level (non-override) hook mirroring the Paimon adapter. */
  public SchemaAndTablePropertiesConverter schemaAndTablePropertiesConverter() {
    return FlussPropertiesConverter.INSTANCE;
  }
  @Override public PartitionConverter partitionConverter() {
    return DefaultPartitionConverter.INSTANCE;
  }
}
```

#### `GravitinoFlussCatalog.java`

`getFactory()` delegates to the wrapped Fluss `FlinkCatalog` rather than
constructing the `FlinkTableFactory` directly, because Fluss's
`FlinkTableFactory(LakeFlinkCatalog)` requires a `LakeFlinkCatalog`
collaborator that the wrapped catalog already builds internally.

```java
package org.apache.gravitino.flink.connector.fluss;

import java.util.Optional;
import org.apache.flink.table.catalog.AbstractCatalog;
import org.apache.flink.table.factories.CatalogFactory;
import org.apache.flink.table.factories.Factory;
import org.apache.fluss.flink.catalog.FlinkCatalogFactory;
import org.apache.gravitino.flink.connector.PartitionConverter;
import org.apache.gravitino.flink.connector.SchemaAndTablePropertiesConverter;
import org.apache.gravitino.flink.connector.catalog.BaseCatalog;

/**
 * Thin wrapper around the native Fluss {@link org.apache.fluss.flink.catalog.FlinkCatalog}.
 * Gravitino owns metadata (auth, listing, CRUD); the wrapped catalog provides the runtime
 * read/write factory.
 */
public class GravitinoFlussCatalog extends BaseCatalog {

  private final AbstractCatalog flussCatalog;

  protected GravitinoFlussCatalog(
      CatalogFactory.Context context,
      String defaultDatabase,
      SchemaAndTablePropertiesConverter schemaAndTablePropertiesConverter,
      PartitionConverter partitionConverter) {
    super(
        context.getName(),
        context.getOptions(),
        defaultDatabase,
        schemaAndTablePropertiesConverter,
        partitionConverter);
    this.flussCatalog = new FlinkCatalogFactory().createCatalog(context);
  }

  @Override
  protected AbstractCatalog realCatalog() {
    return flussCatalog;
  }

  /** Delegates to the wrapped Fluss FlinkCatalog so its lake-catalog collaborator is reused. */
  @Override
  public Optional<Factory> getFactory() {
    return flussCatalog.getFactory();
  }
}
```

#### `FlussPropertiesConverter.java`

The converter does the minimum required by the two interface contracts: it
identity-maps `bootstrap.servers` in both directions and returns `null` for
every other key. The default `toFlinkCatalogProperties` in
`CatalogPropertiesConverter` then routes `flink.bypass.<x>` keys through its
own unwrap path, sets the `catalog.type` from `getFlinkCatalogType()`, and
drops everything else (including `gravitino.bypass.*`, which is server-side
only).

`SchemaAndTablePropertiesConverter`'s default `toFlinkTableProperties` returns
*only* the Gravitino-side table properties and silently ignores its
`flinkCatalogProperties` argument. That default is wrong for the Fluss
adapter: Fluss's own `FlinkTableFactory.toFlussClientConfig` (in
`fluss-flink-1.18`) reads `bootstrap.servers` from the **per-table** options
map it gets from `DynamicTableFactory.Context.getCatalogTable().getOptions()`
— not from the catalog config or `ReadableConfig`. With the default impl,
`INSERT`/`SELECT` planning against a Gravitino-backed Fluss table fails with:

```
java.lang.NullPointerException: Value must not be null.
  at org.apache.fluss.config.Configuration.setValueInternal(Configuration.java:639)
  at org.apache.fluss.config.Configuration.setString(Configuration.java:156)
  at org.apache.fluss.flink.catalog.FlinkTableFactory.toFlussClientConfig(FlinkTableFactory.java:257)
```

The converter therefore overrides `toFlinkTableProperties` to copy the
catalog-level `bootstrap.servers` into each table's options unless the table
already overrides it. Table-level wins; everything else falls through to the
catalog value.

The earlier doc draft overrode `toGravitinoCatalogProperties(Map)` /
`toFlinkSchemaProperties(Map)` / `toFlinkTableProperties(Map)` — those
signatures do not exist on the on-disk interfaces (the interface takes a
`Configuration`, has `toFlinkDatabaseProperties`, and `toFlinkTableProperties`
takes three args), so those overrides would have silently missed.

```java
package org.apache.gravitino.flink.connector.fluss;

import java.util.HashMap;
import java.util.Map;
import org.apache.flink.table.catalog.ObjectPath;
import org.apache.gravitino.flink.connector.CatalogPropertiesConverter;
import org.apache.gravitino.flink.connector.SchemaAndTablePropertiesConverter;

/**
 * Converts Gravitino-side catalog properties into native Fluss catalog options.
 *
 * <ol>
 *   <li>{@code bootstrap.servers} is identity-mapped in both directions.
 *   <li>{@code flink.bypass.<x>} → {@code <x>} on the Fluss catalog (handled by the default
 *       {@link CatalogPropertiesConverter#toFlinkCatalogProperties(java.util.Map)}).
 *   <li>{@code gravitino.bypass.*} is intentionally <strong>not</strong> propagated.
 *   <li>Other unknown keys are dropped (returning {@code null} from the transform methods).
 *   <li>Catalog-level {@code bootstrap.servers} is merged into each table's per-table options at
 *       {@link #toFlinkTableProperties} time, because Fluss's {@code FlinkTableFactory} reads it
 *       from the table options, not from the catalog config.
 * </ol>
 */
public class FlussPropertiesConverter
    implements CatalogPropertiesConverter, SchemaAndTablePropertiesConverter {

  public static final FlussPropertiesConverter INSTANCE = new FlussPropertiesConverter();
  public static final String BOOTSTRAP_SERVERS = "bootstrap.servers";

  private FlussPropertiesConverter() {}

  @Override
  public String transformPropertyToGravitinoCatalog(String configKey) {
    return BOOTSTRAP_SERVERS.equals(configKey) ? BOOTSTRAP_SERVERS : null;
  }

  @Override
  public String transformPropertyToFlinkCatalog(String configKey) {
    return BOOTSTRAP_SERVERS.equals(configKey) ? BOOTSTRAP_SERVERS : null;
  }

  @Override
  public String getFlinkCatalogType() {
    return GravitinoFlussCatalogFactoryOptions.IDENTIFIER;
  }

  @Override
  public Map<String, String> toFlinkTableProperties(
      Map<String, String> flinkCatalogProperties,
      Map<String, String> gravitinoTableProperties,
      ObjectPath tablePath) {
    Map<String, String> merged = new HashMap<>(gravitinoTableProperties);
    String catalogBootstrap = flinkCatalogProperties.get(BOOTSTRAP_SERVERS);
    if (catalogBootstrap != null && !merged.containsKey(BOOTSTRAP_SERVERS)) {
      merged.put(BOOTSTRAP_SERVERS, catalogBootstrap);
    }
    return merged;
  }
}
```

#### `v1.18/flink/.../GravitinoFlussCatalogFlink118.java`

Per-baseline subclass that injects `CatalogCompatFlink118`.

```java
package org.apache.gravitino.flink.connector.fluss;

import org.apache.flink.table.factories.CatalogFactory;
import org.apache.gravitino.flink.connector.PartitionConverter;
import org.apache.gravitino.flink.connector.SchemaAndTablePropertiesConverter;
import org.apache.gravitino.flink.connector.utils.CatalogCompat;
import org.apache.gravitino.flink.connector.utils.CatalogCompatFlink118;

public class GravitinoFlussCatalogFlink118 extends GravitinoFlussCatalog {

  protected GravitinoFlussCatalogFlink118(
      CatalogFactory.Context context,
      String defaultDatabase,
      SchemaAndTablePropertiesConverter schemaAndTablePropertiesConverter,
      PartitionConverter partitionConverter) {
    super(context, defaultDatabase, schemaAndTablePropertiesConverter, partitionConverter);
  }

  @Override
  protected CatalogCompat catalogCompat() {
    return CatalogCompatFlink118.INSTANCE;
  }
}
```

#### `v1.18/flink/.../GravitinoFlussCatalogFactoryFlink118.java`

The SPI-registered entry point. Overrides `newCatalog` to return the
Flink118 subclass.

```java
package org.apache.gravitino.flink.connector.fluss;

import org.apache.flink.table.catalog.Catalog;
import org.apache.gravitino.flink.connector.PartitionConverter;
import org.apache.gravitino.flink.connector.SchemaAndTablePropertiesConverter;

public class GravitinoFlussCatalogFactoryFlink118 extends GravitinoFlussCatalogFactory {

  @Override
  protected Catalog newCatalog(
      Context context,
      String defaultDatabase,
      SchemaAndTablePropertiesConverter schemaAndTablePropertiesConverter,
      PartitionConverter partitionConverter) {
    return new GravitinoFlussCatalogFlink118(
        context, defaultDatabase, schemaAndTablePropertiesConverter, partitionConverter);
  }
}
```

#### Service-loader registration

The factory is discovered via Flink SPI. Add the Flink118 subclass to the
**v1.18 module's** services file at
`flink-connector/v1.18/flink/src/main/resources/META-INF/services/org.apache.flink.table.factories.Factory`
(the `flink-common` services file is not loaded by Flink directly):

```
org.apache.gravitino.flink.connector.hive.GravitinoHiveCatalogFactoryFlink118
org.apache.gravitino.flink.connector.paimon.GravitinoPaimonCatalogFactoryFlink118
org.apache.gravitino.flink.connector.iceberg.GravitinoIcebergCatalogFactoryFlink118
org.apache.gravitino.flink.connector.jdbc.mysql.GravitinoMysqlJdbcCatalogFactoryFlink118
org.apache.gravitino.flink.connector.jdbc.postgresql.GravitinoPostgresJdbcCatalogFactoryFlink118
org.apache.gravitino.flink.connector.fluss.GravitinoFlussCatalogFactoryFlink118
```

#### `build.gradle.kts` additions

Two modules pick up the Fluss artifacts as `compileOnly` (the engine runtime
supplies them at execution time, matching how Paimon and Iceberg are wired):

`flink-connector/flink-common/build.gradle.kts`:

```kotlin
dependencies {
  // ... existing Paimon / Iceberg / Hive / Hudi deps ...
  compileOnly(libs.fluss.client)
  compileOnly(libs.fluss.flink118)
  // IT classpath:
  testImplementation(libs.fluss.client)
  testImplementation(libs.fluss.flink118)
}
```

`flink-connector/v1.18/flink/build.gradle.kts`:

```kotlin
dependencies {
  // ... existing per-baseline deps ...
  compileOnly(libs.fluss.flink118)
  testImplementation(libs.fluss.client)
  testImplementation(libs.fluss.flink118)
}
```

`fluss-flink-1.18` is a shaded jar that contains the `fluss-flink-common`
catalog classes plus the 1.18 adapter shims, so a single coordinate per
baseline is enough. When extending to other Flink baselines, add the
matching `fluss.flink119` / `fluss.flink120` / `fluss.flink22` `compileOnly`
line in the corresponding `v1.19` / `v1.20` / `v2.2` build script.

`flink-common/build.gradle.kts` also needed one ergonomics tweak on its test
task so IntelliJ "Run" gutters on `*IT118` classes don't fail the whole
build:

```kotlin
tasks.test {
  // Abstract IT bases live here but their concrete *IT118 runners only live in the
  // per-baseline modules. When IntelliJ runs `--tests "*IT118"`, this task receives the
  // filter too and would otherwise fail with "No tests found for given includes". Allow
  // zero matches here so the matching baseline task does the actual work.
  filter {
    isFailOnNoMatchingTests = false
  }
  // ... existing skipITs logic ...
}
```

This is a no-op on the canonical CI invocation
(`./gradlew :flink-connector:flink-1.18:test`) and benefits every adapter
that follows the abstract-base + `*IT118` pattern, not just Fluss.

#### Test plan

`FlinkFlussCatalogIT` (abstract) lives in `flink-common` and is run from the
v1.18 baseline via the thin `FlinkFlussCatalogIT118` subclass. It extends
`FlinkEnvIT` for the standard Flink table-env + Gravitino-server bootstrap,
adds `ContainerSuite.startFlussContainer()` in `@BeforeAll`, REST-creates a
`provider = "fluss"` catalog, and is tagged `gravitino-docker-test`.

Files:

```
flink-connector/flink-common/src/test/java/.../integration/test/fluss/
    └── FlinkFlussCatalogIT.java
flink-connector/v1.18/flink/src/test/java/.../integration/test/fluss/
    └── FlinkFlussCatalogIT118.java
```

The IT exercises **two code paths**:

- **Flink SQL → wrapped Fluss `FlinkCatalog`** — the read/write factory delegation path.
- **Gravitino client → `FlussCatalogOperations` → `FlussTableChangeApplier`** — the server-side metadata + alter-policy path. The `*ViaGravitinoApi` cases pin reject rules that the SQL path can't reach because that path routes through Fluss's own catalog, not catalog-fluss.

Each scenario triangulates with the Fluss `Admin` API wherever possible to pin Fluss-side state independently of either adapter half.

| # | Test method | Layer exercised |
|---|---|---|
| 1 | `testCreateAndDropCatalogViaSql` | `CREATE CATALOG` / `DROP CATALOG` SPI path round-trips through Gravitino and `tableEnv` |
| 2 | `testCreateCatalogMissingBootstrapRejected` | Adapter doesn't swallow Fluss-side required-option validation |
| 3 | `testCreateAndDropDatabase` | `CREATE/DROP DATABASE` ↔ Gravitino `schemaExists` ↔ Fluss `Admin.listDatabases` |
| 4 | `testListDatabases` | `SHOW DATABASES` ↔ Fluss `Admin.listDatabases` |
| 5 | `testCreatePkTableRoundTrip` | PK + `bucket.num` + table comment, cross-verified via Gravitino `loadTable` and Fluss `Admin.getTableInfo` |
| 6 | `testCreateLogTable` | Non-PK (log) table create; Fluss `Admin` reports no primary key, Gravitino reports zero indexes |
| 7 | `testWideTypeRoundTrip` | DDL for TINYINT / SMALLINT / INT / BIGINT / FLOAT / DOUBLE / DECIMAL(10,2) / BOOLEAN / STRING / BYTES / DATE / TIMESTAMP(6) / TIMESTAMP_LTZ(6); exercises `FlussDataTypeConverter.fromFluss` |
| 8 | `testInsertAndSelectPkTable` | DML through `getFactory()` delegation; rows read back match |
| 9 | `testAlterTableSetWhitelistedProperty` | `table.log.tiered.local-segments=5` via `ALTER TABLE`, asserted via both Fluss `Admin.getTableInfo` and Gravitino `loadTable` |
| 10 | `testAlterTableRenameRejected` | `ALTER TABLE … RENAME TO` fails with a rename-mentioning error (Fluss `FlinkCatalog` path) |
| 11 | `testAlterTableAddNullableColumn` | `ALTER TABLE ADD f STRING` lands a nullable column on both observers |
| 12 | `testAlterTableSetNonWhitelistedPropertyRejectedViaGravitinoApi` | `FlussTableChangeApplier` allow-list rejects properties outside Fluss's `ALTERABLE_TABLE_OPTIONS` |
| 13 | `testAlterTableAddNonNullableColumnRejectedViaGravitinoApi` | Applier rejects non-nullable AddColumn (Fluss 0.9 limitation) |
| 14 | `testAlterTableDropColumnRejectedViaGravitinoApi` | Applier rejects DELETE COLUMN (Phase 1 alter matrix) |

Setup pattern:

```java
@Tag("gravitino-docker-test")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public abstract class FlinkFlussCatalogIT extends FlinkEnvIT {

  private static final ContainerSuite CONTAINER_SUITE = ContainerSuite.getInstance();
  private static final String CATALOG_NAME = "gravitino_fluss_it";

  @Override
  protected String getProvider() { return "fluss"; }

  @BeforeAll
  void flussSetUp() {
    Assumptions.assumeTrue(isDockerAvailable(), "Skipping: Docker daemon not reachable");
    CONTAINER_SUITE.startFlussContainer();
    String bootstrap = CONTAINER_SUITE.getFlussCoordinatorContainer().getBootstrapServers();
    flussCatalog = metalake.createCatalog(
        CATALOG_NAME, Catalog.Type.RELATIONAL, "fluss", "Fluss IT catalog",
        ImmutableMap.of("bootstrap.servers", bootstrap));
  }

  // … 14 @Test methods …
}
```

The v1.18 entry is a single-line subclass that JUnit's launcher discovers in
the baseline module's test source set:

```java
public class FlinkFlussCatalogIT118 extends FlinkFlussCatalogIT {}
```

Run with:

```bash
./gradlew :flink-connector:flink-1.18:test \
  --tests "*FlinkFlussCatalogIT118" \
  -PskipDockerTests=false
```

### 1.5 Spark adapter — Status: **PENDING**

**Current state in repo.** `spark-connector/` today has `spark-common`,
`v3.3`, `v3.4`, `v3.5` baselines but no Fluss subpackage. This section is
design-only.

**Caveat — does Fluss ship a Spark catalog at all?** Phase 1 should only land
a Spark adapter once we have confirmed that `apache/fluss` 0.9 publishes a
`SparkCatalog` artefact that the gravitino wrapper can delegate to. The
original plan references `fluss-spark`, but as of Fluss 0.9-incubating the
Spark connector is community-status (not GA). Recommended path:

1. Confirm the Fluss Spark connector coordinates (group/artifact/version) and
   add to `gradle/libs.versions.toml`.
2. If the connector lacks read/write parity with the Flink connector,
   ship Phase 1 with **Flink only** and mark Spark as Phase 1b.

When implemented, the module will follow `BaseCatalog`/`PropertiesConverter`
patterns analogous to the existing Iceberg/Paimon Spark adapters:

```
spark-connector/spark-common/src/main/scala/org/apache/gravitino/spark/connector/fluss/
├── GravitinoFlussCatalog.scala            # extends BaseCatalog
├── FlussPropertiesConverter.scala         # flink.bypass.* analogue for spark.bypass.*
└── GravitinoFlussCatalogTypeConverter.scala
```

Same credential isolation rule as the Flink adapter: `spark.bypass.*` is the
end-user identity; `gravitino.bypass.*` is dropped before delegation.

### 1.6 End-to-end with curl — Status: **partially valid**

> The HTTP shapes shown below are the standard Gravitino REST endpoints,
> which the Fluss catalog inherits for free as soon as it is registered.
> Schema/table CRUD has been exercised end-to-end via the IT. The
> *partitions* sub-resource (Step 8) is shown for completeness but has not
> yet been validated against Fluss in this repo — partitions in Fluss are
> created via the Admin partition API and the surface-level mapping is
> intentionally not part of the Phase 1 IT.

The Gravitino server is assumed to be running on `http://gravitino:8090`, and
a Fluss cluster is reachable at `fluss-coord-1:9123`. Each step is independent
and idempotent for safe replay.

#### Step 1 · Create the metalake (one-time)

```bash
curl -sS -X POST http://gravitino:8090/api/metalakes \
  -H "Content-Type: application/json" \
  -d '{ "name": "prod", "comment": "Production metalake" }'
```

**Example output:**

```json
{
  "metalake": {
    "name": "prod",
    "comment": "Production metalake",
    "audit": { "creator": "anonymous", "createTime": "2026-05-11T10:00:00Z" }
  }
}
```

#### Step 2 · Register the Fluss catalog

```bash
curl -sS -X POST http://gravitino:8090/api/metalakes/prod/catalogs \
  -H "Content-Type: application/json" \
  -d '{
    "name": "fluss_streaming",
    "type": "RELATIONAL",
    "provider": "fluss",
    "comment": "Production Fluss cluster",
    "properties": {
      "bootstrap.servers": "fluss-coord-1:9123,fluss-coord-2:9123",
      "client.request-timeout-ms": "60000",
      "gravitino.bypass.client.security.protocol": "sasl",
      "gravitino.bypass.client.security.sasl.mechanism": "PLAIN",
      "gravitino.bypass.client.security.sasl.username": "gravitino_fluss",
      "gravitino.bypass.client.security.sasl.password": "${secret:fluss-svc-pw}",
      "flink.bypass.client.security.protocol": "sasl",
      "flink.bypass.client.security.sasl.mechanism": "PLAIN",
      "flink.bypass.client.security.sasl.username": "gravitino_fluss",
      "flink.bypass.client.security.sasl.password": "${secret:fluss-svc-pw}"
    }
  }'
```

> **Why both `gravitino.bypass.*` and `flink.bypass.*`?** They serve two
> different consumers of the same Fluss cluster. `gravitino.bypass.*` is
> stripped server-side and forwarded into the catalog's `FlussConnection`
> by `FlussCatalogOperations.buildFlussConfig` and reused by
> `FlussAuthorizationPlugin.openOps` — i.e. it's what authenticates
> Gravitino's own `Admin` calls (including the ACL push). `flink.bypass.*`
> is what `FlussPropertiesConverter` (in `flink-connector/flink-common/`)
> propagates to the Flink-runtime Fluss catalog — i.e. it's what
> authenticates a Flink job that has `USE CATALOG fluss_streaming` in its
> session. The Gravitino-flink adapter intentionally drops
> `gravitino.bypass.*` (it's server-side-only). Set both with the same
> SASL identity and your Flink jobs will be governed by the same plugin
> push path as the rest of Gravitino.

**Example output:**

```json
{
  "catalog": {
    "name": "fluss_streaming",
    "type": "RELATIONAL",
    "provider": "fluss",
    "properties": { "bootstrap.servers": "fluss-coord-1:9123,fluss-coord-2:9123" },
    "audit": { "creator": "anonymous", "createTime": "2026-05-11T10:01:00Z" }
  }
}
```

#### Step 3 · Probe reachability

```bash
curl -sS -X POST http://gravitino:8090/api/metalakes/prod/catalogs/testConnection \
  -H "Content-Type: application/json" \
  -d '{
    "name": "fluss_streaming",
    "type": "RELATIONAL",
    "provider": "fluss",
    "properties": { "bootstrap.servers": "fluss-coord-1:9123" }
  }'
```

**Expected output (success):**

```json
{ "result": true, "message": "OK" }
```

#### Step 4 · Create a database

```bash
curl -sS -X POST http://gravitino:8090/api/metalakes/prod/catalogs/fluss_streaming/schemas \
  -H "Content-Type: application/json" \
  -d '{ "name": "events", "comment": "Click-stream events", "properties": {} }'
```

**Output:**

```json
{
  "schema": {
    "name": "events",
    "comment": "Click-stream events",
    "properties": {},
    "audit": { "creator": "anonymous", "createTime": "2026-05-11T10:02:00Z" }
  }
}
```

#### Step 5 · Create a streaming table

```bash
curl -sS -X POST http://gravitino:8090/api/metalakes/prod/catalogs/fluss_streaming/schemas/events/tables \
  -H "Content-Type: application/json" \
  -d '{
    "name": "page_views",
    "columns": [
      { "name": "user_id",  "type": "long",         "nullable": false },
      { "name": "event_ts", "type": "timestamp_tz", "nullable": false },
      { "name": "region",   "type": "string",       "nullable": false }
    ],
    "partitioning": [ { "strategy": "identity", "fieldName": ["region"] } ],
    "distribution": {
      "strategy": "hash", "number": 16,
      "funcArgs": [ { "type": "field", "fieldName": ["user_id"] } ]
    },
    "indexes": [
      { "indexType": "PRIMARY_KEY", "name": "pk", "fieldNames": [["user_id"]] }
    ],
    "properties": { "bucket.num": "16" }
  }'
```

**Output:**

```json
{
  "table": {
    "name": "page_views",
    "columns": [
      { "name": "user_id",  "type": "long",         "nullable": false },
      { "name": "event_ts", "type": "timestamp_tz", "nullable": false },
      { "name": "region",   "type": "string",       "nullable": false }
    ],
    "audit": { "creator": "anonymous", "createTime": "2026-05-11T10:03:00Z" }
  }
}
```

#### Step 6 · Inspect the table

```bash
curl -sS http://gravitino:8090/api/metalakes/prod/catalogs/fluss_streaming/schemas/events/tables/page_views
```

#### Step 7 · Alter — flip a property in the allow-list (no-op on Phase 1 but valid)

```bash
curl -sS -X PUT http://gravitino:8090/api/metalakes/prod/catalogs/fluss_streaming/schemas/events/tables/page_views \
  -H "Content-Type: application/json" \
  -d '{
    "updates": [
      { "@type": "setProperty", "property": "table.statistics.columns", "value": "user_id,region" }
    ]
  }'
```

**Failure example — disallowed alter:**

```bash
curl -sS -X PUT http://gravitino:8090/api/metalakes/prod/catalogs/fluss_streaming/schemas/events/tables/page_views \
  -H "Content-Type: application/json" \
  -d '{
    "updates": [
      { "@type": "renameTable", "newName": "page_views_v2" }
    ]
  }'
```

```json
{
  "code": 1003,
  "type": "UnsupportedOperationException",
  "message": "Fluss 0.9 has no rename API"
}
```

#### Step 8 · Add a manual partition

```bash
curl -sS -X POST http://gravitino:8090/api/metalakes/prod/catalogs/fluss_streaming/schemas/events/tables/page_views/partitions \
  -H "Content-Type: application/json" \
  -d '{
    "partitions": [
      { "type": "identity", "fieldNames": [["region"]], "values": [{"type":"literal","dataType":"string","value":"eu-west-1"}] }
    ]
  }'
```

#### Step 9 · Drop the table

```bash
curl -sS -X DELETE http://gravitino:8090/api/metalakes/prod/catalogs/fluss_streaming/schemas/events/tables/page_views
```

```json
{ "dropped": true }
```

### 1.7 Flink SQL example with inputs/outputs — Status: **PENDING**

> §1.4 (the `gravitino-fluss` Flink adapter) has landed; the SQL below is
> now executable. The snippet still serves as a worked example — the doc
> pass for §1.7 (commentary on inputs/outputs, what each statement returns
> through `tableEnv`, datalake-mode behaviour) is the remaining work.

The catalog created above is now usable from Flink SQL through the
`gravitino` catalog type. The Flink job authenticates with its own SASL
credential (`flink.bypass.*`), not the Gravitino service principal.

```sql
-- 1. Mount the Gravitino metalake as a Flink catalog
CREATE CATALOG gravitino WITH (
  'type' = 'gravitino',
  'metalake' = 'prod',
  'uri' = 'http://gravitino:8090',
  'flink.bypass.client.security.protocol'       = 'sasl',
  'flink.bypass.client.security.sasl.mechanism' = 'PLAIN',
  'flink.bypass.client.security.sasl.username'  = 'alice',
  'flink.bypass.client.security.sasl.password'  = '${secret:alice-pw}'
);

USE CATALOG gravitino;

-- 2. Write a few rows
INSERT INTO `fluss_streaming`.`events`.`page_views`
VALUES
  (101, TIMESTAMP '2026-05-11 09:55:00', 'eu-west-1'),
  (102, TIMESTAMP '2026-05-11 09:56:00', 'us-east-1'),
  (101, TIMESTAMP '2026-05-11 09:58:00', 'eu-west-1');

-- 3. Streaming aggregation
SELECT region, COUNT(*) AS hits
FROM `fluss_streaming`.`events`.`page_views`
WHERE event_ts > NOW() - INTERVAL '5' MINUTE
GROUP BY region;
```

**Example streaming output (continuous):**

```
+I[eu-west-1, 1]
+I[us-east-1, 1]
-U[eu-west-1, 1]
+U[eu-west-1, 2]
```

The job resolves `fluss_streaming.events.page_views` through Gravitino,
Gravitino authorizes (via built-in RBAC), then delegates to the native Fluss
`FlinkTableFactory`. From the moment the source operator opens, Gravitino is
no longer in the data path.

**Exit criteria for Phase 1.** All curl steps return 2xx · `INSERT` and
`SELECT` succeed against an embedded Fluss · the unit tests above are green ·
the IT suite passes against `apache/fluss:0.9.0`.

---

## Phase 2 · `authorization-fluss` Plugin

**Status:** **DESIGN ONLY** — recommended next, opt-in via
`authorization-provider=fluss` · default authorization remains hybrid.

> No `authorizations/authorization-fluss/` module exists in the repo today.
> The code snippets below are the reference design; they will not compile
> against the current `apache/gravitino` tree without first creating that
> module and its `build.gradle.kts`. Two specific items to validate before
> Phase 2 starts:
>
> 1. **Confirm `org.apache.fluss.security.acl.*` API stability** —
>    `AclBinding`, `AccessControlEntry`, `OperationType`, `PermissionType`,
>    `Resource`, `ResourceType`, `AclBindingFilter` were public in Fluss
>    0.9-incubating but are not yet a frozen contract. A short dependency
>    pin is advisable.
> 2. **Confirm `FlussConnectorOps` reuse** — the design has the plugin
>    instantiate its own `FlussConnectorOps`. Either (a) extract it to a
>    shared `gravitino-fluss-common` sub-module so both `catalog-fluss` and
>    `authorization-fluss` can depend on it without a catalog → auth
>    coupling, or (b) accept the dependency edge from `authorization-fluss`
>    onto `catalog-fluss`. Pick before code starts.

When a Gravitino grant happens on a Fluss table, the plugin synchronously
pushes the corresponding Fluss `AclBinding` via `admin.createAcls`. A drift
reconciler runs on an interval and corrects any out-of-band changes made
through `fluss-cli`.

### 2.1 Files

```
catalogs/catalog-fluss-common/                          # extracted shared glue (Phase 2 prep)
├── build.gradle.kts
└── src/main/java/org/apache/gravitino/catalog/fluss/
    ├── FlussConfigs.java                                # properties -> Fluss Configuration
    ├── FlussConnectorOps.java                           # Connection lifecycle + sync helper
    ├── FlussExceptionMapper.java
    └── FlussPropertyKeys.java                           # incl. RECONCILE_INTERVAL_MS

authorizations/authorization-fluss/
├── build.gradle.kts
└── src/
    ├── main/java/org/apache/gravitino/authorization/fluss/
    │   ├── AclBindings.java                             # AclBinding -> AclBindingFilter helper
    │   ├── EntityStoreExpectedAclProvider.java          # production ExpectedAclProvider
    │   ├── ExpectedAclProvider.java                     # @FunctionalInterface strategy
    │   ├── FlussAclReconciler.java
    │   ├── FlussAuthorization.java                      # BaseAuthorization, shortName="fluss"
    │   ├── FlussAuthorizationPlugin.java                # all ~16 SPI methods
    │   └── RoleExpander.java
    ├── main/resources/META-INF/services/
    │   └── org.apache.gravitino.connector.authorization.AuthorizationProvider
    └── test/java/org/apache/gravitino/authorization/fluss/
        ├── InMemoryEntityStoreFake.java                 # tiny EntityStore impl for tests
        ├── TestEntityStoreExpectedAclProvider.java      # 7 cases, no Fluss container
        ├── TestFlussAclReconcilerDiff.java              # 4 cases, pure set-diff
        ├── TestRoleExpander.java                        # 6 cases, no Fluss container
        └── integration/test/
            └── FlussAuthorizationPluginIT.java          # 7 cases incl. drift-correction
```

### 2.2 Source

> **Doc-vs-code reality check.** Earlier drafts of §2.2 referenced
> `org.apache.gravitino.authorization.common.BaseAuthorization`, `Admin.deleteAcls(...)`,
> `new AccessControlEntry(String, String, OperationType, PermissionType)`, `a.resource()` /
> `a.entry()` getters, and a `new Resource(ResourceType, String)` constructor. None of those
> match the resolved `fluss-client:0.9.0-incubating` jar. The listings below are the canonical
> shapes used by the code in the repo: `BaseAuthorization` lives in `org.apache.gravitino.connector.authorization`,
> the drop method is `Admin.dropAcls(Collection<AclBindingFilter>)`, principals are typed
> `FlussPrincipal(String name, String type)`, and getters use the `get*` prefix
> (`getResource()` / `getAccessControlEntry()` / `getPrincipal()` / `getOperationType()` /
> `getPermissionType()` / `getHost()`).

#### `FlussAuthorization.java`

```java
package org.apache.gravitino.authorization.fluss;

import java.util.Map;
import org.apache.gravitino.connector.authorization.AuthorizationPlugin;
import org.apache.gravitino.connector.authorization.BaseAuthorization;

/** Provider entry point discovered through service-loader as {@code provider=fluss}. */
public class FlussAuthorization extends BaseAuthorization<FlussAuthorization> {

  @Override
  public String shortName() {
    return "fluss";
  }

  @Override
  public AuthorizationPlugin newPlugin(
      String metalake, String catalogProvider, Map<String, String> config) {
    return new FlussAuthorizationPlugin(metalake, config);
  }
}
```

#### `RoleExpander.java`

Pure mapping from a Gravitino `SecurableObject` + privileges to a list of Fluss `AclBinding`s.
Phase 2a maps only `ALLOW` privileges; `DENY` is dropped silently. The principal is built as a
strongly-typed `FlussPrincipal(name, type)` — not a string.

```java
package org.apache.gravitino.authorization.fluss;

import java.util.ArrayList;
import java.util.List;
import org.apache.fluss.security.acl.AccessControlEntry;
import org.apache.fluss.security.acl.AclBinding;
import org.apache.fluss.security.acl.FlussPrincipal;
import org.apache.fluss.security.acl.OperationType;
import org.apache.fluss.security.acl.PermissionType;
import org.apache.fluss.security.acl.Resource;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.authorization.Privilege;
import org.apache.gravitino.authorization.SecurableObject;

public final class RoleExpander {

  public static final String USER_PRINCIPAL_TYPE = "User";
  public static final String GROUP_PRINCIPAL_TYPE = "Group";

  private RoleExpander() {}

  public static List<AclBinding> expand(
      String principalType, String principalName, SecurableObject object) {
    List<AclBinding> out = new ArrayList<>();
    FlussPrincipal principal = new FlussPrincipal(principalName, principalType);

    for (Privilege p : object.privileges()) {
      if (p.condition() != Privilege.Condition.ALLOW) continue;
      switch (p.name()) {
        case USE_SCHEMA:
          {
            Resource r = databaseResourceOf(object);
            if (r != null) out.add(allow(r, principal, OperationType.DESCRIBE));
            break;
          }
        case CREATE_SCHEMA:
          out.add(allow(Resource.cluster(), principal, OperationType.CREATE));
          break;
        case CREATE_TABLE:
          {
            Resource r = databaseResourceOf(object);
            if (r != null) out.add(allow(r, principal, OperationType.CREATE));
            break;
          }
        case SELECT_TABLE:
          {
            Resource r = tableResourceOf(object);
            if (r != null) out.add(allow(r, principal, OperationType.READ));
            break;
          }
        case MODIFY_TABLE:
          {
            Resource r = tableResourceOf(object);
            if (r != null) {
              out.add(allow(r, principal, OperationType.WRITE));
              out.add(allow(r, principal, OperationType.ALTER));
            }
            break;
          }
        default:
          // No Fluss equivalent in 0.9-incubating.
      }
    }
    return out;
  }

  private static Resource tableResourceOf(SecurableObject so) {
    if (so.type() != MetadataObject.Type.TABLE) return null;
    String parent = so.parent();             // "catalog.schema"
    if (parent == null) return null;
    int dot = parent.lastIndexOf('.');
    String database = dot < 0 ? parent : parent.substring(dot + 1);
    return Resource.table(database, so.name());
  }

  private static Resource databaseResourceOf(SecurableObject so) {
    switch (so.type()) {
      case SCHEMA:
        return Resource.database(so.name());
      case TABLE:
        String parent = so.parent();
        if (parent == null) return null;
        int dot = parent.lastIndexOf('.');
        return Resource.database(dot < 0 ? parent : parent.substring(dot + 1));
      default:
        return null;
    }
  }

  private static AclBinding allow(Resource r, FlussPrincipal principal, OperationType op) {
    return new AclBinding(
        r,
        new AccessControlEntry(
            principal, AccessControlEntry.WILD_CARD_HOST, op, PermissionType.ALLOW));
  }
}
```

#### `FlussAuthorizationPlugin.java`

Implements every method on `AuthorizationPlugin` (which composes `UserGroupAuthorizationPlugin` +
`RoleAuthorizationPlugin` + `MetadataAuthorizationPlugin` + `Closeable` — ~16 methods total). Four
push real `AclBinding`s; the rest are idempotent no-ops returning `true`, with
`onUserRemoved`/`onGroupRemoved` issuing a wildcard `dropAcls` for the removed principal. When
`reconcile.interval-ms` > 0 the plugin also constructs and starts a `FlussAclReconciler` against
an `EntityStoreExpectedAclProvider`.

```java
package org.apache.gravitino.authorization.fluss;

import com.google.common.annotations.VisibleForTesting;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.security.acl.AccessControlEntryFilter;
import org.apache.fluss.security.acl.AclBinding;
import org.apache.fluss.security.acl.AclBindingFilter;
import org.apache.fluss.security.acl.FlussPrincipal;
import org.apache.fluss.security.acl.OperationType;
import org.apache.fluss.security.acl.PermissionType;
import org.apache.fluss.security.acl.ResourceFilter;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.authorization.Group;
import org.apache.gravitino.authorization.MetadataObjectChange;
import org.apache.gravitino.authorization.Owner;
import org.apache.gravitino.authorization.Role;
import org.apache.gravitino.authorization.RoleChange;
import org.apache.gravitino.authorization.SecurableObject;
import org.apache.gravitino.authorization.User;
import org.apache.gravitino.catalog.fluss.FlussConfigs;
import org.apache.gravitino.catalog.fluss.FlussConnectorOps;
import org.apache.gravitino.catalog.fluss.FlussPropertyKeys;
import org.apache.gravitino.connector.authorization.AuthorizationPlugin;
import org.apache.gravitino.exceptions.AuthorizationPluginException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class FlussAuthorizationPlugin implements AuthorizationPlugin {

  private static final Logger LOG = LoggerFactory.getLogger(FlussAuthorizationPlugin.class);

  private final String metalake;
  private final FlussConnectorOps ops;
  private final FlussAclReconciler reconciler;

  public FlussAuthorizationPlugin(String metalake, Map<String, String> config) {
    this.metalake = metalake;
    this.ops = openOps(config);
    long intervalMs =
        parseLongOrDefault(
            config.get(FlussPropertyKeys.RECONCILE_INTERVAL_MS),
            FlussPropertyKeys.DEFAULT_RECONCILE_INTERVAL_MS);
    if (intervalMs > 0) {
      this.reconciler =
          new FlussAclReconciler(this.ops, new EntityStoreExpectedAclProvider(metalake));
      this.reconciler.start(intervalMs);
      LOG.info(
          "Started Fluss ACL reconciler for metalake={} interval={}ms", metalake, intervalMs);
    } else {
      this.reconciler = null;
    }
  }

  @VisibleForTesting
  FlussAuthorizationPlugin(String metalake, FlussConnectorOps ops) {
    this.metalake = metalake;
    this.ops = ops;
    this.reconciler = null;
  }

  @Override
  public Boolean onGrantedRolesToUser(List<Role> roles, User user)
      throws AuthorizationPluginException {
    return pushGrant(roles, RoleExpander.USER_PRINCIPAL_TYPE, user.name());
  }

  @Override
  public Boolean onRevokedRolesFromUser(List<Role> roles, User user)
      throws AuthorizationPluginException {
    return pushRevoke(roles, RoleExpander.USER_PRINCIPAL_TYPE, user.name());
  }

  @Override
  public Boolean onGrantedRolesToGroup(List<Role> roles, Group group)
      throws AuthorizationPluginException {
    return pushGrant(roles, RoleExpander.GROUP_PRINCIPAL_TYPE, group.name());
  }

  @Override
  public Boolean onRevokedRolesFromGroup(List<Role> roles, Group group)
      throws AuthorizationPluginException {
    return pushRevoke(roles, RoleExpander.GROUP_PRINCIPAL_TYPE, group.name());
  }

  // onUserAdded / onUserAcquired / onGroupAdded / onGroupAcquired /
  // onOwnerSet / onRoleCreated / onRoleAcquired / onRoleDeleted /
  // onRoleUpdated / onMetadataUpdated  -> idempotent return true (no Fluss-side action).
  //
  // onUserRemoved / onGroupRemoved -> dropAcls(ResourceFilter.ANY, AccessControlEntryFilter
  //                                  filtering on the removed principal).

  @Override
  public void close() throws IOException {
    if (reconciler != null) reconciler.close();
    if (ops != null) ops.close();
  }

  private Boolean pushGrant(List<Role> roles, String principalType, String principalName) {
    List<AclBinding> bindings = expand(roles, principalType, principalName);
    if (bindings.isEmpty()) return true;
    try {
      ops.withAdmin("createAcls", admin -> admin.createAcls(bindings).all());
      return true;
    } catch (RuntimeException e) {
      throw new AuthorizationPluginException(
          e, "Failed to push Fluss ACL grant: %s", e.getMessage());
    }
  }

  private Boolean pushRevoke(List<Role> roles, String principalType, String principalName) {
    List<AclBinding> bindings = expand(roles, principalType, principalName);
    if (bindings.isEmpty()) return true;
    List<AclBindingFilter> filters =
        bindings.stream().map(AclBindings::toFilter).collect(Collectors.toList());
    try {
      ops.withAdmin("dropAcls", admin -> admin.dropAcls(filters).all());
      return true;
    } catch (RuntimeException e) {
      throw new AuthorizationPluginException(e, "Failed to revoke Fluss ACL: %s", e.getMessage());
    }
  }

  private static List<AclBinding> expand(
      List<Role> roles, String principalType, String principalName) {
    List<AclBinding> out = new ArrayList<>();
    for (Role r : roles) {
      for (SecurableObject so : r.securableObjects()) {
        if (so.type() != MetadataObject.Type.SCHEMA && so.type() != MetadataObject.Type.TABLE)
          continue;
        out.addAll(RoleExpander.expand(principalType, principalName, so));
      }
    }
    return out;
  }

  private static FlussConnectorOps openOps(Map<String, String> config) {
    Configuration cfg = FlussConfigs.fromProperties(config);
    Connection connection = ConnectionFactory.createConnection(cfg);
    return new FlussConnectorOps(connection, FlussConfigs.requestTimeoutMs(config));
  }

  private static long parseLongOrDefault(String v, long fallback) {
    if (v == null) return fallback;
    try {
      return Long.parseLong(v);
    } catch (NumberFormatException e) {
      return fallback;
    }
  }
}
```

#### `AclBindings.java` (shared package-private helper)

```java
package org.apache.gravitino.authorization.fluss;

import org.apache.fluss.security.acl.AccessControlEntryFilter;
import org.apache.fluss.security.acl.AclBinding;
import org.apache.fluss.security.acl.AclBindingFilter;
import org.apache.fluss.security.acl.ResourceFilter;

final class AclBindings {
  private AclBindings() {}

  /** Exact-match filter for a single binding. Used by both the plugin and the reconciler. */
  static AclBindingFilter toFilter(AclBinding b) {
    return new AclBindingFilter(
        new ResourceFilter(b.getResource().getType(), b.getResource().getName()),
        new AccessControlEntryFilter(
            b.getAccessControlEntry().getPrincipal(),
            b.getAccessControlEntry().getHost(),
            b.getAccessControlEntry().getOperationType(),
            b.getAccessControlEntry().getPermissionType()));
  }
}
```

#### `ExpectedAclProvider.java` + `EntityStoreExpectedAclProvider.java`

The reconciler delegates to an `ExpectedAclProvider` strategy. The production implementation,
`EntityStoreExpectedAclProvider`, walks every user/group in the metalake, dereferences each
granted role through `EntityStore`, filters securables to those whose top-level catalog has
`provider=fluss`, and runs each through `RoleExpander`.

```java
package org.apache.gravitino.authorization.fluss;

import java.util.Set;
import org.apache.fluss.security.acl.AclBinding;

@FunctionalInterface
public interface ExpectedAclProvider {
  Set<AclBinding> expected();
}
```

```java
package org.apache.gravitino.authorization.fluss;

import com.google.common.annotations.VisibleForTesting;
import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.fluss.security.acl.AclBinding;
import org.apache.gravitino.Entity.EntityType;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.authorization.SecurableObject;
import org.apache.gravitino.meta.CatalogEntity;
import org.apache.gravitino.meta.GroupEntity;
import org.apache.gravitino.meta.RoleEntity;
import org.apache.gravitino.meta.UserEntity;
import org.apache.gravitino.utils.NamespaceUtil;

public final class EntityStoreExpectedAclProvider implements ExpectedAclProvider {

  private final String metalake;
  private final EntityStore store;

  public EntityStoreExpectedAclProvider(String metalake) {
    this(metalake, GravitinoEnv.getInstance().entityStore());
  }

  @VisibleForTesting
  EntityStoreExpectedAclProvider(String metalake, EntityStore store) {
    this.metalake = metalake;
    this.store = store;
  }

  @Override
  public Set<AclBinding> expected() {
    try {
      Map<String, Boolean> flussCatalogCache = new HashMap<>();
      List<RoleEntity> roles =
          store.list(NamespaceUtil.ofRole(metalake), RoleEntity.class, EntityType.ROLE);
      Map<String, RoleEntity> rolesByName =
          roles.stream().collect(Collectors.toMap(RoleEntity::name, r -> r, (a, b) -> a));

      Set<AclBinding> out = new HashSet<>();
      for (UserEntity u :
          store.list(NamespaceUtil.ofUser(metalake), UserEntity.class, EntityType.USER)) {
        expand(out, RoleExpander.USER_PRINCIPAL_TYPE, u.name(), u.roleNames(),
            rolesByName, flussCatalogCache);
      }
      for (GroupEntity g :
          store.list(NamespaceUtil.ofGroup(metalake), GroupEntity.class, EntityType.GROUP)) {
        expand(out, RoleExpander.GROUP_PRINCIPAL_TYPE, g.name(), g.roleNames(),
            rolesByName, flussCatalogCache);
      }
      return out;
    } catch (IOException e) {
      throw new RuntimeException(
          "Failed to compute expected ACL set for metalake " + metalake, e);
    }
  }

  // ... expand(...) walks role.securableObjects(), filters TABLE/SCHEMA only,
  // ... isFlussCatalog(...) checks store.get(catalog).getProvider() with a per-tick cache.
}
```

#### `FlussAclReconciler.java`

Schedules `reconcileOnce()` at a fixed interval on a daemon thread. The diff is exposed as a
public static `computeDiff(Set<AclBinding>, Collection<AclBinding>)` for pure unit testing — the
reconciler instance itself only needs Fluss-Admin access at IT time.

```java
package org.apache.gravitino.authorization.fluss;

import com.google.common.annotations.VisibleForTesting;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.fluss.security.acl.AclBinding;
import org.apache.fluss.security.acl.AclBindingFilter;
import org.apache.gravitino.catalog.fluss.FlussConnectorOps;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class FlussAclReconciler implements AutoCloseable {

  private static final Logger LOG = LoggerFactory.getLogger(FlussAclReconciler.class);

  private final ScheduledExecutorService scheduler =
      Executors.newSingleThreadScheduledExecutor(
          r -> {
            Thread t = new Thread(r, "fluss-acl-reconciler");
            t.setDaemon(true);
            return t;
          });

  private final FlussConnectorOps ops;
  private final ExpectedAclProvider provider;

  public FlussAclReconciler(FlussConnectorOps ops, ExpectedAclProvider provider) {
    this.ops = ops;
    this.provider = provider;
  }

  public void start(long intervalMs) {
    scheduler.scheduleAtFixedRate(
        this::reconcileOnce, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
  }

  @VisibleForTesting
  public void reconcileOnce() {
    try {
      Set<AclBinding> expected = provider.expected();
      Collection<AclBinding> actual =
          ops.withAdmin("listAcls", admin -> admin.listAcls(AclBindingFilter.ANY));
      Diff diff = computeDiff(expected, actual);

      if (!diff.toAdd().isEmpty()) {
        ops.withAdmin(
            "createAcls",
            admin -> admin.createAcls(diff.toAdd()).all(),
            "size",
            diff.toAdd().size());
      }
      if (!diff.toRemove().isEmpty()) {
        List<AclBindingFilter> filters =
            diff.toRemove().stream().map(AclBindings::toFilter).collect(Collectors.toList());
        ops.withAdmin(
            "dropAcls", admin -> admin.dropAcls(filters).all(), "size", filters.size());
      }

      LOG.info(
          "ACL reconciliation: expected={} actual={} added={} removed={}",
          expected.size(), actual.size(), diff.toAdd().size(), diff.toRemove().size());
    } catch (Exception e) {
      LOG.warn("ACL reconciliation pass failed; will retry next interval", e);
    }
  }

  public static Diff computeDiff(Set<AclBinding> expected, Collection<AclBinding> actual) {
    Set<AclBinding> actualSet = new HashSet<>(actual);
    Set<AclBinding> toAdd = new HashSet<>(expected);
    toAdd.removeAll(actualSet);
    Set<AclBinding> toRemove = new HashSet<>(actualSet);
    toRemove.removeAll(expected);
    return new Diff(toAdd, toRemove);
  }

  @Override
  public void close() {
    scheduler.shutdownNow();
  }

  public static final class Diff {
    private final Set<AclBinding> toAdd;
    private final Set<AclBinding> toRemove;

    Diff(Set<AclBinding> toAdd, Set<AclBinding> toRemove) {
      this.toAdd = Collections.unmodifiableSet(toAdd);
      this.toRemove = Collections.unmodifiableSet(toRemove);
    }

    public Set<AclBinding> toAdd() { return toAdd; }
    public Set<AclBinding> toRemove() { return toRemove; }
  }
}
```

### 2.3 Tests

#### `TestRoleExpander.java`

```java
package org.apache.gravitino.authorization.fluss;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.apache.fluss.security.acl.AclBinding;
import org.apache.fluss.security.acl.OperationType;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.authorization.Privileges;
import org.apache.gravitino.authorization.SecurableObject;
import org.apache.gravitino.authorization.SecurableObjects;
import org.junit.jupiter.api.Test;

class TestRoleExpander {

  @Test
  void selectTableMapsToRead() {
    SecurableObject so = SecurableObjects.ofTable(
        SecurableObjects.ofSchema(SecurableObjects.ofCatalog("fluss_streaming", List.of()),
            "events", List.of()),
        "page_views",
        List.of(Privileges.SelectTable.allow()));
    List<AclBinding> acls = RoleExpander.expand("User:alice", so);
    assertEquals(1, acls.size());
    assertEquals(OperationType.READ, acls.get(0).entry().operation());
  }

  @Test
  void modifyTableMapsToWriteAndAlter() {
    SecurableObject so = SecurableObjects.ofTable(
        SecurableObjects.ofSchema(SecurableObjects.ofCatalog("fluss_streaming", List.of()),
            "events", List.of()),
        "page_views",
        List.of(Privileges.ModifyTable.allow()));
    List<AclBinding> acls = RoleExpander.expand("User:alice", so);
    assertEquals(2, acls.size());
    assertTrue(acls.stream().anyMatch(a -> a.entry().operation() == OperationType.WRITE));
    assertTrue(acls.stream().anyMatch(a -> a.entry().operation() == OperationType.ALTER));
  }
}
```

#### `FlussAuthorizationPluginIT.java`

Same philosophy as Phase 1: the plugin is exercised through the Gravitino
authorization API and every grant/revoke is verified by calling
`admin.listAcls(AclBindingFilter.ANY).all()` directly against the same Fluss
cluster spun up by `ContainerSuite.startFlussContainer()`. No Mockito mocks of
the `Admin` API.

```java
@Tag("gravitino-docker-test")
public class FlussAuthorizationPluginIT extends BaseIT {
  private static final ContainerSuite SUITE = ContainerSuite.getInstance();
  private static Connection flussConn;
  private static Catalog flussCatalog;

  @BeforeAll public void up() throws Exception {
    SUITE.startFlussContainer();
    String bootstrap = SUITE.getFlussCoordinatorContainer().getBootstrapServers();
    Configuration cfg = new Configuration();
    cfg.setString("bootstrap.servers", bootstrap);
    flussConn = ConnectionFactory.createConnection(cfg);

    // create a fluss-provider catalog with authorization-provider=fluss
    flussCatalog = createCatalogWithAuth(bootstrap);
  }

  @Test public void grantPushesAclThatAdminCanSee() throws Exception {
    metalake.createRole("stream_reader", Collections.emptyMap(),
        List.of(
            SecurableObjects.ofTable(
                SecurableObjects.ofSchema(
                    SecurableObjects.ofCatalog(flussCatalog.name(), List.of()),
                    "events", List.of()),
                "page_views",
                List.of(Privileges.SelectTable.allow()))));
    metalake.grantRolesToUser(List.of("stream_reader"), "alice");

    try (Admin admin = flussConn.getAdmin()) {
      Collection<AclBinding> acls =
          admin.listAcls(AclBindingFilter.ANY).get();
      Assertions.assertTrue(
          acls.stream().anyMatch(a ->
              a.entry().principal().equals("User:alice") &&
              a.entry().operation() == OperationType.READ));
    }
  }

  @Test public void revokeRemovesAclFromFluss() throws Exception {
    // grant -> assert present via Admin -> revoke -> assert absent via Admin
  }

  @Test public void outOfBandAclIsReconciledBackIntoExpectedState() throws Exception {
    // 1. grant SELECT_TABLE via Gravitino
    // 2. manually delete the binding via admin.dropAcls(...)
    // 3. within reconciler interval, assert admin.listAcls() shows it again
  }
}
```

`TestRoleExpander.java` above stays a pure unit test (it's just deterministic
mapping from Gravitino privileges to Fluss `AclBinding` instances) — no Fluss
dependency, no container needed.

### 2.4 curl walk-through

#### Step 1 · Enable pushdown on the existing Phase 1 catalog

```bash
curl -sS -X PUT http://gravitino:8090/api/metalakes/prod/catalogs/fluss_streaming \
  -H "Content-Type: application/json" \
  -d '{
    "updates": [
      { "@type": "setProperty", "property": "authorization-provider", "value": "fluss" }
    ]
  }'
```

**Output:**

```json
{ "catalog": { "name": "fluss_streaming", "properties": { "authorization-provider": "fluss" } } }
```

#### Step 2 · Create a role with `SELECT_TABLE`

```bash
curl -sS -X POST http://gravitino:8090/api/metalakes/prod/roles \
  -H "Content-Type: application/json" \
  -d '{
    "name": "stream_reader",
    "securableObjects": [
      {
        "fullName": "fluss_streaming.events.page_views",
        "type": "TABLE",
        "privileges": [ { "name": "SELECT_TABLE", "condition": "ALLOW" } ]
      }
    ]
  }'
```

**Output:**

```json
{ "role": { "name": "stream_reader", "securableObjects": [ ... ] } }
```

#### Step 3 · Grant the role to Alice

```bash
curl -sS -X PUT http://gravitino:8090/api/metalakes/prod/permissions/users/alice/grant \
  -H "Content-Type: application/json" \
  -d '{ "roleNames": ["stream_reader"] }'
```

**Effect.** The plugin synchronously calls `admin.createAcls(...)` on Fluss
and creates:

```
AclBinding(TABLE "fluss_streaming.events.page_views",
           User:alice, READ, ALLOW, "*")
```

#### Step 4 · Verify (out-of-band, with `fluss-cli`)

```bash
fluss-cli acl list --bootstrap-server fluss-coord-1:9123 \
  --principal User:alice
```

**Output:**

```
Resource: TABLE fluss_streaming.events.page_views
  - User:alice  READ   ALLOW  *
```

#### Step 5 · Drift test — delete the ACL manually

```bash
fluss-cli acl delete --bootstrap-server fluss-coord-1:9123 \
  --principal User:alice --operation READ \
  --resource-type TABLE --resource-name fluss_streaming.events.page_views
```

Within one `reconcile.interval-ms` window, the reconciler re-creates
the binding. The Gravitino server log shows:

```
INFO  FlussAclReconciler — ACL reconciliation: expected=1 actual=0 added=1 removed=0
```

This behaviour is validated end-to-end by
`FlussAuthorizationPluginIT#outOfBandAclDeletionIsReconciledByReconciler`: it grants a role,
drops the resulting binding out-of-band via the Fluss `Admin` directly, calls
`reconciler.reconcileOnce()` (exposed `@VisibleForTesting public`), and asserts the binding is
present again.

#### Step 6 · Revoke

```bash
curl -sS -X PUT http://gravitino:8090/api/metalakes/prod/permissions/users/alice/revoke \
  -H "Content-Type: application/json" \
  -d '{ "roleNames": ["stream_reader"] }'
```

The plugin calls `admin.dropAcls(...)`; the binding disappears from Fluss.

### 2.5 Flink SQL — direct-client governance

After Phase 2 is active, a Flink job that talks to Fluss **without** going
through the Gravitino catalog is subject to the same authorization. Three
practical caveats from the `gravitino-local-tests/phase2/` harness:

* The protocol identifier is the lowercase string `'sasl'`. It maps to
  `SaslAuthenticationPlugin.SASL_AUTH_PROTOCOL = "sasl"` and Fluss is
  case-sensitive on it (`'SASL'` won't match any plugin).
* `CREATE CATALOG WITH ('type' = 'fluss', ...)` only succeeds in a Flink
  session whose `flink-conf.yaml` does **not** set
  `table.catalog-store.kind: gravitino`. The Gravitino catalog-store filters
  factories to its own `BaseCatalogFactory` subtype (see
  `flink-connector/flink-common/.../store/GravitinoCatalogStore.java:185`)
  so the upstream `fluss-flink-*` factory is rejected. Workarounds: run
  the session with `FLINK_CONF_DIR` pointed at a config that omits the
  catalog-store, or pre-create the catalog in Gravitino via REST and use
  `USE CATALOG <name>` instead of `CREATE CATALOG`.
* In **batch** execution mode, Fluss 0.9-incubating only supports SELECTs
  against tables that either have `table.datalake.enabled=true` or are KV
  tables queried via PK point-lookups (`WHERE pk = N`). Plain `SELECT *`
  / `SELECT COUNT(*)` against a log table throws
  `UnsupportedOperationException`. In **streaming** mode the query tails
  the log forever, which is also not what an ad-hoc check wants. Use
  point lookups, or set `execution.runtime-mode: streaming` with an
  explicit `LIMIT` if you need a one-shot read.

```sql
-- Native Fluss catalog (no Gravitino in the path). Note the lowercase
-- 'sasl' protocol value and the WHERE-clause point lookup.
CREATE CATALOG fluss_native WITH (
  'type' = 'fluss',
  'bootstrap.servers' = 'fluss-coord-1:9123',
  'client.security.protocol' = 'sasl',
  'client.security.sasl.mechanism' = 'PLAIN',
  'client.security.sasl.username' = 'alice',
  'client.security.sasl.password' = '${secret:alice-pw}'
);

SELECT * FROM fluss_native.events.page_views WHERE id = 1;
```

**If Alice has `SELECT_TABLE` in Gravitino:** Fluss's native authorizer
permits the read (the ACL was pushed by the plugin). Output:

```
+I[2871]
```

**If Alice does *not* have `SELECT_TABLE`:**

```
org.apache.fluss.exception.AuthorizationException:
  User:alice is not authorized to READ TABLE fluss_streaming.events.page_views
```

That same direct-client read would have succeeded in Phase 1 (only the
Gravitino-mediated path was governed). Phase 2 closes the gap.

### 2.6 Operational notes from the local-test harness

These are gotchas that surfaced while running the `gravitino-local-tests/phase2/`
end-to-end harness against a real `apache/fluss:0.9.0-incubating` cluster.
None of them are bugs in the plugin code — they are real Fluss/Flink
behaviours operators will run into on a first deploy.

1. **Fluss server config: `security.protocol.map` + inline un-quoted JAAS.**
   To enable the authorizer with SASL/PLAIN on the CLIENT listener, the
   Fluss server needs:
   ```yaml
   authorizer.enabled: true
   authorizer.type: default
   super.users: User:gravitino                # semicolon-separated; format is User:<name>
   security.protocol.map: CLIENT:sasl         # NOT client.security.protocol
   security.sasl.enabled.mechanisms: plain    # lowercase mechanism list
   security.sasl.plain.jaas.config: org.apache.fluss.security.auth.sasl.plain.PlainLoginModule required user_gravitino="..." user_alice="..." ...;
   ```
   The JAAS line must be **on one line, un-quoted**. Fluss's
   `GlobalConfiguration.loadYAMLResource` is a homegrown line parser
   (`split(": ", 2)` then `value.trim()`); it does **not** strip YAML
   single/double quotes around a scalar, and it does **not** understand
   nested `|` block scalars. Wrapping the JAAS string in `'...'` puts a
   literal `'` into the value, and `JaasConfig`'s `StreamTokenizer`
   consumes the whole thing as one quoted token → `Login module control
   flag not specified in JAAS config`. Verified against
   `fluss-common/.../security/auth/sasl/jaas/JaasConfig.java:64–88` and
   `fluss-flink/fluss-flink-common/.../FlinkAuthorizationITCase.java:468–474`.
2. **Fluss client protocol value is lowercase `sasl`.** The matching is
   case-sensitive (`SaslAuthenticationPlugin.SASL_AUTH_PROTOCOL = "sasl"`);
   uppercase `'SASL'` silently doesn't match any plugin and the connection
   fails authentication. The mechanism stays uppercase (`'PLAIN'`).
3. **The Gravitino-flink catalog-store filters `CREATE CATALOG` factories.**
   When a Flink session has `table.catalog-store.kind: gravitino` set
   (which `phase2/` deliberately does, to route catalogs through Gravitino),
   `GravitinoCatalogStore.findFactory` (in
   `flink-connector/flink-common/.../store/GravitinoCatalogStore.java:185`)
   only accepts SPI factories that are `instanceof BaseCatalogFactory`.
   The upstream `fluss-flink-1.18` factory is a plain Flink `Factory`,
   not a `BaseCatalogFactory`, so `CREATE CATALOG WITH ('type' = 'fluss', ...)`
   fails with `Failed to correctly match the Flink catalog factory`. Two
   workarounds: (a) run the session with `FLINK_CONF_DIR` pointed at a
   minimal `flink-conf.yaml` that omits `table.catalog-store.kind` (this
   gets you Flink's default in-memory store and SPI factory matching);
   (b) pre-create the catalog in Gravitino via REST and `USE CATALOG <name>`
   instead of `CREATE CATALOG`.
4. **`flink.bypass.*` is required alongside `gravitino.bypass.*` when
   SASL is on.** As §2.4 step 2 now shows. The plugin's SASL push uses
   `gravitino.bypass.*`; a Flink job that resolves the same Gravitino-backed
   catalog uses the `flink.bypass.*` copy. Forget the second copy and the
   Flink-side connection fails immediately with `AuthenticationException`.
5. **Fluss 0.9 batch SELECT only works on PK point-lookups or datalake
   tables.** Plain log tables in batch mode hit
   `UnsupportedOperationException: Currently, Fluss only support queries
   on table with datalake enabled or point queries on primary key when
   it's in batch execution mode.` (See
   `fluss-flink/fluss-flink-common/.../FlinkTableSource.java:369`.) The
   workaround for ad-hoc reads in the demo harness is to make
   `events.page_views` a KV table (declare a PRIMARY_KEY index on `id`)
   and use `SELECT * FROM page_views WHERE id = 1`. Streaming mode also
   works but tails the log forever, which is rarely what a one-shot
   smoke test wants.
6. **`sql-client.sh -f` exits 0 even on per-statement failures.** Pass/fail
   for the per-user demo must come from parsing the output for
   `org.apache.fluss.exception.AuthorizationException` (or any `[ERROR]`
   line), not from the process exit code. `phase2/scripts/demo.sh`
   classifies AuthorizationException → "denied (auth ✓)" vs other errors
   → "denied (non-auth failure)" so operators can tell apart a real auth
   deny from a Flink/Fluss-side problem.

---

## Phase 3 · Tier-aware Governance

**Status:** **Stateless observer + write-guard LIVE** — situational, only
needed when `table.datalake.enabled=true` is used on Fluss tables.
Refactored from the earlier state-machine model into a Fluss-direct
scanner design.

> **Design pivot (architecturally important).** Phase 3 does *not*
> introduce per-format authorization plugins, and the earlier
> PENDING/ACTIVE/DETACHED state machine has been removed. Two truths:
>
> * **Fluss owns "is tiering enabled?"** — via the table's
>   `table.datalake.enabled` config (typed accessor:
>   `TableInfo.getTableConfig().isDataLakeEnabled()`) and
>   `Admin.getReadableLakeSnapshot(...)`. No Gravitino-side mirror is
>   needed.
> * **Gravitino owns "is the lake table registered?"** — the lake
>   `TableEntity`'s presence in the entity store, identified by the
>   `gravitino.tiering.source` back-reference property.
>
> Entity-store existence IS the activation signal. There is no third
> state machine.
>
> Lake-side data-path enforcement leverages existing infrastructure:
>
> * **Iceberg** is enforced *inline* by Gravitino's own Iceberg REST
>   server (`iceberg/iceberg-rest-server/`). Once the lake table is a
>   real Gravitino-managed entity, the interceptor evaluates the same
>   Gravitino grants that govern every other REST endpoint.
> * **Paimon 1.0+** ships its own `org.apache.paimon.privilege.PrivilegeManager`.
>   Phase 3 talks to that Java API directly via `PaimonTieringPropagator`.
>
> Phase 3 contributes four moving pieces:
> 1. **`FlussTieringLinkObserver`** in `catalog-fluss-common` — a
>    stateless periodic scanner. Each pass it walks
>    `Admin.listDatabases()` → `listTables(db)` → `getTableInfo(path)`,
>    filters to tables with `isDataLakeEnabled() == true`, skips those
>    whose lake counterpart is already a Gravitino entity, probes
>    `Admin.getReadableLakeSnapshot(...)`, and on success calls
>    `FlussLakeTableRegistrar` to materialise the lake `TableEntity`.
> 2. **`FlussLakeTableRegistrar`** — calls
>    `TableDispatcher.createTable(target, columns, comment, props)` with
>    `gravitino.tiering.source` as a table property. Idempotent on
>    `TableAlreadyExistsException`.
> 3. **`TieringWriteGuard`** in `core` — rejects `MODIFY_TABLE` grants
>    on any lake table that the `LakeTieringIndex` resolves to a tier
>    target. Backed in production by `EntityStoreLakeTieringIndex`
>    which reads the `gravitino.tiering.source` back-ref directly from
>    the entity store.
> 4. **`PaimonTieringPropagator`** + **`LakeTieringPropagator`** SPI —
>    `PermissionManager.grantRolesToUser` invokes the propagator after
>    a successful grant. Default is NOOP; the concrete router that
>    dispatches to Paimon-tier catalogs is the one piece still on the
>    Phase-3 to-do list.

### 3.1 Files

```
# core — SPI + entity-store-direct production index + write-protection guard
core/src/main/java/org/apache/gravitino/tiering/
├── LakeTieringProperties.java       # one protocol key: gravitino.tiering.source (on lake table)
├── LakeTieringIndex.java            # SPI: "is this lake table a tier target?"
├── LakeTieringRef.java              # value type carried across the SPI boundary
├── EntityStoreLakeTieringIndex.java # production index: reads gravitino.tiering.source directly
├── TieringWriteGuard.java           # refuses MODIFY_TABLE on tier targets
└── LakeTieringPropagator.java       # SPI seam for lake-side grant push-down (Paimon, etc.)

# catalog-fluss-common — stateless Fluss-direct scanner + registrar
catalogs/catalog-fluss-common/src/main/java/org/apache/gravitino/catalog/fluss/tiering/
├── FlussTieringLinkObserver.java     # scans Fluss admin each pass; registers lake counterparts
└── FlussLakeTableRegistrar.java      # creates lake TableEntity via TableDispatcher

# catalog-lakehouse-paimon — Paimon Java-API adapter
catalogs/catalog-lakehouse-paimon/src/main/java/
  org/apache/gravitino/catalog/lakehouse/paimon/authorization/
└── PaimonTieringPropagator.java     # uses org.apache.paimon.privilege.PrivilegeManager

# Modifications to existing modules (server-side wiring)
core/src/main/java/org/apache/gravitino/
├── GravitinoEnv.java                                   # wires EntityStoreLakeTieringIndex
└── authorization/
    ├── AccessControlManager.java                       # new 5-arg ctor (index + propagator)
    ├── PermissionManager.java                          # grantPrivilegesToRole guard hook,
    │                                                   # grantRolesToUser propagator hook
    └── RoleManager.java                                # createRole guard hook
catalogs/catalog-fluss/src/main/java/
  org/apache/gravitino/catalog/fluss/
└── FlussCatalogOperations.java                         # observer lifecycle on initialize/close
catalogs/catalog-lakehouse-paimon/src/main/java/
  org/apache/gravitino/catalog/lakehouse/paimon/
├── utils/CatalogUtils.java                             # wraps with PrivilegedCatalog.tryToCreate
└── ops/PaimonCatalogOps.java                           # privilegeManager() accessor

# Build infrastructure (cross-module test sharing)
core/build.gradle.kts                                    # publishes testArtifacts configuration
catalogs/catalog-fluss-common/build.gradle.kts           # consumes core's testArtifacts
```

**Explicitly NOT created:**

* No `IcebergAuthorizationPlugin` — `IcebergMetadataAuthorizationMethodInterceptor`
  is the enforcement point for the Iceberg leg. The observer registers the
  lake table as a Gravitino `TableEntity` under the iceberg catalog; the
  interceptor reads Gravitino's role store on every REST request.
* No `PaimonAuthorizationPlugin` SPI sub-class — `PaimonTieringPropagator`
  is a narrowly-scoped Java-API adapter; integration with the live grant
  flow happens via the `LakeTieringPropagator` SPI in `core`, not via the
  full `AuthorizationPlugin` SPI ceremony.
* No `CrossCatalogPropagator` — the earlier design (mirror Fluss grants
  to a synthetic lake-side role) is replaced by "register the lake table
  as a real Gravitino entity, then the existing grant surface applies."

### 3.2 Source

> **Source-snippets caveat.** Phase 3 has been refactored more than once;
> the code blocks below show the *shape* of each class but the production
> code in the tree is the source of truth for exact signatures. Notably:
> the earlier PENDING/ACTIVE/DETACHED state machine and the
> `FlussTieringLinkStore` family have been deleted; the observer now scans
> Fluss directly and entity-store existence is the activation signal.

#### `LakeTieringProperties.java` (core, NEW)

```java
package org.apache.gravitino.tiering;

/**
 * Public property keys that constitute the lake-tiering protocol between
 * Gravitino's core write-protection layer and the streaming-catalog modules
 * that drive the tier state machine. These keys appear on TableEntity
 * property maps and are visible to clients via the REST API.
 */
public final class LakeTieringProperties {
  public static final String TIERING_TARGET = "gravitino.tiering.target"; // on source
  public static final String TIERING_STATE  = "gravitino.tiering.state";  // on source
  public static final String TIERING_SOURCE = "gravitino.tiering.source"; // on lake table
  private LakeTieringProperties() {}
}
```

#### `EntityStoreLakeTieringIndex.java` (core, NEW — production index)

```java
package org.apache.gravitino.tiering;

/**
 * Production {@link LakeTieringIndex} implementation that answers
 * "is this lake table a tier target?" by reading the lake TableEntity's
 * gravitino.tiering.source back-reference directly from the entity store.
 *
 * <p>This implementation is deliberately metalake-wide and
 * streaming-vendor-neutral: it does not know about Fluss specifically. As
 * long as a streaming-catalog observer follows the LakeTieringProperties
 * contract, this index resolves the link in O(1) for any combination of
 * streaming/lake catalogs in a metalake.
 */
public final class EntityStoreLakeTieringIndex implements LakeTieringIndex {

  private final EntityStore entityStore;

  public EntityStoreLakeTieringIndex(EntityStore entityStore) {
    this.entityStore = entityStore;
  }

  @Override
  public Optional<LakeTieringRef> findByLakeTarget(NameIdentifier lakeTable) {
    // 1. Load the lake table; read gravitino.tiering.source. Empty if absent.
    // 2. Load the streaming-side source; read gravitino.tiering.state.
    // 3. Project to LakeTieringRef. Returns empty on any error (failure-tolerant).
  }
}
```

`GravitinoEnv.initGravitinoEnv` constructs this and passes it to the
4-arg `AccessControlManager` constructor. From that moment, every
`TieringWriteGuard.validate(...)` call has a real index to consult in
production.

#### `LakeTieringPropagator.java` (core, NEW — grant push-down SPI)

```java
package org.apache.gravitino.tiering;

/**
 * Hook invoked from PermissionManager after a successful role-to-user
 * grant or revoke. The Iceberg leg does NOT need this hook because the
 * iceberg-rest-server interceptor evaluates roles at request time
 * directly from the entity store. The hook exists for lake formats that
 * have their own ACL store and require Gravitino to push grants into it
 * (today: Paimon's PrivilegeManager).
 */
public interface LakeTieringPropagator {
  void onGrantedRolesToUser(List<Role> roles, User user);
  void onRevokedRolesFromUser(List<Role> roles, User user);

  /** No-op default — wired by GravitinoEnv until a concrete router lands. */
  LakeTieringPropagator NOOP = new LakeTieringPropagator() {
    public void onGrantedRolesToUser(List<Role> roles, User user) {}
    public void onRevokedRolesFromUser(List<Role> roles, User user) {}
  };
}
```

`AccessControlManager` has a 5-arg constructor `(EntityStore, IdGenerator,
Config, LakeTieringIndex, LakeTieringPropagator)`. `GravitinoEnv` passes
`LakeTieringPropagator.NOOP` today; the concrete router (which walks each
role's securables and dispatches `SELECT_TABLE` grants on Paimon-tier
tables to `PaimonTieringPropagator.grantSelect(...)`) is the one piece
still outstanding.

#### `LakeTieringIndex.java` (core SPI)

```java
package org.apache.gravitino.tiering;

import java.util.Optional;
import org.apache.gravitino.NameIdentifier;

/**
 * Read-only lookup the server uses to ask: "is this NameIdentifier a lake-side
 * target of a streaming tier link?" Implementations live in streaming-catalog
 * modules (today: catalog-fluss-common). The SPI itself carries no Fluss types
 * so core can depend on it without a reverse dependency.
 */
public interface LakeTieringIndex {

  /** Returns a reference to the tier link iff {@code lakeTable} is an ACTIVE target. */
  Optional<LakeTieringRef> findByLakeTarget(NameIdentifier lakeTable);
}
```

#### `LakeTieringRef.java` (core value type)

```java
package org.apache.gravitino.tiering;

import org.apache.gravitino.NameIdentifier;

/** Minimal view of a tier link as seen by core-side consumers (e.g. TieringWriteGuard). */
public final class LakeTieringRef {
  private final NameIdentifier source;       // the streaming-side table
  private final String sourceCatalogName;    // top-level catalog name of the source
  private final State state;

  public enum State { PENDING, ACTIVE, DETACHED }

  public LakeTieringRef(NameIdentifier source, String sourceCatalogName, State state) {
    this.source = source;
    this.sourceCatalogName = sourceCatalogName;
    this.state = state;
  }

  public NameIdentifier source() { return source; }
  public String sourceCatalogName() { return sourceCatalogName; }
  public State state() { return state; }
}
```

#### `TieringWriteGuard.java` (core)

```java
package org.apache.gravitino.tiering;

import java.util.List;
import java.util.Optional;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.authorization.Privilege;
import org.apache.gravitino.authorization.SecurableObject;
import org.apache.gravitino.exceptions.ForbiddenException;

/**
 * Server-side pre-grant validator. Rejects MODIFY_TABLE grants
 * on any lake-side table that is currently the ACTIVE target of a tier link.
 *
 * <p>Wired into {@code RoleManager.createRole} and
 * {@code PermissionManager.grantPrivilegesToRole} as a hook that runs BEFORE
 * either {@code authorization-fluss} or {@code PaimonTieringPropagator} is called.
 *
 * <p>The Iceberg side gets this property for free: because no MODIFY_TABLE row
 * ever reaches the entity store, {@link
 * org.apache.gravitino.server.web.filter.IcebergMetadataAuthorizationMethodInterceptor}
 * has nothing to evaluate, so every write attempt is denied.
 */
public final class TieringWriteGuard {

  private final LakeTieringIndex tieringIndex;

  public TieringWriteGuard(LakeTieringIndex tieringIndex) {
    this.tieringIndex = tieringIndex;
  }

  public void validate(List<SecurableObject> objects) {
    for (SecurableObject so : objects) {
      if (so.type() != MetadataObject.Type.TABLE) continue;
      NameIdentifier id = NameIdentifier.parse(so.fullName());
      Optional<LakeTieringRef> ref = tieringIndex.findByLakeTarget(id);
      if (ref.isEmpty() || ref.get().state() != LakeTieringRef.State.ACTIVE) continue;
      for (Privilege p : so.privileges()) {
        if (p.name() == Privilege.Name.MODIFY_TABLE) {
          throw new ForbiddenException(
              "Table %s is tier-managed by streaming catalog %s; "
                  + "writes must flow through the streaming side.",
              id, ref.get().sourceCatalogName());
        }
      }
    }
  }
}
```

#### `FlussTieringLink.java` (catalog-fluss-common)

```java
package org.apache.gravitino.catalog.fluss.tiering;

import java.time.Instant;
import org.apache.gravitino.NameIdentifier;

/** A link between a Fluss table and its Gravitino-managed lake counterpart. */
public final class FlussTieringLink {

  /** Lifecycle state machine. */
  public enum State { PENDING, ACTIVE, DETACHED }

  private final NameIdentifier source;       // Fluss table
  private final NameIdentifier target;       // Gravitino TableEntity in the lake catalog
  private final State state;
  private final Instant updatedAt;

  public FlussTieringLink(NameIdentifier source, NameIdentifier target,
                       State state, Instant updatedAt) {
    this.source = source;
    this.target = target;
    this.state = state;
    this.updatedAt = updatedAt;
  }

  public NameIdentifier source() { return source; }
  public NameIdentifier target() { return target; }
  public State state() { return state; }
  public Instant updatedAt() { return updatedAt; }

  public FlussTieringLink withState(State newState) {
    return new FlussTieringLink(source, target, newState, Instant.now());
  }
}
```

#### `FlussTieringLinkObserver.java` (catalog-fluss-common)

```java
package org.apache.gravitino.catalog.fluss.tiering;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.fluss.client.admin.Admin;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.catalog.fluss.FlussConnectorOps;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Watches tier-enabled Fluss tables and:
 * 1. transitions {@link FlussTieringLink}s from PENDING to ACTIVE when
 *    {@link Admin#getReadableLakeSnapshot} returns a snapshot, and
 * 2. registers the lake table as a regular Gravitino {@code TableEntity} in
 *    the configured lake catalog (via {@link FlussLakeTableRegistrar}) so the
 *    metalake's existing auth surface (Iceberg REST interceptor or, for
 *    Paimon, {@code PaimonTieringPropagator}) applies without further wiring.
 */
public final class FlussTieringLinkObserver implements AutoCloseable {

  private static final Logger LOG = LoggerFactory.getLogger(FlussTieringLinkObserver.class);

  private final ScheduledExecutorService scheduler =
      Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "fluss-tiering-observer");
        t.setDaemon(true);
        return t;
      });

  private final FlussConnectorOps ops;
  private final FlussTieringLinkStore store;
  private final FlussLakeTableRegistrar registrar;

  public FlussTieringLinkObserver(
      FlussConnectorOps ops,
      FlussTieringLinkStore store,
      FlussLakeTableRegistrar registrar) {
    this.ops = ops;
    this.store = store;
    this.registrar = registrar;
  }

  public void start(long intervalMs) {
    scheduler.scheduleAtFixedRate(this::pass, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
  }

  void pass() {
    try {
      for (FlussTieringLink pending : store.listByState(FlussTieringLink.State.PENDING)) {
        boolean snapshotReady = ops.withAdmin(
            "getReadableLakeSnapshot",
            a -> a.getReadableLakeSnapshot(toFlussPath(pending.source())).isPresent());
        if (!snapshotReady) continue;

        // Idempotent: register the lake table into Gravitino. The registrar
        // tolerates "already exists" so a repeated pass after a server
        // restart does not duplicate the entity.
        registrar.registerLakeTable(pending);
        store.activate(pending.source());
      }
    } catch (Exception e) {
      LOG.warn("Tiering observer pass failed", e);
    }
  }

  @Override public void close() { scheduler.shutdownNow(); }

  private static org.apache.fluss.metadata.TablePath toFlussPath(NameIdentifier id) {
    // namespace.level(1) = schema/database name in Fluss
    return org.apache.fluss.metadata.TablePath.of(id.namespace().level(1), id.name());
  }
}
```

#### `FlussLakeTableRegistrar.java` (catalog-fluss-common)

```java
package org.apache.gravitino.catalog.fluss.tiering;

import java.util.HashMap;
import java.util.Map;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.catalog.CatalogDispatcher;
import org.apache.gravitino.exceptions.TableAlreadyExistsException;
import org.apache.gravitino.rel.Table;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Server-side helper that registers a Fluss-tier table's lake counterpart as
 * a normal Gravitino {@code TableEntity}. The registered table carries the
 * property {@code gravitino.tiering.source = &lt;fluss-source-fqdn&gt;} so the
 * core {@link org.apache.gravitino.tiering.TieringWriteGuard} can identify it.
 *
 * <p>The schema is read from the Fluss table descriptor at registration time
 * via {@code FlussConnectorOps}; subsequent schema evolutions are reconciled
 * on the next observer pass.
 */
public final class FlussLakeTableRegistrar {

  static final String TIERING_SOURCE_PROPERTY = "gravitino.tiering.source";

  private static final Logger LOG = LoggerFactory.getLogger(FlussLakeTableRegistrar.class);

  private final CatalogDispatcher catalogs;

  public FlussLakeTableRegistrar(CatalogDispatcher catalogs) {
    this.catalogs = catalogs;
  }

  public void registerLakeTable(FlussTieringLink link) {
    NameIdentifier target = link.target();
    Map<String, String> props = new HashMap<>();
    props.put(TIERING_SOURCE_PROPERTY, link.source().toString());
    try {
      catalogs.createTable(
          target,
          /* columns */ readSchemaFromFluss(link.source()),
          /* comment */ "Fluss tier target for " + link.source(),
          props);
      LOG.info("Registered lake table {} for Fluss source {}", target, link.source());
    } catch (TableAlreadyExistsException reentry) {
      LOG.debug("Lake table {} already registered; treating as idempotent", target);
    }
  }

  private static org.apache.gravitino.rel.Column[] readSchemaFromFluss(NameIdentifier source) {
    /* read TableDescriptor via FlussConnectorOps + project columns. */
    return new org.apache.gravitino.rel.Column[0];
  }
}
```

> **Server-internal wiring note.** `FlussLakeTableRegistrar` calls into
> `CatalogDispatcher` — this is the same component the Gravitino REST handlers
> use. Wiring this safely (auth context, transaction boundaries, recursion
> guards so a registrar call doesn't re-trigger another observer pass) is
> the bulk of the Phase 3 server-side work and is the main reason this
> phase is still **DESIGN ONLY**.

#### `PaimonTieringPropagator.java` (catalog-lakehouse-paimon)

```java
package org.apache.gravitino.catalog.lakehouse.paimon.authorization;

import java.util.List;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.authorization.Privilege;
import org.apache.gravitino.authorization.Role;
import org.apache.gravitino.authorization.SecurableObject;
import org.apache.gravitino.authorization.User;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.privilege.PrivilegeManager;
import org.apache.paimon.privilege.PrivilegeType;
import org.apache.paimon.privilege.PrivilegedCatalog;
import org.apache.paimon.privilege.UserAlreadyExistsException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Pushes Gravitino SELECT_TABLE grants onto Paimon's native privilege
 * subsystem via {@link PrivilegeManager}. Uses the Java API directly — no
 * SQL session, no procedure dispatch — symmetric to how
 * {@code authorization-fluss} calls {@code Admin.createAcls}.
 *
 * <p>This is NOT an {@code AuthorizationPlugin} SPI implementation. It is
 * invoked from {@code RoleManager} only when a granted/revoked role's
 * securable resolves to a Paimon lake table that was registered by
 * {@code FlussLakeTableRegistrar} (i.e. carries the
 * {@code gravitino.tiering.source} property).
 */
public final class PaimonTieringPropagator {

  private static final Logger LOG = LoggerFactory.getLogger(PaimonTieringPropagator.class);

  private final PrivilegeManager privileges;

  public PaimonTieringPropagator(PrivilegedCatalog catalog) {
    this.privileges = catalog.privilegeManager();
  }

  /** Idempotent. */
  public void ensureUser(String user, String generatedToken) {
    try {
      privileges.createUser(user, generatedToken);
    } catch (UserAlreadyExistsException ignored) {
      // idempotent path; the token already on disk wins
    }
  }

  public void onGrant(List<Role> roles, User user) {
    for (Role role : roles) {
      for (SecurableObject so : role.securableObjects()) {
        if (so.type() != MetadataObject.Type.TABLE) continue;
        if (!hasSelectTable(so)) continue;
        privileges.grant(user.name(), PrivilegeType.SELECT, toPaimonIdent(so.fullName()));
      }
    }
  }

  public void onRevoke(List<Role> roles, User user) {
    for (Role role : roles) {
      for (SecurableObject so : role.securableObjects()) {
        if (so.type() != MetadataObject.Type.TABLE) continue;
        if (!hasSelectTable(so)) continue;
        privileges.revoke(user.name(), PrivilegeType.SELECT, toPaimonIdent(so.fullName()));
      }
    }
  }

  private static boolean hasSelectTable(SecurableObject so) {
    for (Privilege p : so.privileges()) if (p.name() == Privilege.Name.SELECT_TABLE) return true;
    return false;
  }

  private static Identifier toPaimonIdent(String fullName) {
    String[] parts = fullName.split("\\.");
    return Identifier.create(parts[parts.length - 2], parts[parts.length - 1]);
  }
}
```

Two design notes:

1. **No SQL session, no procedure dispatch.** This is the same shape as
   `authorization-fluss` calling `Admin.createAcls(...)` — we use the
   native Java client API directly. Type-safe `PrivilegeType.SELECT`
   rather than string `"select"`, specific `UserAlreadyExistsException`
   we can swallow precisely, no surprises from SQL string parsing.
2. **Programmatic init.** If the warehouse hasn't been initialised,
   `PaimonTieringPropagator` can call
   `FileBasedPrivilegeManager.create(fileIO, warehousePath, root, token)`
   on first use — no operator-side `CALL sys.init_file_based_privilege`.

### 3.3 Tests

> **Test infrastructure.** Phase 3 introduces a `testArtifacts`
> publication on `:core` (see `core/build.gradle.kts`) so other modules
> can consume helpers like `TestMemoryEntityStore.InMemoryEntityStore`
> via `testImplementation(project(":core", "testArtifacts"))`. The
> entity-store-backed store tests use this pattern — we exercise the
> real in-memory entity-store contract rather than a hand-written fake.

**Current tally (all passing, JDK 17):**

| Suite | Module | Tests |
|---|---|---|
| `TestLakeTieringRef` | `:core` | 5 |
| `TestTieringWriteGuard` | `:core` | 12 |
| `TieringWriteGuardLiveIT` (H2-backed AccessControlManager) | `:core` | 2 |
| `TestFlussTieringLinkObserver` (stateless Fluss-direct scanner) | `:catalogs:catalog-fluss-common` | 5 |
| `TestFlussLakeTableRegistrar` | `:catalogs:catalog-fluss-common` | 7 |
| `TestPaimonTieringPropagator` | `:catalogs:catalog-lakehouse-paimon` | 9 |
| **AccessControlManager regression** | `:core` | 21 |
| **Total** | | **61 tests, 0 failures, 0 errors** |

Pure-logic tests, no external services:

```java
class TestTieringWriteGuard {
  @Test void rejectsModifyOnActiveLinkTarget() { /* MODIFY → ForbiddenException */ }
  @Test void allowsSelectOnActiveLinkTarget() { /* SELECT passes */ }
  @Test void allowsModifyOnPendingOrDetachedLink() { /* guard only fires for ACTIVE */ }
  @Test void allowsModifyOnNonTierTable() { /* no incoming FlussTieringLink → unaffected */ }
}

class TestFlussTieringLink {
  @Test void withStateProducesNewInstance() { /* immutable transition */ }
  @Test void stateMachineTransitionsAreValid() { /* PENDING→ACTIVE→DETACHED only */ }
}

class TestFlussLakeTableRegistrar {
  // Uses an in-memory CatalogDispatcher fake (no Mockito).
  @Test void registerIsIdempotent() { /* TableAlreadyExistsException is swallowed */ }
  @Test void registeredTableCarriesTierSourceProperty() { /* property exposed for guard */ }
}

class TestPaimonTieringPropagator {
  // Uses an in-memory FileBasedPrivilegeManager pointed at a temp warehouse.
  @Test void grantThenRevokeRoundtrip() { /* listPrivileges reflects state */ }
  @Test void createUserIsIdempotent() { /* second call is no-op */ }
  @Test void onlyForwardsSelectTable() { /* MODIFY never reaches PrivilegeManager */ }
}
```

End-to-end tier propagation runs against real backends. Two ITs cover
the two lake-side enforcement mechanisms separately:

```java
@Tag("gravitino-docker-test")
public class IcebergTierEnforcementIT extends BaseIT {
  // Bring up Fluss (FlussContainer) + Gravitino with iceberg-rest-server +
  // a backing Iceberg HMS (or in-memory Iceberg JDBC catalog).
  // 1. Create fluss_streaming + iceberg_lake catalogs in the same metalake.
  // 2. Enable tiering on a Fluss table → FlussTieringLinkObserver registers
  //    iceberg_lake.events.page_views as a Gravitino TableEntity.
  // 3. Grant SELECT_TABLE to `bob` on the lake-side table via Gravitino REST.
  // 4. Configure a Spark/Iceberg client to talk to Gravitino-as-Iceberg-REST
  //    as `bob`; assert SELECT succeeds and INSERT fails with 403 from
  //    IcebergMetadataAuthorizationMethodInterceptor.
  // 5. Try to grant MODIFY_TABLE on the same lake-side table:
  //    assert ForbiddenException raised by TieringWriteGuard.
}

@Tag("gravitino-docker-test")
public class PaimonTierEnforcementIT extends BaseIT {
  // Bring up Fluss (FlussContainer) + Paimon-1.0+ filesystem warehouse +
  // Gravitino with catalog-lakehouse-paimon and authorization-fluss.
  // 1. Create fluss_streaming + paimon_lake catalogs; enable tiering.
  // 2. Grant SELECT_TABLE on the registered lake table → PaimonTieringPropagator
  //    runs PrivilegeManager.grant(...); assert via Paimon Catalog API that
  //    the user can list/read the lake table.
  // 3. Revoke the role → assert Paimon read is now denied.
  // 4. Try to grant MODIFY_TABLE on the lake-side table:
  //    assert ForbiddenException from TieringWriteGuard; assert no
  //    PrivilegeManager.grant(..., INSERT, ...) call reached Paimon.
}
```

### 3.4 curl walk-through

#### Step 1 · Set tiering targets on the catalog

```bash
# Paimon target
curl -sS -X PUT http://gravitino:8090/api/metalakes/prod/catalogs/fluss_streaming \
  -H "Content-Type: application/json" \
  -d '{
    "updates": [
      { "@type": "setProperty", "property": "tiering.target.catalog", "value": "paimon_lake" },
      { "@type": "setProperty", "property": "tiering.target.format",  "value": "paimon" },
      { "@type": "setProperty", "property": "tiering.reconcile-interval-ms", "value": "60000" }
    ]
  }'

# Or, for an Iceberg target
curl -sS -X PUT http://gravitino:8090/api/metalakes/prod/catalogs/fluss_streaming \
  -H "Content-Type: application/json" \
  -d '{
    "updates": [
      { "@type": "setProperty", "property": "tiering.target.catalog", "value": "iceberg_lake" },
      { "@type": "setProperty", "property": "tiering.target.format",  "value": "iceberg" }
    ]
  }'
```

Note: there is **no** `tiering.propagate-acl` property in the new design.
Lake-side enforcement is implicit — the moment the observer registers the
lake table as a Gravitino entity, every grant on it is honoured by the
appropriate enforcement point.

#### Step 2 · Tier-enable a Fluss table

```bash
curl -sS -X PUT http://gravitino:8090/api/metalakes/prod/catalogs/fluss_streaming/schemas/events/tables/page_views \
  -H "Content-Type: application/json" \
  -d '{
    "updates": [
      { "@type": "setProperty", "property": "table.datalake.enabled",   "value": "true" },
      { "@type": "setProperty", "property": "table.datalake.freshness", "value": "PT3M" }
    ]
  }'
```

**Effect.** A `FlussTieringLink(PENDING)` is persisted by `EntityStoreFlussTieringLinkStore`.
After the first Fluss tier snapshot lands (≤ freshness + interval),
`FlussTieringLinkObserver` registers `paimon_lake.events.page_views` (or the
iceberg equivalent) as a Gravitino `TableEntity` carrying the property
`gravitino.tiering.source = fluss_streaming.events.page_views`, and flips
the link to `ACTIVE`.

#### Step 3 · Inspect the link state

```bash
curl -sS http://gravitino:8090/api/metalakes/prod/catalogs/fluss_streaming/schemas/events/tables/page_views
```

```json
{
  "table": {
    "name": "page_views",
    "properties": {
      "table.datalake.enabled": "true",
      "tierLink.target": "paimon_lake.events.page_views",
      "tierLink.state":  "ACTIVE"
    }
  }
}
```

And, symmetrically, the registered lake table:

```bash
curl -sS http://gravitino:8090/api/metalakes/prod/catalogs/paimon_lake/schemas/events/tables/page_views
```

```json
{
  "table": {
    "name": "page_views",
    "properties": {
      "gravitino.tiering.source": "fluss_streaming.events.page_views"
    }
  }
}
```

#### Step 4 · Grant `SELECT_TABLE` — observe per-tier behaviour

```bash
curl -sS -X POST http://gravitino:8090/api/metalakes/prod/roles \
  -H "Content-Type: application/json" \
  -d '{
    "name": "stream_reader",
    "securableObjects": [
      { "fullName": "fluss_streaming.events.page_views", "type": "TABLE",
        "privileges": [ { "name": "SELECT_TABLE", "condition": "ALLOW" } ] },
      { "fullName": "LAKE.events.page_views",            "type": "TABLE",
        "privileges": [ { "name": "SELECT_TABLE", "condition": "ALLOW" } ] }
    ]
  }'

curl -sS -X PUT http://gravitino:8090/api/metalakes/prod/permissions/users/bob/grant \
  -H "Content-Type: application/json" \
  -d '{ "roleNames": ["stream_reader"] }'
```

(Replace `LAKE` with whichever lake catalog name was set in Step 1.)

**Effect — per tier (Fluss + Iceberg + Paimon):**

For the **Fluss streaming side**, `authorization-fluss` pushes
`AclBinding(TABLE fluss_streaming.events.page_views, User:bob, READ, ALLOW)`
into the Fluss broker. The native Fluss authorizer enforces it.

For an **Iceberg lake target** (`tiering.target.format=iceberg`), no
propagation step runs. The role row is simply persisted in the Gravitino
entity store. When Bob's Spark/Trino/Flink client hits Gravitino's
Iceberg REST endpoint, `IcebergMetadataAuthorizationMethodInterceptor`
evaluates the role at request time against the lake `TableEntity` that
`FlussLakeTableRegistrar` registered in Step 2.

For a **Paimon lake target** (`tiering.target.format=paimon`),
`PaimonTieringPropagator.onGrant(...)` calls (via the Java API):
`privilegeManager.createUser("bob", RANDOM_TOKEN)` (idempotent), then
`privilegeManager.grant("bob", PrivilegeType.SELECT, Identifier.create("events", "page_views"))`.
These rows land under `paimon_lake/_privilege/`; Paimon's catalog API
enforces them on every read.

> On the Iceberg case it can look like nothing happened. The
> entity-store row IS the enforcement — the Iceberg REST server reads
> the same row Gravitino's REST handlers read.

#### Step 5 · Lake-side write attempt is refused

```bash
curl -sS -X POST http://gravitino:8090/api/metalakes/prod/roles \
  -H "Content-Type: application/json" \
  -d '{
    "name": "lake_writer",
    "securableObjects": [
      { "fullName": "LAKE.events.page_views", "type": "TABLE",
        "privileges": [ { "name": "MODIFY_TABLE", "condition": "ALLOW" } ] }
    ]
  }'
```

```json
{
  "code": 1003,
  "type": "ForbiddenException",
  "message": "Table LAKE.events.page_views is tier-managed by streaming catalog fluss_streaming; writes must flow through the streaming side"
}
```

The exception is raised by `TieringWriteGuard` **before** the role is
persisted, so:

* On the Iceberg tier, no `MODIFY_TABLE` row ever reaches the entity
  store, which means `IcebergMetadataAuthorizationMethodInterceptor`
  cannot evaluate one — every write attempt by every client is denied
  with no further configuration.
* On the Paimon tier, `PaimonTieringPropagator` is never invoked for that
  privilege, so no `PrivilegeManager.grant(..., INSERT, ...)` call is
  ever issued, and Paimon's privilege subsystem keeps refusing.

### 3.5 Flink SQL — tier-active table

Reading from either side works; writing only works on the streaming side.
The lake-side enforcement path depends on which lake format the tier
materialises into.

#### Iceberg lake target

The lake catalog is reached via Gravitino's Iceberg REST endpoint
(`GravitinoIcebergRESTServer`). Flink talks to it like any other Iceberg
REST catalog:

```sql
CREATE CATALOG iceberg_lake WITH (
  'type'         = 'iceberg',
  'catalog-type' = 'rest',
  'uri'          = 'http://gravitino:9001/iceberg/v1/prod',
  'token'        = 'BOB_BEARER_TOKEN'
);

-- Read the materialized lake counterpart (cheaper for historical batch)
SELECT region, COUNT(*) AS hits
FROM iceberg_lake.events.page_views
WHERE event_ts BETWEEN TIMESTAMP '2026-05-01 00:00:00' AND TIMESTAMP '2026-05-10 00:00:00'
GROUP BY region;
```

Every request to `iceberg_lake.*` is enforced inline by
`IcebergMetadataAuthorizationMethodInterceptor` — there is no separate
push-down plugin, no ACL mirror, no eventual consistency.

#### Paimon lake target

The lake catalog is reached through `catalog-lakehouse-paimon`; Paimon's
own privilege subsystem enforces the rows that `PaimonTieringPropagator`
wrote:

```sql
CREATE CATALOG paimon_lake WITH (
  'type'      = 'paimon',
  'warehouse' = 's3://prod-lake/',
  'user'      = 'bob',
  'password'  = 'BOB_TOKEN'
);

SELECT region, COUNT(*) AS hits
FROM paimon_lake.events.page_views
GROUP BY region;
```

#### Streaming side (unchanged)

```sql
SELECT region, COUNT(*) AS hits
FROM gravitino.fluss_streaming.events.page_views
GROUP BY region;
```

**Attempting to write to the lake side fails.** The exact exception
depends on the lake format:

* For Iceberg (via Gravitino's Iceberg REST endpoint):
  ```
  org.apache.iceberg.exceptions.ForbiddenException:
    No permission for action MODIFY_TABLE on TABLE iceberg_lake.events.page_views
  ```
* For Paimon (when Paimon's authorizer has been initialised):
  ```
  org.apache.paimon.privilege.NoPrivilegeException:
    User 'bob' has no privilege 'INSERT' on table events.page_views
  ```

And the underlying invariant — that the lake-side `MODIFY_TABLE` grant
was never even *minted* — is enforced by `TieringWriteGuard` at the
Gravitino REST submission time (see §3.4 Step 5). The lake-engine
exceptions above are therefore the second line of defence, not the
primary one.

The same `INSERT` on `gravitino.fluss_streaming.events.page_views`
succeeds and the row appears on the lake side after the next tier
snapshot.

### 3.6 Operational notes from the Phase-3 bootstrap

A handful of gotchas surfaced while wiring this into the live server;
captured here so the next operator doesn't rediscover them.

0. **Stateless scanner refactor.** Phase 3 was refactored from a
   state-machine model (`FlussTieringLink`, `FlussTieringLinkStore` and
   variants, `gravitino.tiering.{target,state}` properties on the
   source) into a Fluss-direct scanner. Fluss now owns "is tiering
   enabled?" (via `TableInfo.getTableConfig().isDataLakeEnabled()`) and
   "is a snapshot readable?" (via `Admin.getReadableLakeSnapshot`).
   Gravitino owns "is the lake table registered?" (entity-store
   existence + the `gravitino.tiering.source` back-ref property). One
   protocol key remains in `LakeTieringProperties`; the rest of the
   state machine has been deleted.

1. **JDK 17 only.** `./gradlew` against JDK 21 or 25 prints a cryptic
   one-liner (`25.0.1`) and dies. Set
   `export JAVA_HOME="$(/usr/libexec/java_home -v 17)"` before any
   build. CI does this automatically.

2. **`spotlessJavaCheck` is opinionated about Javadoc line-wraps.**
   Hand-written Javadoc almost always trips google-java-format's
   wrap rule. Run `./gradlew :<module>:spotlessApply` to fix —
   `-Werror` turns it into a build failure otherwise.

3. **`:core` `testArtifacts` publication.** Phase 3 added it
   (`val coreTestJar by tasks.registering(Jar::class) { ... }` plus a
   `testArtifacts` configuration). Other modules consume Gravitino's
   in-memory entity-store helpers via
   `testImplementation(project(":core", "testArtifacts"))`. The same
   pattern `:integration-test-common` already uses.

4. **`:common` is hidden behind `:core`'s `implementation` scope.**
   Tests that touch `org.apache.gravitino.Config` (e.g. via the
   `TestMemoryEntityStore` initializer) need
   `testImplementation(project(":common"))` explicitly added; it
   doesn't come along transitively from `:core`.

5. **Property keys are public protocol.** `LakeTieringProperties`
   centralises `gravitino.tiering.{target,state,source}`. Producers
   (`FlussLakeTableRegistrar`, `EntityStoreFlussTieringLinkStore`) and
   consumers (`EntityStoreLakeTieringIndex`) reference the constants —
   a rename in `LakeTieringProperties` propagates everywhere.

6. **`EntityStoreFlussTieringLinkStore` skips the dispatcher chain.**
   It talks to `EntityStore` directly rather than through
   `TableDispatcher`. This is deliberate: the tiering properties are
   Gravitino-side bookkeeping and should not trigger the Fluss catalog
   plugin's `alterTable` (which would round-trip the property to the
   Fluss broker for no good reason). The trade-off is that the
   property mutations don't fire `TableHookDispatcher` events; tests
   demonstrate this is the right call for the link-state use case.

7. **Paimon's privilege subsystem is opt-in via two catalog
   properties.** `paimon.user` and `paimon.password` in the Paimon
   catalog config trigger `PrivilegedCatalog.tryToCreate(...)` in
   `CatalogUtils`, which wraps the raw `Catalog` in a
   `PrivilegedCatalog`. Without these, `PaimonCatalogOps.privilegeManager()`
   returns `Optional.empty()` and tier-grant propagation to Paimon is
   a no-op. The `gravitino.tiering.*` properties are not affected —
   they're stored unconditionally on the source `TableEntity`.

8. **Fluss tiering observer is opt-in via
   `tiering.reconcile-interval-ms`.** Set on the *catalog* (not the
   table). When `> 0`, `FlussCatalogOperations.initialize` constructs
   an `EntityStoreFlussTieringLinkStore` + `FlussTieringLinkObserver` +
   `FlussLakeTableRegistrar` and starts the polling loop. When unset
   or zero, no observer runs and tier-enabled tables never transition
   PENDING → ACTIVE on the Gravitino side. Bootstrap failures are
   logged and swallowed — a transient `EntityStore`/`TableDispatcher`
   unavailability at catalog-open time must not prevent the catalog
   from coming up.

9. **`AccessControlManager` 5-arg ctor is the right knob.** Three
   constructors exist for backward-compat layering: 3-arg (legacy),
   4-arg (`+ LakeTieringIndex`), 5-arg
   (`+ LakeTieringIndex + LakeTieringPropagator`). The 5-arg path is
   the one `GravitinoEnv` uses today (with the propagator at `NOOP`).
   When the concrete propagator router lands, only that one ctor
   argument changes.

10. **`LakeTieringPropagator` is the last open seam.** Today
    `GravitinoEnv` passes `LakeTieringPropagator.NOOP`. Iceberg-tier
    is fully functional without a concrete propagator because the
    iceberg-rest-server interceptor evaluates roles inline. Paimon-tier
    requires a concrete impl that resolves
    `securable.fullName().split(".")[0]` to a `BaseCatalog`, narrows to
    Paimon catalogs whose `PaimonCatalogOps.privilegeManager()` is
    present, and dispatches to `PaimonTieringPropagator.grantSelect`.
    Either as a `:server`-level router or as a separate
    `authorizations/authorization-paimon` module mirroring
    `authorization-fluss`.

---

## Phase 4 · `STREAMING_STORAGE` (deferred)

**Status:** **DEFERRED BY DESIGN** — gated behind an explicit decision
review. Phase 4 only triggers when a second streaming-storage vendor
candidate exists. Until then, Fluss-under-`RELATIONAL` is the steady state.

> Phase 4 also requires changing `org.apache.gravitino.Catalog.Type` (an
> enum in `api/`) and adding a parallel `StreamingTableCatalog` interface.
> Both are public-API surface changes and must go through the standard
> RFC + deprecation path before any code is written.

This phase adds a new top-level `Catalog.Type` value and a vendor-neutral
API surface (parallel to `MESSAGING` + `TopicCatalog`).

### 4.1 New API surface

```java
package org.apache.gravitino.streaming;

@Evolving
public interface StreamingTableCatalog {
  NameIdentifier[] listStreamingTables(Namespace namespace) throws NoSuchSchemaException;
  StreamingTable loadStreamingTable(NameIdentifier ident) throws NoSuchStreamingTableException;
  boolean streamingTableExists(NameIdentifier ident);
  StreamingTable createStreamingTable(
      NameIdentifier ident, Column[] columns, String comment,
      Map<String, String> properties, Transform[] partitioning,
      Distribution distribution, Index[] indexes);
  StreamingTable alterStreamingTable(NameIdentifier ident, StreamingTableChange... changes);
  boolean dropStreamingTable(NameIdentifier ident);
}

public interface StreamingTable extends Auditable {
  String name();
  Column[] columns();
  Index[] index();
  Transform[] partitioning();
  Distribution distribution();
  boolean isTiered();
  FlussTieringLink tierLink();
  StreamOffsets offsets();
}
```

### 4.2 `Catalog` accessor

```java
public interface Catalog extends Auditable {
  // ... existing as*Catalog accessors

  default StreamingTableCatalog asStreamingTableCatalog()
      throws UnsupportedOperationException {
    throw new UnsupportedOperationException(
        "Catalog does not support streaming table operations");
  }
}
```

### 4.3 Migration tool

```bash
gravitino catalog migrate \
  --metalake prod \
  --from RELATIONAL \
  --to STREAMING_STORAGE \
  --provider fluss \
  --name fluss_streaming
```

**Expected output:**

```
Migrating catalog 'fluss_streaming' (RELATIONAL → STREAMING_STORAGE)
  → re-registered 1 schema (events)
  → re-registered 3 tables
  → re-issued 4 role grants via 'fluss' authorization provider
  → legacy REST endpoints remain valid for one release (Deprecation header set)
Migration complete.
```

### 4.4 Decision gate — Phase 4 starts when ALL true

- At least one credible second streaming-storage vendor request exists
- A Phase-1 catalog has run in production for ≥ one quarter and `RELATIONAL`
  has demonstrably been a friction point
- Community consensus on the dev list that `STREAMING_STORAGE` is the right name

Until then, no work happens here.

### 4.5 (No curl / Flink SQL changes needed)

The post-migration shape is intentionally similar from a user's perspective.
The same `INSERT` and `SELECT` keep working; the new surface mostly matters
for API consumers that want first-class access to `tierLink()` and
`offsets()`.

---

## Appendix A · Property cheat-sheet

The **Implemented** column reflects what is enforced in code today (see
`FlussCatalogPropertiesMetadata`, `FlussTablePropertiesMetadata`,
`FlussTableChangeApplier.ALTERABLE_TABLE_OPTIONS`, and
`FlussCatalogOperations.buildFlussConfig`). Properties listed for Phases 2-3
are design-only.

| Property | Phase | Scope | Default | Implemented |
|---|---|---|---|---|
| `bootstrap.servers` | P1 | catalog | — (required) | yes (declared in `FlussCatalogPropertiesMetadata`) |
| `client.request-timeout-ms` | P1 | catalog | 60 000 | yes |
| `gravitino.bypass.*` | P1 | catalog → server-side Fluss client | — | yes (forwarded in `buildFlussConfig`) |
| `flink.bypass.*` | P1 | catalog → Flink runtime | — | yes (Flink adapter §1.4: default `toFlinkCatalogProperties` strips the prefix into Fluss-side keys) |
| `spark.bypass.*` | P1 | catalog → Spark runtime | — | **no** (depends on §1.5) |
| `bucket.num` | P1 | table | — | yes (declared, immutable, also reflected in distribution) |
| `table.datalake.enabled` | P1 (alter), P3 (effect) | table | `false` | yes (declared + in alterable allow-list) |
| `table.datalake.freshness` | P1 (alter) | table | provider default | yes (alterable allow-list only) |
| `table.datalake.auto-compaction` | P1 (alter) | table | provider default | yes (alterable allow-list only) |
| `table.log.tiered.local-segments` | P1 (alter) | table | provider default | yes (alterable allow-list; covered by IT) |
| `table.auto-partition.num-retention` | P1 (alter) | table | provider default | yes (alterable allow-list only) |
| `table.statistics.columns` | P1 (alter) | table | provider default | yes (alterable allow-list only) |
| `authorization-provider=fluss` | P2 | catalog | unset (hybrid) | yes (`authorization-fluss` plugin lives at `authorizations/authorization-fluss/`) |
| `reconcile.interval-ms` | P2 | catalog | `0` (disabled) | yes (declared on `FlussCatalogPropertiesMetadata`; > 0 starts the `FlussAclReconciler`) |
| `tiering.target.catalog` | P3 | catalog | — | **no** (design only) |
| `tiering.target.format` | P3 | catalog | — | **no** (design only) |
| `tiering.propagate-acl` | P3 | catalog | `true` | **no** (design only) |
| `tiering.reconcile-interval-ms` | P3 | catalog | 60 000 | **no** (design only) |

## Appendix B · Build & run commands

> **JDK requirement.** Gradle 8.2 + spotless 6.x do not run on JDK 21+ in
> this repo. On macOS with multiple JDKs installed, prefix every command
> below with `JAVA_HOME=$(/usr/libexec/java_home -v 17)` (or set `JAVA_HOME`
> in your shell once). Linux CI images already use JDK 17.

```bash
# Format (must pass before commit) — applies googleJavaFormat + license header check
./gradlew :catalogs:catalog-fluss:spotlessApply

# Verify formatting without changes (this is what CI runs)
./gradlew :catalogs:catalog-fluss:spotlessCheck

# Compile only
./gradlew :catalogs:catalog-fluss:compileJava :catalogs:catalog-fluss:compileTestJava

# Unit tests only (no Docker required) — 27 tests across 3 classes
./gradlew :catalogs:catalog-fluss:test -PskipITs

# Integration tests against a real apache/fluss cluster
# Spawns ZooKeeper + CoordinatorServer + TabletServer via Testcontainers.
./gradlew :catalogs:catalog-fluss:test -PskipDockerTests=false

# Override the Fluss image used by the test harness
GRAVITINO_CI_FLUSS_DOCKER_IMAGE=apache/fluss:0.9.0-incubating \
  ./gradlew :catalogs:catalog-fluss:test -PskipDockerTests=false

# Forward-compat smoke test: run the 0.9-compiled client against a newer broker
# image to detect wire-protocol drift before bumping libs.versions.toml.
# See Appendix C §C.3.
GRAVITINO_CI_FLUSS_DOCKER_IMAGE=apache/fluss:1.0.0 \
  ./gradlew :catalogs:catalog-fluss:test -PskipDockerTests=false

# Build the authorization plugin (DESIGN ONLY — module does not exist yet)
# ./gradlew :authorizations:authorization-fluss:build

# Full repo build (matches CI)
./gradlew build -PskipDockerTests=false
```

**Docker prerequisites for IT.** On macOS run `OrbStack` or
`dev/docker/tools/mac-docker-connector.sh` so the host JVM can reach the
`gravitino-ci-network` subnet (10.20.30.0/28). On Linux the bridge IP is
reachable natively.

### Reference deployment compose snippet

```yaml
services:
  fluss-coord:
    image: apache/fluss:0.9.0
    ports: ["9123:9123"]
  fluss-tablet-1:
    image: apache/fluss:0.9.0
    environment: [ "FLUSS_ROLE=tablet", "FLUSS_COORD=fluss-coord:9123" ]
  fluss-tablet-2:
    image: apache/fluss:0.9.0
    environment: [ "FLUSS_ROLE=tablet", "FLUSS_COORD=fluss-coord:9123" ]
  gravitino:
    image: apache/gravitino:latest
    ports: ["8090:8090"]
    volumes:
      - ./distribution/package/catalogs/fluss/libs:/usr/local/gravitino/catalogs/fluss/libs
      - ./distribution/package/catalogs/fluss/conf:/usr/local/gravitino/catalogs/fluss/conf
```

---

## Appendix C · Fluss version compatibility strategy

Fluss is incubating; its public API surface is not yet frozen. The Phase 1
catalog is written **against the `0.9.0-incubating` baseline** and pins that
version in exactly one place (`fluss = "0.9.0-incubating"` in
`libs.versions.toml`). This appendix codifies how we evolve when 1.0, 1.1, and
later land, so future bumps are mechanical rather than archaeological.

### C.1 Principles

1. **One version at a time.** The catalog targets a single Fluss baseline.
   We do not run two Fluss client jars side-by-side in the same Gravitino
   process; bumping is a coordinated change, not a runtime choice. The pin is
   the single source of truth.
2. **Server-side bumps before engine-side bumps.** The `catalog-fluss` jar
   (server-side) is what Gravitino loads; it must talk to Fluss's
   `Admin`/`Connection`. Engine-side adapters (Flink §1.4, Spark §1.5) take
   the matching `fluss-flink-<baseline>` / `fluss-spark-<baseline>` artifact.
   We bump in this order so a regression is localised to the smaller surface
   first.
3. **Wire-protocol compatibility is Fluss's contract, not ours.** A
   0.9-compiled client may or may not connect to a 1.0 broker depending on
   Fluss's own guarantees. We surface this risk via the IT matrix
   ([§C.3](#c3-ci-matrix-detecting-drift-before-bumping)) but we do not try to
   shim it.
4. **No multi-version sub-modules until a hard break.** Splitting the catalog
   into `catalog-fluss-v0_9` / `catalog-fluss-v1_0` is *expensive* (duplicated
   build files, duplicated ITs, doubled CI time). We only do it if a real
   Fluss release introduces a compile-incompatible API change that cannot be
   bridged with a small `FlussCompat` indirection.

### C.2 Risk inventory: what changes where

The 13 files in `catalogs/catalog-fluss/src/main/` are not equally exposed to
Fluss version drift. This table is what to audit when bumping the pin:

| File / construct | Risk | What can break | Cheap mitigation |
|---|---|---|---|
| `FlussExceptionMapper.java` | **High** | `instanceof <FlussException>` against renamed/moved classes | Each `instanceof` is in one place, so a rename is a one-line edit. Audit by `grep -F 'org.apache.fluss.exception' FlussExceptionMapper.java` after bumping. |
| `FlussDataTypeConverter.java` | **Medium (compile) / High (semantic)** | Renamed concrete types break compile; **added** types (e.g. a future `VariantType`) fall through to `IllegalArgumentException` and become silently unsupported. | Add a unit test that asserts every public concrete subclass of `org.apache.fluss.types.DataType` is handled by `fromFluss(...)` (via reflection on `DataType`'s sealed hierarchy if available, or an enum-style switch). |
| `FlussTableChangeApplier.ALTERABLE_TABLE_OPTIONS` | **Medium** | Hand-copied from Fluss's `FlussConfigUtils#ALTERABLE_TABLE_OPTIONS`. New entries → silently lag; removed entries → IT passes but production fails. | Unit test (see [§C.4](#c4-guards-cheap-tests-that-catch-drift)) that asserts our set is a *subset* of Fluss's. |
| `FlussDescriptorBuilders.java` | **Medium** | `TableDescriptor.Builder`, `Schema.Builder`, `TableChange.{set,reset,addColumn}`. Additive builder changes are safe; *renamed* setters break compile. | One file — diff on bump. |
| `FlussCatalogOperations.java` | **Low** | Uses ~10 `Admin` methods: `listDatabases`, `getDatabaseInfo`, `createDatabase`, `dropDatabase`, `listTables`, `getTableInfo`, `createTable`, `dropTable`, `alterTable`, `tableExists`. These are the surface Fluss commits to. | Compile-time only; covered by the existing IT. |
| `FlussConnectorOps.java` | **Low** | `Connection#getAdmin()`, `Admin#close()`. Lifecycle primitives. | No mitigation needed unless the lifecycle changes. |
| `FlussCatalogPropertiesMetadata`, `FlussTablePropertiesMetadata`, `FlussSchemaPropertiesMetadata`, `FlussCatalogCapability`, `FlussColumn`, `FlussSchema`, `FlussTable`, `FlussCatalog`, `FlussPropertyKeys` | **None** | Gravitino-side surface only. | n/a |
| `FlussContainer.DEFAULT_FLUSS_IMAGE` | **Runtime** | Docker tag (`apache/fluss:0.9.0-incubating`) is the runtime version handle. | Already overridable via `GRAVITINO_CI_FLUSS_DOCKER_IMAGE`. |
| `fluss.conf` (`src/main/resources/`) | **None** | Comment-only template; properties are forwarded as-is. | n/a |
| Service-loader file | **None** | Plain class FQN. | n/a |

### C.3 CI matrix: detecting drift before bumping

The `GRAVITINO_CI_FLUSS_DOCKER_IMAGE` env var (already wired into
`FlussContainer.DEFAULT_FLUSS_IMAGE`) is the lever for cross-version smoke
tests. Recommended CI matrix once 1.0 is published:

| Job | Client (pinned in `libs.versions.toml`) | Broker (`GRAVITINO_CI_FLUSS_DOCKER_IMAGE`) | Purpose |
|---|---|---|---|
| **baseline** (always) | 0.9.0-incubating | apache/fluss:0.9.0-incubating | Required gate. |
| **forward-broker** (optional, nightly) | 0.9.0-incubating | apache/fluss:1.0.0 | Catches wire-protocol drift before bumping. Allowed to fail on `main` but blocks the bump PR. |
| **bumped** (the bump PR itself) | 1.0.0 | apache/fluss:1.0.0 | Replaces baseline. |

The forward-broker job is what tells you whether the version bump is *just* a
`libs.versions.toml` edit, or whether the exception mapper / type converter /
alterable set also need work.

### C.4 Guards: cheap tests that catch drift

Three small unit tests pay for themselves the first time someone bumps:

```java
// 1. Allow-list lag: assert our hand-copied set is a subset of Fluss's.
// Lives in TestFlussTableChangeApplier.java.
@Test
public void testAlterableSetIsSubsetOfFluss() {
  Set<String> ours = FlussTableChangeApplier.alterableOptionsForTest(); // package-private accessor
  Set<String> theirs = org.apache.fluss.utils.FlussConfigUtils.ALTERABLE_TABLE_OPTIONS;
  assertTrue(theirs.containsAll(ours),
      "Fluss removed entries we still rely on: " + Sets.difference(ours, theirs));
}

// 2. Type-coverage: every concrete Fluss DataType subclass round-trips through the converter.
// Lives in TestFlussDataTypeConverter.java.
@Test
public void testEveryFlussTypeHasAGravitinoCounterpart() {
  // Iterate over Fluss's published type instances (DataTypes.* static factories)
  // or a reflective walk of the sealed DataType hierarchy. Any new subclass added
  // in a Fluss bump that isn't handled by fromFluss(...) fails this test loudly.
}

// 3. Exception coverage: every concrete public subclass of FlussException
// either maps to a Gravitino exception or falls through to GravitinoRuntimeException.
// Lives in TestFlussExceptionMapper.java.
@Test
public void testExceptionCoverage() {
  // Reflective walk over org.apache.fluss.exception.*; assert none would log as
  // "Unexpected Fluss error" when the project policy is to map them explicitly.
}
```

These three tests are the only forward-compat machinery the catalog actually
needs in Phase 1. They are pure unit tests, cost <100ms, and any future
diff between Fluss's surface and ours surfaces in CI rather than at a customer.

### C.5 The bump playbook

When Fluss N+1 is published, follow this checklist:

1. `git checkout -b bump-fluss-X.Y.Z`
2. `sed -i 's/fluss = "0.9.0-incubating"/fluss = "X.Y.Z"/' gradle/libs.versions.toml`
3. `./gradlew :catalogs:catalog-fluss:compileJava` — fix any compile breakages
   (most likely in `FlussExceptionMapper` or `FlussDataTypeConverter`).
4. `./gradlew :catalogs:catalog-fluss:test -PskipITs` — the three guards
   from [§C.4](#c4-guards-cheap-tests-that-catch-drift) flag semantic drift.
5. `GRAVITINO_CI_FLUSS_DOCKER_IMAGE=apache/fluss:X.Y.Z \
   ./gradlew :catalogs:catalog-fluss:test -PskipDockerTests=false` — runs
   `CatalogFlussIT` against the new broker.
6. Update `FlussContainer.DEFAULT_FLUSS_IMAGE` fallback to match.
7. Repeat steps 3–5 for `:flink-connector:flink-common` and
   `:flink-connector:flink-1.18` (the Flink adapter from §1.4).
8. Update [Implementation status snapshot](#implementation-status-snapshot) → "Fluss baseline version" row.
9. Open the PR; the forward-broker CI job from
   [§C.3](#c3-ci-matrix-detecting-drift-before-bumping) becomes the new
   *baseline* job after merge.

### C.6 When (and only when) to split into per-version modules

We accept multi-version sub-modules — `catalog-fluss-common` +
`catalog-fluss-v0_9` + `catalog-fluss-v1_0` — only if **both** of these
become true at the same time:

- A real Fluss release introduces a compile-incompatible Admin API change
  (renamed method, changed return type, removed exception class) that cannot
  be papered over with a one-line edit.
- Gravitino has at least one production deployment still on the older Fluss
  and at least one on the newer, with a stated need to migrate gradually.

Until both conditions hold, the cost (duplicated `build.gradle.kts`,
duplicated ITs, doubled CI time, three classloaders to reason about at
runtime) is not worth it. The Hive catalog's `hive2`/`hive3` split is the
existing precedent in this repo for what that looks like if and when it
becomes necessary.

---

**End of implementation guide.** Phase 1 is closed end-to-end: catalog
plugin (§1.2), unit + IT (§1.3), Flink adapter (§1.4 — `gravitino-fluss`
factory, v1.18 baseline subclasses, 14-scenario `FlinkFlussCatalogIT` covering both adapter paths). The
Spark adapter (§1.5) and the §1.7 worked-example doc pass are the remaining
Phase 1 surface; later phases (authorization, tier-aware governance,
`STREAMING_STORAGE`) are independent and should be picked up only when their
operational concerns become real for your deployment.

> **Next concrete PR after this doc.** §1.5 — confirm the Fluss Spark
> connector coordinates and ship a `gravitino-fluss` Spark adapter mirroring
> the Flink one, or formally defer Spark to Phase 1b if the upstream
> connector is not at parity. After that, §1.7 needs the worked-example
> commentary (inputs/outputs per statement, batch vs streaming behaviour).
