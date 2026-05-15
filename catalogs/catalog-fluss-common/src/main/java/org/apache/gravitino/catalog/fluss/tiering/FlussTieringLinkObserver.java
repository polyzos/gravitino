/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.gravitino.catalog.fluss.tiering;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.gravitino.Entity.EntityType;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.catalog.fluss.FlussConnectorOps;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.meta.TableEntity;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.tiering.LakeTieringProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Periodic scanner that walks Fluss's databases / tables and registers the lake counterpart of any
 * tier-enabled table as a Gravitino {@code TableEntity}.
 *
 * <p>The design is deliberately stateless: Fluss owns "is tiering enabled?" (via the table's {@code
 * table.datalake.enabled} property) and "is a snapshot readable?" (via {@code
 * Admin.getReadableLakeSnapshot}). Gravitino owns "is the lake table registered?" (via the {@code
 * TableEntity}'s existence). There is no third state machine. Each pass:
 *
 * <ol>
 *   <li>List databases + tables in the Fluss source catalog.
 *   <li>For each table, read its config; skip when {@code table.datalake.enabled} is not {@code
 *       true}.
 *   <li>Compute the lake target identifier from the catalog's {@code tiering.target.catalog} and
 *       the source path.
 *   <li>If the lake {@code TableEntity} already exists, skip (idempotency by entity existence).
 *   <li>Probe {@code Admin.getReadableLakeSnapshot}; if it fails, skip — try again next pass.
 *   <li>Register the lake table via {@link FlussLakeTableRegistrar}, carrying the {@code
 *       gravitino.tiering.source} back-reference.
 * </ol>
 *
 * <p>Failures on any single table are caught and logged; one bad table never aborts the pass.
 */
public class FlussTieringLinkObserver implements AutoCloseable {

  private static final Logger LOG = LoggerFactory.getLogger(FlussTieringLinkObserver.class);

  private final ScheduledExecutorService scheduler =
      Executors.newSingleThreadScheduledExecutor(
          r -> {
            Thread t = new Thread(r, "fluss-tiering-observer");
            t.setDaemon(true);
            return t;
          });

  private final FlussConnectorOps ops;
  private final EntityStore entityStore;
  private final FlussLakeTableRegistrar registrar;
  private final String metalakeName;
  private final String sourceCatalogName;
  private final String lakeCatalogName;
  private final SchemaResolver schemaResolver;

  /**
   * Resolves the lake-side column array from a Fluss {@link TableInfo}. The default implementation
   * is provided so unit tests can substitute a stub without bringing up Fluss.
   */
  @FunctionalInterface
  public interface SchemaResolver extends Function<TableInfo, Column[]> {}

  /**
   * Constructs the observer.
   *
   * @param ops the Fluss connector ops (non-null in production; may be null in tests that override
   *     {@link #runOncePass()} via a subclass).
   * @param entityStore the Gravitino entity store, used for the "lake table already registered?"
   *     check (non-null).
   * @param registrar the registrar that materialises the lake table (non-null).
   * @param metalakeName the metalake that owns both the Fluss source and the lake target catalogs
   *     (non-null).
   * @param sourceCatalogName the name of the Fluss source catalog this observer is scoped to
   *     (non-null).
   * @param lakeCatalogName the lake catalog name from {@code tiering.target.catalog}; the observer
   *     registers lake counterparts here (non-null).
   * @param schemaResolver maps a Fluss {@link TableInfo} to a Gravitino column array (non-null).
   */
  public FlussTieringLinkObserver(
      FlussConnectorOps ops,
      EntityStore entityStore,
      FlussLakeTableRegistrar registrar,
      String metalakeName,
      String sourceCatalogName,
      String lakeCatalogName,
      SchemaResolver schemaResolver) {
    this.ops = ops;
    this.entityStore = Objects.requireNonNull(entityStore, "entityStore");
    this.registrar = Objects.requireNonNull(registrar, "registrar");
    this.metalakeName = Objects.requireNonNull(metalakeName, "metalakeName");
    this.sourceCatalogName = Objects.requireNonNull(sourceCatalogName, "sourceCatalogName");
    this.lakeCatalogName = Objects.requireNonNull(lakeCatalogName, "lakeCatalogName");
    this.schemaResolver = Objects.requireNonNull(schemaResolver, "schemaResolver");
  }

  /** Schedules {@link #runOncePass()} at a fixed cadence. */
  public void start(long intervalMs) {
    scheduler.scheduleAtFixedRate(this::runOncePass, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
  }

  /**
   * Runs a single observer pass over every database and table in the Fluss source catalog. Visible
   * for tests; subclasses may override.
   */
  void runOncePass() {
    try {
      List<String> databases = ops.withAdmin("listDatabases", a -> a.listDatabases());
      LOG.info("Tiering observer pass: scanning {} Fluss databases", databases.size());
      for (String db : databases) {
        try {
          processDatabase(db);
        } catch (RuntimeException perDb) {
          LOG.warn("Tiering scan failed for database {}; will retry next pass", db, perDb);
        }
      }
    } catch (Exception passLevel) {
      LOG.warn("Tiering observer pass failed", passLevel);
    }
  }

  private void processDatabase(String db) {
    List<String> tables = ops.withAdmin("listTables", a -> a.listTables(db));
    for (String tableName : tables) {
      try {
        TablePath path = TablePath.of(db, tableName);
        TableInfo info = ops.withAdmin("getTableInfo", a -> a.getTableInfo(path));

        // 1. Skip non-tier tables.
        if (!isTieringEnabled(info)) {
          LOG.info("Skipping {}.{}: tiering not enabled", db, tableName);
          continue;
        }

        // 2. Compute the lake target.
        NameIdentifier source = NameIdentifier.of(metalakeName, sourceCatalogName, db, tableName);
        NameIdentifier target = NameIdentifier.of(metalakeName, lakeCatalogName, db, tableName);
        LOG.info("Found tier-enabled Fluss table {}; target lake table is {}", source, target);

        // 3. Skip if already registered AND already carries the tiering-source back-reference.
        // Plain "entity exists" is not enough: Fluss's coordinator may have created the lake
        // table itself via the Iceberg REST endpoint long before this observer fires (the
        // create-table call is part of Fluss's server-side admission when
        // table.datalake.enabled=true). In that case the entity exists but lacks the
        // gravitino.tiering.source property, so the TieringWriteGuard cannot identify it as
        // tier-managed. Falling through to the registrar lets it call alterTable and stamp
        // the property.
        if (lakeAlreadyStamped(target)) {
          LOG.info("Lake table {} already stamped with tiering source; skipping", target);
          continue;
        }

        // 4. Register. In Fluss 0.9 the coordinator eagerly POSTs the lake table to the
        // configured Iceberg REST endpoint at CREATE-time (admission control for
        // `table.datalake.enabled=true`), so by the time this observer fires the lake
        // table is already present at the catalog backend. There is therefore nothing to
        // "wait for"; the only outstanding work is stamping the Gravitino TableEntity
        // with the `gravitino.tiering.source` back-reference so TieringWriteGuard can
        // identify the table.
        //
        // The earlier `Admin.getReadableLakeSnapshot` gate, while semantically appealing,
        // never opens reliably in 0.9 because Fluss does not track lake-side snapshots
        // committed by the external Flink tiering job — that gate just trapped the
        // observer in an indefinite "snapshot not yet readable" loop while the lake
        // table was already fully provisioned.
        registrar.registerLakeTable(source, target, () -> schemaResolver.apply(info));
        LOG.info("Registered lake table {} for Fluss source {}", target, source);
      } catch (RuntimeException perTable) {
        LOG.warn(
            "Tiering scan failed for table {}.{}; will retry next pass", db, tableName, perTable);
      }
    }
  }

  private static boolean isTieringEnabled(TableInfo info) {
    return info.getTableConfig().isDataLakeEnabled();
  }

  private boolean lakeAlreadyStamped(NameIdentifier target) {
    try {
      TableEntity entity = entityStore.get(target, EntityType.TABLE, TableEntity.class);
      Map<String, String> props = entity.properties();
      return props != null && props.containsKey(LakeTieringProperties.TIERING_SOURCE);
    } catch (NoSuchEntityException missing) {
      return false;
    } catch (IOException io) {
      LOG.warn("EntityStore probe failed for {}; treating as not-stamped", target, io);
      return false;
    }
  }

  @Override
  public void close() {
    scheduler.shutdownNow();
  }
}
