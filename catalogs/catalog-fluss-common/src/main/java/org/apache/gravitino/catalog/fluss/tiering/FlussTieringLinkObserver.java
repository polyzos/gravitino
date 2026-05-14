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

import java.util.List;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.apache.fluss.metadata.TablePath;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.catalog.fluss.FlussConnectorOps;
import org.apache.gravitino.rel.Column;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Periodic poller that drives the {@link FlussTieringLink} state machine from {@link
 * FlussTieringLink.State#PENDING} to {@link FlussTieringLink.State#ACTIVE}.
 *
 * <p>On each pass, the observer asks Fluss whether the source table has a readable lake snapshot
 * (via {@code Admin.getReadableLakeSnapshot}); if so, it asks the supplied {@link
 * FlussLakeTableRegistrar} to materialise the lake counterpart as a Gravitino {@code TableEntity}
 * and flips the link to ACTIVE.
 *
 * <p>The single-pass logic is exposed as {@link #runOncePass()} so unit tests can drive it directly
 * without a scheduler thread. {@link #start(long)} schedules the same pass at a fixed interval;
 * exceptions on any iteration are caught and logged so a transient Fluss outage cannot kill the
 * daemon thread.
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
  private final FlussTieringLinkStore store;
  private final FlussLakeTableRegistrar registrar;
  private final SchemaResolver schemaResolver;

  /** Strategy that produces a Gravitino column array from a Fluss source identifier. */
  @FunctionalInterface
  public interface SchemaResolver {
    /**
     * Resolves the lake-side column array for the given Fluss source. Called at most once per
     * activation, and only when {@link FlussLakeTableRegistrar} actually needs to create the table.
     *
     * @param source the Fluss source table identifier.
     * @return the column array for the lake counterpart.
     */
    Column[] resolve(NameIdentifier source);
  }

  /**
   * Constructs a new observer.
   *
   * @param ops the Fluss connector ops (non-null).
   * @param store the link store (non-null).
   * @param registrar the lake-table registrar (non-null).
   * @param schemaResolver the schema-resolution strategy (non-null).
   */
  public FlussTieringLinkObserver(
      FlussConnectorOps ops,
      FlussTieringLinkStore store,
      FlussLakeTableRegistrar registrar,
      SchemaResolver schemaResolver) {
    // ops may be null in test contexts that override snapshotReady; production wiring always passes
    // a real one.
    this.ops = ops;
    this.store = Objects.requireNonNull(store, "store");
    this.registrar = Objects.requireNonNull(registrar, "registrar");
    this.schemaResolver = Objects.requireNonNull(schemaResolver, "schemaResolver");
  }

  /** Schedules {@link #runOncePass()} at a fixed cadence. */
  public void start(long intervalMs) {
    scheduler.scheduleAtFixedRate(this::runOncePass, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
  }

  /**
   * Runs a single observer pass. For each PENDING link, checks whether Fluss reports a readable
   * lake snapshot; if so, registers the lake counterpart and transitions to ACTIVE. Exceptions on
   * any single link are logged and do not abort the pass.
   */
  void runOncePass() {
    try {
      List<FlussTieringLink> pending = store.listByState(FlussTieringLink.State.PENDING);
      for (FlussTieringLink link : pending) {
        try {
          if (!snapshotReady(link.source())) {
            continue;
          }
          Supplier<Column[]> columns = () -> schemaResolver.resolve(link.source());
          registrar.registerLakeTable(link, columns);
          store.activate(link.source());
          LOG.info("Tiering link {} -> {} transitioned to ACTIVE", link.source(), link.target());
        } catch (RuntimeException perLink) {
          LOG.warn(
              "Tiering observer failed on link {}; will retry next pass", link.source(), perLink);
        }
      }
    } catch (Exception passLevel) {
      LOG.warn("Tiering observer pass failed", passLevel);
    }
  }

  /**
   * Returns true iff Fluss reports a readable lake snapshot for {@code source}. Any failure
   * (timeout, "no snapshot yet" exception, etc.) is treated as "not ready" — the next pass will try
   * again.
   */
  boolean snapshotReady(NameIdentifier source) {
    try {
      ops.withAdmin("getReadableLakeSnapshot", a -> a.getReadableLakeSnapshot(toFlussPath(source)));
      return true;
    } catch (RuntimeException notReady) {
      LOG.debug("Lake snapshot not yet readable for {}: {}", source, notReady.getMessage());
      return false;
    }
  }

  @Override
  public void close() {
    scheduler.shutdownNow();
  }

  /**
   * Maps a Gravitino name identifier ({@code catalog.schema.table}) to a Fluss {@link TablePath}
   * ({@code database.table}). Visible-for-test so a unit test can validate the projection without a
   * live Admin.
   */
  static TablePath toFlussPath(NameIdentifier source) {
    return TablePath.of(source.namespace().level(1), source.name());
  }
}
