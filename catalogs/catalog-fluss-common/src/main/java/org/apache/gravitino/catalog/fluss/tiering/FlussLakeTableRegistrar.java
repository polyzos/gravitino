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

import java.util.Objects;
import java.util.function.Supplier;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.catalog.TableDispatcher;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.tiering.LakeTieringProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Server-side helper that stamps a lake table's iceberg metadata with the {@link
 * #TIERING_SOURCE_PROPERTY} back-reference so {@link
 * org.apache.gravitino.tiering.TieringWriteGuard} (via {@link
 * org.apache.gravitino.tiering.EntityStoreLakeTieringIndex}'s table-dispatcher fallback) can
 * identify it as tier-managed.
 *
 * <p>In Fluss 0.9 the coordinator eagerly POSTs the lake table to the configured Iceberg REST
 * endpoint at CREATE-time (admission control for {@code table.datalake.enabled=true}), so by the
 * time the observer fires the lake table is already provisioned at the backend. We invoke {@link
 * TableDispatcher#alterTable} with a {@link TableChange#setProperty} so the property lands in the
 * underlying iceberg metadata; this is the durable location — the lakehouse- iceberg connector's
 * {@code IcebergTableHookDispatcher.importTableAndSetOwner} routinely overwrites the Gravitino-side
 * {@code TableEntity} on every load, so a property written only to the entity store would be erased
 * on the next iceberg loadTable call. Writing to iceberg metadata survives those imports because
 * {@code loadTable} reads merged iceberg+entity props.
 *
 * <p><b>Auth context warning.</b> The caller is responsible for setting a privileged "system"
 * principal context around {@link #registerLakeTable(NameIdentifier, NameIdentifier, Supplier)}.
 */
public class FlussLakeTableRegistrar {

  /**
   * Property key set on every lake table registered by the tiering observer; encodes the
   * fully-qualified Fluss source identifier (e.g. {@code prod.fluss_streaming.events.page_views}).
   * Delegates to {@link LakeTieringProperties#TIERING_SOURCE} so the protocol key has one source of
   * truth across modules.
   */
  public static final String TIERING_SOURCE_PROPERTY = LakeTieringProperties.TIERING_SOURCE;

  private static final Logger LOG = LoggerFactory.getLogger(FlussLakeTableRegistrar.class);

  private final TableDispatcher tables;

  /**
   * Constructs a new registrar.
   *
   * @param tables the server-side table dispatcher (non-null).
   */
  public FlussLakeTableRegistrar(TableDispatcher tables) {
    this.tables = Objects.requireNonNull(tables, "tables");
  }

  /**
   * Stamps the lake counterpart at {@code target} with the {@link #TIERING_SOURCE_PROPERTY}
   * property pointing at {@code source}. Idempotent.
   *
   * <p>The {@code columnsSupplier} parameter is retained for API stability; the alterTable write
   * does not require columns. A future revision may drop it.
   *
   * @param source the Fluss source table identifier (non-null).
   * @param target the lake target table identifier (non-null).
   * @param columnsSupplier ignored (retained for API stability); non-null.
   * @return {@code true} if the iceberg-side property was set on this call; {@code false} if the
   *     lake table is not yet present at the backend.
   */
  public boolean registerLakeTable(
      NameIdentifier source, NameIdentifier target, Supplier<Column[]> columnsSupplier) {
    Objects.requireNonNull(source, "source");
    Objects.requireNonNull(target, "target");
    Objects.requireNonNull(columnsSupplier, "columnsSupplier");

    try {
      tables.alterTable(
          target, TableChange.setProperty(TIERING_SOURCE_PROPERTY, source.toString()));
      LOG.info("Stamped tiering-source property on lake table {} (source {})", target, source);
      return true;
    } catch (NoSuchTableException missing) {
      LOG.debug("Lake table {} not yet present at backend; will retry next observer pass", target);
      return false;
    }
  }
}
