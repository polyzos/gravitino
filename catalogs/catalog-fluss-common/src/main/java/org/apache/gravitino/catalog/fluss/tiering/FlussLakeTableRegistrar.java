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

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.catalog.TableDispatcher;
import org.apache.gravitino.exceptions.TableAlreadyExistsException;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.tiering.LakeTieringProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Server-side helper that registers a Fluss-tier table's lake counterpart as a regular Gravitino
 * {@code TableEntity}. The registered table carries the property {@link #TIERING_SOURCE_PROPERTY}
 * so that {@link org.apache.gravitino.tiering.TieringWriteGuard} (via {@link
 * FlussLakeTieringIndex}) can identify it.
 *
 * <p>Schema discovery is delegated to a caller-supplied {@link Supplier} so this class can be unit
 * tested with a synthetic column array; the production Fluss-catalog wiring will pass a supplier
 * that reads the schema from {@code FlussConnectorOps#withAdmin("getTableInfo", ...)}.
 *
 * <p>The registrar tolerates {@link TableAlreadyExistsException} so that a re-run of the observer
 * after a server restart, or a concurrent re-pass, is idempotent.
 *
 * <p><b>Auth context warning.</b> The {@link TableDispatcher} passed in must be configured with a
 * privileged "system" principal — the registrar is server-side, not user-side. Callers are
 * responsible for setting the principal context around the call.
 */
public class FlussLakeTableRegistrar {

  /**
   * Property key set on every lake table registered by the tiering observer; encodes the
   * fully-qualified Fluss source identifier (e.g. {@code fluss_streaming.events.page_views}).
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
   * Registers the lake counterpart of {@code link.source()} at {@code link.target()}. Idempotent on
   * {@link TableAlreadyExistsException}.
   *
   * @param link the tier link (non-null).
   * @param columnsSupplier supplies the column array for the lake table; invoked at most once per
   *     call, and only when the table needs to be created (non-null).
   * @return {@code true} if a new table was created; {@code false} if the table was already present
   *     (idempotent re-entry).
   */
  public boolean registerLakeTable(FlussTieringLink link, Supplier<Column[]> columnsSupplier) {
    Objects.requireNonNull(link, "link");
    Objects.requireNonNull(columnsSupplier, "columnsSupplier");

    NameIdentifier target = link.target();
    Map<String, String> props = new HashMap<>();
    props.put(TIERING_SOURCE_PROPERTY, link.source().toString());

    try {
      tables.createTable(
          target,
          columnsSupplier.get(),
          "Fluss tier target for " + link.source(),
          Collections.unmodifiableMap(props));
      LOG.info("Registered lake table {} for Fluss source {}", target, link.source());
      return true;
    } catch (TableAlreadyExistsException reentry) {
      LOG.debug("Lake table {} already registered; treating as idempotent", target);
      return false;
    }
  }
}
