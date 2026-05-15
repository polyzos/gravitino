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
package org.apache.gravitino.tiering;

import java.io.IOException;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import org.apache.gravitino.Entity.EntityType;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.catalog.TableDispatcher;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.meta.TableEntity;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.utils.PrincipalUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Production {@link LakeTieringIndex} implementation that answers "is this lake table a tier
 * target?" by reading the lake {@code TableEntity}'s {@link LakeTieringProperties#TIERING_SOURCE}
 * back-reference directly from the entity store.
 *
 * <p>The lake-table-as-Gravitino-entity model means existence IS the active state: if the
 * streaming-catalog observer registered a lake counterpart with the {@code
 * gravitino.tiering.source} property, that lake table is by definition the {@link
 * LakeTieringRef.State#ACTIVE} target of a tier link. There is no separate state machine on the
 * streaming-side source — Fluss owns "is tiering enabled?" via its own table properties.
 *
 * <p>This implementation is deliberately metalake-wide and streaming-vendor-neutral: it does not
 * know about Fluss (or any other streaming catalog) specifically. As long as a streaming-catalog
 * observer follows the {@link LakeTieringProperties#TIERING_SOURCE} convention, this index resolves
 * the link in O(1) for any combination of streaming/lake catalogs in a metalake.
 *
 * <p>The {@code core} module ships this implementation so {@link TieringWriteGuard} can be wired
 * with a real index at server boot without {@code core} depending on any catalog module.
 */
public final class EntityStoreLakeTieringIndex implements LakeTieringIndex {

  private static final Logger LOG = LoggerFactory.getLogger(EntityStoreLakeTieringIndex.class);

  private final EntityStore entityStore;
  private final TableDispatcher tableDispatcher;

  /**
   * Constructs the index with entity-store-only lookups. Used by tests and by deployments that have
   * not wired a table dispatcher.
   *
   * @param entityStore the Gravitino entity store (non-null).
   */
  public EntityStoreLakeTieringIndex(EntityStore entityStore) {
    this(entityStore, null);
  }

  /**
   * Constructs the index. When {@code tableDispatcher} is non-null the lookup falls back to it
   * after consulting the entity store; this is essential for lake catalogs (lakehouse-iceberg,
   * lakehouse-paimon) where the {@code TableEntity} stored in Gravitino carries empty properties —
   * the table properties live in the underlying iceberg/paimon metadata and only surface through a
   * {@code loadTable} call that merges entity-store and backend state.
   *
   * @param entityStore the Gravitino entity store (non-null).
   * @param tableDispatcher the server-side table dispatcher (nullable; falls back to entity store
   *     only when null).
   */
  public EntityStoreLakeTieringIndex(EntityStore entityStore, TableDispatcher tableDispatcher) {
    this.entityStore = Objects.requireNonNull(entityStore, "entityStore");
    this.tableDispatcher = tableDispatcher;
  }

  @Override
  public Optional<LakeTieringRef> findByLakeTarget(NameIdentifier lakeTable) {
    Objects.requireNonNull(lakeTable, "lakeTable");

    String sourceFqdn = readTieringSourceProperty(lakeTable);
    if (sourceFqdn == null) {
      return Optional.empty();
    }

    NameIdentifier source = NameIdentifier.parse(sourceFqdn);
    return Optional.of(
        new LakeTieringRef(source, source.namespace().level(0), LakeTieringRef.State.ACTIVE));
  }

  /**
   * Reads {@link LakeTieringProperties#TIERING_SOURCE} from the lake {@code TableEntity}, or null
   * if the entity does not exist or carries no back-reference.
   */
  private String readTieringSourceProperty(NameIdentifier lakeTable) {
    // First check the Gravitino-native TableEntity properties. This is the cheap path and the
    // authoritative one for catalogs whose entity properties are persisted directly.
    try {
      TableEntity lake = entityStore.get(lakeTable, EntityType.TABLE, TableEntity.class);
      Map<String, String> props = lake.properties();
      String source = props == null ? null : props.get(LakeTieringProperties.TIERING_SOURCE);
      if (source != null) {
        return source;
      }
    } catch (NoSuchEntityException missing) {
      // fall through to the catalog dispatcher fallback
    } catch (IOException io) {
      LOG.warn("EntityStore lookup failed for {}; falling back to table dispatcher", lakeTable, io);
    }

    // Fallback: load through the catalog dispatcher. Lake catalogs like lakehouse-iceberg keep
    // table properties in the backend metadata (iceberg JDBC) and may carry an empty {@code
    // TableEntity#properties} map in the entity store — the merged view from {@code loadTable}
    // is the only place a back-reference like {@code gravitino.tiering.source} (written via
    // alterTable->setProperty by the streaming-catalog observer) is visible after an IRC-side
    // import overwrites the entity-store-side properties.
    if (tableDispatcher == null) {
      return null;
    }
    try {
      // The dispatcher requires an authenticated principal; the guard's caller already runs in
      // a doAs(principal) scope so PrincipalUtils.getCurrentPrincipal() is set. Re-using it here
      // avoids spurious auth failures from the iceberg REST hooks the dispatcher walks through.
      PrincipalUtils.getCurrentPrincipal();
    } catch (RuntimeException noPrincipal) {
      LOG.debug("No principal context for tiering lookup of {}; skipping dispatcher", lakeTable);
      return null;
    }
    try {
      Table table = tableDispatcher.loadTable(lakeTable);
      Map<String, String> props = table.properties();
      return props == null ? null : props.get(LakeTieringProperties.TIERING_SOURCE);
    } catch (NoSuchTableException missing) {
      return null;
    } catch (RuntimeException dispatcherFailure) {
      LOG.warn(
          "TableDispatcher lookup failed for {} during tiering lookup",
          lakeTable,
          dispatcherFailure);
      return null;
    }
  }
}
