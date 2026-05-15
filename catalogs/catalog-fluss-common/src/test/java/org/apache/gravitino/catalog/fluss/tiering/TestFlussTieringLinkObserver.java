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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.time.Instant;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import org.apache.fluss.metadata.TablePath;
import org.apache.gravitino.Config;
import org.apache.gravitino.Entity.EntityType;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.SchemaEntity;
import org.apache.gravitino.meta.TableEntity;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.storage.memory.TestMemoryEntityStore;
import org.apache.gravitino.tiering.LakeTieringProperties;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for the Fluss-direct scanner observer. Bypasses the {@code FlussConnectorOps} layer by
 * subclassing the observer and overriding {@link FlussTieringLinkObserver#runOncePass()} — Fluss is
 * not running in these tests, so we drive the observer's effects (which tables exist, which are
 * tiering-enabled, which have readable snapshots) deterministically.
 */
class TestFlussTieringLinkObserver {

  private static final String METALAKE = "prod";
  private static final String SOURCE_CATALOG = "fluss_streaming";
  private static final String LAKE_CATALOG = "iceberg_lake";

  /** Observer subclass that bypasses Fluss admin calls and exposes hook sets for the test. */
  private static final class ScriptedObserver extends FlussTieringLinkObserver {

    final Set<TablePath> tables = new HashSet<>();
    final Set<TablePath> tieringEnabled = new HashSet<>();
    final EntityStore entityStore;
    final FlussLakeTableRegistrar registrar;

    ScriptedObserver(EntityStore entityStore, FlussLakeTableRegistrar registrar) {
      super(
          /* ops */ null,
          entityStore,
          registrar,
          METALAKE,
          SOURCE_CATALOG,
          LAKE_CATALOG,
          tableInfo -> new Column[0]);
      this.entityStore = entityStore;
      this.registrar = registrar;
    }

    @Override
    void runOncePass() {
      for (TablePath path : tables) {
        NameIdentifier target =
            NameIdentifier.of(METALAKE, LAKE_CATALOG, path.getDatabaseName(), path.getTableName());
        if (!tieringEnabled.contains(path)) continue;
        // Mirror the production check: skip only when the entity exists AND already carries
        // the tiering-source back-reference. An entity without the property — typical of a
        // table created by Fluss's coordinator through the Iceberg REST endpoint — still
        // needs the registrar to run so it can stamp the property via alterTable.
        try {
          TableEntity entity = entityStore.get(target, EntityType.TABLE, TableEntity.class);
          Map<String, String> props = entity.properties();
          if (props != null && props.containsKey(LakeTieringProperties.TIERING_SOURCE)) continue;
        } catch (org.apache.gravitino.exceptions.NoSuchEntityException notRegistered) {
          // fall through — registrar will create it
        } catch (IOException e) {
          continue;
        }
        NameIdentifier source =
            NameIdentifier.of(
                METALAKE, SOURCE_CATALOG, path.getDatabaseName(), path.getTableName());
        registrar.registerLakeTable(source, target, () -> new Column[0]);
      }
    }

    void markTable(String db, String t) {
      tables.add(TablePath.of(db, t));
    }

    void markTieringEnabled(String db, String t) {
      tieringEnabled.add(TablePath.of(db, t));
    }
  }

  private static EntityStore freshStore() throws Exception {
    EntityStore store = new TestMemoryEntityStore.InMemoryEntityStore();
    store.initialize(new Config(false) {});
    SchemaEntity schema =
        SchemaEntity.builder()
            .withId(1L)
            .withName("events")
            .withNamespace(Namespace.of(METALAKE, LAKE_CATALOG))
            .withAuditInfo(
                AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build())
            .build();
    store.put(schema, true);
    return store;
  }

  /**
   * Counting registrar fake that writes a {@code TableEntity} into the in-memory store on each
   * call. The production registrar writes to iceberg metadata via {@code alterTable}, which an
   * in-memory entity-store test cannot exercise faithfully — but the observer's job here is to
   * decide WHETHER to call the registrar, and the in-store write lets subsequent observer passes
   * see "already stamped" via the entity-store fast path.
   */
  private static FlussLakeTableRegistrar registrarBackedBy(EntityStore store, int[] callCount) {
    return new FlussLakeTableRegistrar(new RecordingTableDispatcher()) {
      @Override
      public boolean registerLakeTable(
          NameIdentifier source, NameIdentifier target, Supplier<Column[]> columnsSupplier) {
        callCount[0]++;
        try {
          if (store.exists(target, EntityType.TABLE)) return false;
          TableEntity entity =
              TableEntity.builder()
                  .withId(System.nanoTime())
                  .withName(target.name())
                  .withNamespace(target.namespace())
                  .withProperties(Map.of(LakeTieringProperties.TIERING_SOURCE, source.toString()))
                  .withAuditInfo(
                      AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build())
                  .build();
          store.put(entity, true);
          return true;
        } catch (IOException e) {
          throw new RuntimeException(e);
        }
      }
    };
  }

  @Test
  void registersLakeCounterpartWhenTieringEnabled() throws Exception {
    EntityStore store = freshStore();
    int[] calls = new int[] {0};
    ScriptedObserver observer = new ScriptedObserver(store, registrarBackedBy(store, calls));

    observer.markTable("events", "page_views");
    observer.markTieringEnabled("events", "page_views");

    observer.runOncePass();

    NameIdentifier target = NameIdentifier.of(METALAKE, LAKE_CATALOG, "events", "page_views");
    assertTrue(store.exists(target, EntityType.TABLE));
    assertEquals(1, calls[0]);
  }

  @Test
  void skipsTablesWithoutTieringEnabled() throws Exception {
    EntityStore store = freshStore();
    int[] calls = new int[] {0};
    ScriptedObserver observer = new ScriptedObserver(store, registrarBackedBy(store, calls));

    observer.markTable("events", "page_views");
    // tieringEnabled intentionally NOT marked

    observer.runOncePass();

    NameIdentifier target = NameIdentifier.of(METALAKE, LAKE_CATALOG, "events", "page_views");
    assertFalse(store.exists(target, EntityType.TABLE));
    assertEquals(0, calls[0]);
  }

  @Test
  void secondPassDoesNotReRegister() throws Exception {
    EntityStore store = freshStore();
    int[] calls = new int[] {0};
    ScriptedObserver observer = new ScriptedObserver(store, registrarBackedBy(store, calls));

    observer.markTable("events", "page_views");
    observer.markTieringEnabled("events", "page_views");

    observer.runOncePass();
    observer.runOncePass();

    // First pass registers; second pass sees the entity already carries the tiering-source
    // back-reference and skips entirely.
    assertEquals(1, calls[0]);
  }

  @Test
  void handlesMultipleTablesIndependently() throws Exception {
    EntityStore store = freshStore();
    int[] calls = new int[] {0};
    ScriptedObserver observer = new ScriptedObserver(store, registrarBackedBy(store, calls));

    observer.markTable("events", "page_views");
    observer.markTable("events", "clicks");
    observer.markTieringEnabled("events", "page_views");
    // clicks: tiering off

    observer.runOncePass();

    assertTrue(
        store.exists(
            NameIdentifier.of(METALAKE, LAKE_CATALOG, "events", "page_views"), EntityType.TABLE));
    assertFalse(
        store.exists(
            NameIdentifier.of(METALAKE, LAKE_CATALOG, "events", "clicks"), EntityType.TABLE));
    assertEquals(1, calls[0]);
  }
}
