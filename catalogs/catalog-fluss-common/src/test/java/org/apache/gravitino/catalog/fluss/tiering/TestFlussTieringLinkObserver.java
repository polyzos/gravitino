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

import java.util.HashSet;
import java.util.Set;
import org.apache.fluss.metadata.TablePath;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.catalog.fluss.FlussConnectorOps;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.types.Types;
import org.junit.jupiter.api.Test;

class TestFlussTieringLinkObserver {

  private static final NameIdentifier SOURCE_A =
      NameIdentifier.of("fluss_streaming", "events", "page_views");
  private static final NameIdentifier TARGET_A =
      NameIdentifier.of("iceberg_lake", "events", "page_views");
  private static final NameIdentifier SOURCE_B =
      NameIdentifier.of("fluss_streaming", "events", "clicks");
  private static final NameIdentifier TARGET_B =
      NameIdentifier.of("iceberg_lake", "events", "clicks");

  /**
   * Observer subclass that bypasses {@link FlussConnectorOps#withAdmin} by overriding {@link
   * FlussTieringLinkObserver#snapshotReady}. Lets the test drive activation deterministically
   * without a live Fluss admin.
   */
  private static final class ScriptedObserver extends FlussTieringLinkObserver {

    private final Set<NameIdentifier> ready = new HashSet<>();

    ScriptedObserver(
        FlussTieringLinkStore store,
        FlussLakeTableRegistrar registrar,
        SchemaResolver schemaResolver) {
      // Pass a null FlussConnectorOps — the overridden snapshotReady never touches it.
      super(/* ops */ null, store, registrar, schemaResolver);
    }

    void markReady(NameIdentifier id) {
      ready.add(id);
    }

    @Override
    boolean snapshotReady(NameIdentifier source) {
      return ready.contains(source);
    }
  }

  @Test
  void pendingLinkWithReadySnapshotTransitionsToActive() {
    InMemoryFlussTieringLinkStore store = new InMemoryFlussTieringLinkStore();
    store.upsertPending(SOURCE_A, TARGET_A);

    RecordingTableDispatcher tables = new RecordingTableDispatcher();
    FlussLakeTableRegistrar registrar = new FlussLakeTableRegistrar(tables);

    ScriptedObserver observer = new ScriptedObserver(store, registrar, source -> columns());
    observer.markReady(SOURCE_A);

    observer.runOncePass();

    assertEquals(FlussTieringLink.State.ACTIVE, store.loadBySource(SOURCE_A).orElseThrow().state());
    assertEquals(1, tables.callCount);
    assertEquals(TARGET_A, tables.lastIdent);
  }

  @Test
  void pendingLinkWithoutReadySnapshotStaysPending() {
    InMemoryFlussTieringLinkStore store = new InMemoryFlussTieringLinkStore();
    store.upsertPending(SOURCE_A, TARGET_A);

    RecordingTableDispatcher tables = new RecordingTableDispatcher();
    FlussLakeTableRegistrar registrar = new FlussLakeTableRegistrar(tables);

    ScriptedObserver observer = new ScriptedObserver(store, registrar, source -> columns());
    // SOURCE_A is NOT marked ready.

    observer.runOncePass();

    assertEquals(
        FlussTieringLink.State.PENDING, store.loadBySource(SOURCE_A).orElseThrow().state());
    assertEquals(0, tables.callCount);
  }

  @Test
  void onlyReadyLinksAreActivatedInMixedBatch() {
    InMemoryFlussTieringLinkStore store = new InMemoryFlussTieringLinkStore();
    store.upsertPending(SOURCE_A, TARGET_A);
    store.upsertPending(SOURCE_B, TARGET_B);

    RecordingTableDispatcher tables = new RecordingTableDispatcher();
    FlussLakeTableRegistrar registrar = new FlussLakeTableRegistrar(tables);

    ScriptedObserver observer = new ScriptedObserver(store, registrar, source -> columns());
    observer.markReady(SOURCE_A);

    observer.runOncePass();

    assertEquals(FlussTieringLink.State.ACTIVE, store.loadBySource(SOURCE_A).orElseThrow().state());
    assertEquals(
        FlussTieringLink.State.PENDING, store.loadBySource(SOURCE_B).orElseThrow().state());
    assertEquals(1, tables.callCount);
  }

  @Test
  void registrarFailureDoesNotAbortRemainingLinks() {
    InMemoryFlussTieringLinkStore store = new InMemoryFlussTieringLinkStore();
    store.upsertPending(SOURCE_A, TARGET_A);
    store.upsertPending(SOURCE_B, TARGET_B);

    // First call throws; second call records as normal.
    final int[] callCount = new int[] {0};
    FlussLakeTableRegistrar registrar =
        new FlussLakeTableRegistrar(new RecordingTableDispatcher()) {
          @Override
          public boolean registerLakeTable(
              FlussTieringLink link, java.util.function.Supplier<Column[]> columnsSupplier) {
            callCount[0]++;
            if (callCount[0] == 1) {
              throw new RuntimeException("transient registrar failure");
            }
            return super.registerLakeTable(link, columnsSupplier);
          }
        };

    ScriptedObserver observer = new ScriptedObserver(store, registrar, source -> columns());
    observer.markReady(SOURCE_A);
    observer.markReady(SOURCE_B);

    observer.runOncePass();

    // SOURCE_A failed and stays PENDING; SOURCE_B succeeded and is ACTIVE.
    FlussTieringLink.State a = store.loadBySource(SOURCE_A).orElseThrow().state();
    FlussTieringLink.State b = store.loadBySource(SOURCE_B).orElseThrow().state();
    // Order across links is not strictly defined by listByState, so accept either ordering as long
    // as exactly one transitioned.
    assertEquals(
        1,
        (a == FlussTieringLink.State.ACTIVE ? 1 : 0) + (b == FlussTieringLink.State.ACTIVE ? 1 : 0),
        "Exactly one of the two links must be ACTIVE; got " + a + " / " + b);
  }

  @Test
  void detachedLinksAreNeverActivated() {
    InMemoryFlussTieringLinkStore store = new InMemoryFlussTieringLinkStore();
    store.upsertPending(SOURCE_A, TARGET_A);
    store.detach(SOURCE_A);

    RecordingTableDispatcher tables = new RecordingTableDispatcher();
    FlussLakeTableRegistrar registrar = new FlussLakeTableRegistrar(tables);

    ScriptedObserver observer = new ScriptedObserver(store, registrar, source -> columns());
    observer.markReady(SOURCE_A);

    observer.runOncePass();

    assertEquals(
        FlussTieringLink.State.DETACHED, store.loadBySource(SOURCE_A).orElseThrow().state());
    assertEquals(0, tables.callCount, "detached links must not be re-registered");
  }

  @Test
  void toFlussPathProjectsCorrectly() {
    TablePath path = FlussTieringLinkObserver.toFlussPath(SOURCE_A);
    assertEquals("events", path.getDatabaseName());
    assertEquals("page_views", path.getTableName());
  }

  private static Column[] columns() {
    return new Column[] {Column.of("id", Types.LongType.get(), "id")};
  }
}
