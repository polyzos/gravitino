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

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import org.apache.gravitino.Config;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.TableEntity;
import org.apache.gravitino.storage.memory.TestMemoryEntityStore;
import org.junit.jupiter.api.Test;

/**
 * Pruned to cases that exercise behaviour unique to the entity-store-backed implementation —
 * specifically the lake back-reference two-hop lookup, the hinted-schemas scan mechanism, and
 * malformed-state tolerance. The behaviour shared with {@link InMemoryFlussTieringLinkStore} is
 * already covered by {@code TestInMemoryFlussTieringLinkStore} and is not duplicated here.
 *
 * <p>Uses Gravitino's existing {@link TestMemoryEntityStore.InMemoryEntityStore} (consumed via
 * {@code :core}'s {@code testArtifacts} configuration) so we exercise the real entity-store
 * contract rather than a hand-written fake.
 */
class TestEntityStoreFlussTieringLinkStore {

  private static final Namespace SOURCE_SCHEMA_NS =
      Namespace.of("metalake", "fluss_streaming", "events");
  private static final Namespace SOURCE_CATALOG_NS = Namespace.of("metalake", "fluss_streaming");

  private static final NameIdentifier SOURCE =
      NameIdentifier.of("metalake", "fluss_streaming", "events", "page_views");
  private static final NameIdentifier TARGET =
      NameIdentifier.of("metalake", "iceberg_lake", "events", "page_views");

  private static EntityStore freshStoreWithSourceTable() throws Exception {
    EntityStore store = new TestMemoryEntityStore.InMemoryEntityStore();
    store.initialize(new Config(false) {});
    store.put(buildTable(SOURCE, 1L, new HashMap<>()), false);
    return store;
  }

  private static TableEntity buildTable(NameIdentifier ident, long id, Map<String, String> props) {
    return TableEntity.builder()
        .withId(id)
        .withName(ident.name())
        .withNamespace(ident.namespace())
        .withProperties(props)
        .withAuditInfo(
            AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build())
        .build();
  }

  // ---- unique-to-entity-store behaviour ----

  @Test
  void loadByTargetResolvesViaLakeBackReference() throws Exception {
    EntityStore es = freshStoreWithSourceTable();
    EntityStoreFlussTieringLinkStore store =
        new EntityStoreFlussTieringLinkStore(es, SOURCE_CATALOG_NS);

    // ACTIVE: source carries target + state ACTIVE, target carries back-reference to source.
    store.upsertPending(SOURCE, TARGET);
    store.activate(SOURCE);
    Map<String, String> lakeProps = new HashMap<>();
    lakeProps.put(FlussLakeTableRegistrar.TIERING_SOURCE_PROPERTY, SOURCE.toString());
    es.put(buildTable(TARGET, 2L, lakeProps), false);

    FlussTieringLink link = store.loadByTarget(TARGET).orElseThrow();
    assertEquals(SOURCE, link.source());
    assertEquals(FlussTieringLink.State.ACTIVE, link.state());
  }

  @Test
  void loadByTargetReturnsEmptyWhenLakeTableMissing() throws Exception {
    EntityStore es = freshStoreWithSourceTable();
    EntityStoreFlussTieringLinkStore store =
        new EntityStoreFlussTieringLinkStore(es, SOURCE_CATALOG_NS);
    store.upsertPending(SOURCE, TARGET);
    // No lake table seeded — PENDING state.
    assertFalse(store.loadByTarget(TARGET).isPresent());
  }

  @Test
  void loadByTargetReturnsEmptyWhenLakeLacksBackReference() throws Exception {
    EntityStore es = freshStoreWithSourceTable();
    es.put(buildTable(TARGET, 2L, new HashMap<>()), false); // exists, no back-ref
    EntityStoreFlussTieringLinkStore store =
        new EntityStoreFlussTieringLinkStore(es, SOURCE_CATALOG_NS);
    assertFalse(store.loadByTarget(TARGET).isPresent());
  }

  @Test
  void listByStateHonoursHintedSchemas() throws Exception {
    EntityStore es = freshStoreWithSourceTable();
    NameIdentifier second = NameIdentifier.of("metalake", "fluss_streaming", "events", "clicks");
    NameIdentifier secondTarget = NameIdentifier.of("metalake", "iceberg_lake", "events", "clicks");
    es.put(buildTable(second, 3L, new HashMap<>()), false);

    EntityStoreFlussTieringLinkStore store =
        new EntityStoreFlussTieringLinkStore(es, SOURCE_CATALOG_NS);
    store.hintSchema(SOURCE_SCHEMA_NS);
    store.upsertPending(SOURCE, TARGET);
    store.upsertPending(second, secondTarget);
    store.activate(SOURCE);

    assertEquals(1, store.listByState(FlussTieringLink.State.ACTIVE).size());
    assertEquals(1, store.listByState(FlussTieringLink.State.PENDING).size());
    assertEquals(0, store.listByState(FlussTieringLink.State.DETACHED).size());

    // Without the hint, sweeps return nothing.
    EntityStoreFlussTieringLinkStore unhinted =
        new EntityStoreFlussTieringLinkStore(es, SOURCE_CATALOG_NS);
    assertTrue(unhinted.listByState(FlussTieringLink.State.PENDING).isEmpty());
  }

  @Test
  void malformedStateValueIsLoggedAndIgnored() throws Exception {
    Map<String, String> props = new HashMap<>();
    props.put(EntityStoreFlussTieringLinkStore.TIERING_TARGET_PROPERTY, TARGET.toString());
    props.put(EntityStoreFlussTieringLinkStore.TIERING_STATE_PROPERTY, "GARBAGE");
    EntityStore es = new TestMemoryEntityStore.InMemoryEntityStore();
    es.initialize(new Config(false) {});
    es.put(buildTable(SOURCE, 1L, props), false);

    EntityStoreFlussTieringLinkStore store =
        new EntityStoreFlussTieringLinkStore(es, SOURCE_CATALOG_NS);
    assertFalse(store.loadBySource(SOURCE).isPresent());
  }
}
