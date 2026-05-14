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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.gravitino.NameIdentifier;
import org.junit.jupiter.api.Test;

class TestInMemoryFlussTieringLinkStore {

  private static final NameIdentifier SOURCE =
      NameIdentifier.of("fluss_streaming", "events", "page_views");
  private static final NameIdentifier TARGET =
      NameIdentifier.of("iceberg_lake", "events", "page_views");
  private static final NameIdentifier OTHER_TARGET =
      NameIdentifier.of("paimon_lake", "events", "page_views");

  @Test
  void upsertPendingThenLoadBySource() {
    InMemoryFlussTieringLinkStore store = new InMemoryFlussTieringLinkStore();
    store.upsertPending(SOURCE, TARGET);

    FlussTieringLink link = store.loadBySource(SOURCE).orElseThrow();
    assertEquals(SOURCE, link.source());
    assertEquals(TARGET, link.target());
    assertEquals(FlussTieringLink.State.PENDING, link.state());
  }

  @Test
  void upsertPendingThenLoadByTarget() {
    InMemoryFlussTieringLinkStore store = new InMemoryFlussTieringLinkStore();
    store.upsertPending(SOURCE, TARGET);

    assertTrue(store.loadByTarget(TARGET).isPresent());
    assertFalse(store.loadByTarget(OTHER_TARGET).isPresent());
  }

  @Test
  void upsertReplacesPreviousTargetIndex() {
    InMemoryFlussTieringLinkStore store = new InMemoryFlussTieringLinkStore();
    store.upsertPending(SOURCE, TARGET);
    store.upsertPending(SOURCE, OTHER_TARGET); // retarget

    // The old target must no longer resolve, the new one must.
    assertFalse(store.loadByTarget(TARGET).isPresent());
    assertTrue(store.loadByTarget(OTHER_TARGET).isPresent());
  }

  @Test
  void activateTransitionsToActive() {
    InMemoryFlussTieringLinkStore store = new InMemoryFlussTieringLinkStore();
    store.upsertPending(SOURCE, TARGET);
    store.activate(SOURCE);

    FlussTieringLink link = store.loadBySource(SOURCE).orElseThrow();
    assertEquals(FlussTieringLink.State.ACTIVE, link.state());
    // The target index must reflect the new state too.
    assertEquals(FlussTieringLink.State.ACTIVE, store.loadByTarget(TARGET).orElseThrow().state());
  }

  @Test
  void activateIsIdempotent() {
    InMemoryFlussTieringLinkStore store = new InMemoryFlussTieringLinkStore();
    store.upsertPending(SOURCE, TARGET);
    store.activate(SOURCE);
    store.activate(SOURCE); // must not throw
    assertEquals(FlussTieringLink.State.ACTIVE, store.loadBySource(SOURCE).orElseThrow().state());
  }

  @Test
  void activateOnMissingSourceThrows() {
    InMemoryFlussTieringLinkStore store = new InMemoryFlussTieringLinkStore();
    assertThrows(IllegalStateException.class, () -> store.activate(SOURCE));
  }

  @Test
  void activateOnDetachedLinkThrows() {
    InMemoryFlussTieringLinkStore store = new InMemoryFlussTieringLinkStore();
    store.upsertPending(SOURCE, TARGET);
    store.detach(SOURCE);
    assertThrows(IllegalStateException.class, () -> store.activate(SOURCE));
  }

  @Test
  void detachIsIdempotentAndSafeOnUnknownSource() {
    InMemoryFlussTieringLinkStore store = new InMemoryFlussTieringLinkStore();
    store.detach(SOURCE); // no link yet — must not throw
    store.upsertPending(SOURCE, TARGET);
    store.detach(SOURCE);
    store.detach(SOURCE);
    assertEquals(FlussTieringLink.State.DETACHED, store.loadBySource(SOURCE).orElseThrow().state());
  }

  @Test
  void listByStateFiltersByState() {
    InMemoryFlussTieringLinkStore store = new InMemoryFlussTieringLinkStore();
    NameIdentifier src2 = NameIdentifier.of("fluss_streaming", "events", "clicks");
    NameIdentifier tgt2 = NameIdentifier.of("iceberg_lake", "events", "clicks");
    store.upsertPending(SOURCE, TARGET);
    store.upsertPending(src2, tgt2);
    store.activate(SOURCE);

    assertEquals(1, store.listByState(FlussTieringLink.State.ACTIVE).size());
    assertEquals(1, store.listByState(FlussTieringLink.State.PENDING).size());
    assertEquals(0, store.listByState(FlussTieringLink.State.DETACHED).size());
  }

  @Test
  void rejectsNullArguments() {
    InMemoryFlussTieringLinkStore store = new InMemoryFlussTieringLinkStore();
    assertThrows(NullPointerException.class, () -> store.loadBySource(null));
    assertThrows(NullPointerException.class, () -> store.loadByTarget(null));
    assertThrows(NullPointerException.class, () -> store.listByState(null));
    assertThrows(NullPointerException.class, () -> store.upsertPending(null, TARGET));
    assertThrows(NullPointerException.class, () -> store.upsertPending(SOURCE, null));
    assertThrows(NullPointerException.class, () -> store.activate(null));
    assertThrows(NullPointerException.class, () -> store.detach(null));
  }
}
