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

import java.util.Optional;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.tiering.LakeTieringRef;
import org.junit.jupiter.api.Test;

class TestFlussLakeTieringIndex {

  private static final NameIdentifier SOURCE =
      NameIdentifier.of("fluss_streaming", "events", "page_views");
  private static final NameIdentifier TARGET =
      NameIdentifier.of("iceberg_lake", "events", "page_views");

  @Test
  void unknownTargetReturnsEmpty() {
    FlussLakeTieringIndex index = new FlussLakeTieringIndex(new InMemoryFlussTieringLinkStore());
    assertFalse(index.findByLakeTarget(TARGET).isPresent());
  }

  @Test
  void knownTargetReturnsProjectedRef() {
    InMemoryFlussTieringLinkStore store = new InMemoryFlussTieringLinkStore();
    store.upsertPending(SOURCE, TARGET);
    store.activate(SOURCE);

    FlussLakeTieringIndex index = new FlussLakeTieringIndex(store);
    Optional<LakeTieringRef> ref = index.findByLakeTarget(TARGET);

    assertEquals(SOURCE, ref.orElseThrow().source());
    assertEquals("fluss_streaming", ref.orElseThrow().sourceCatalogName());
    assertEquals(LakeTieringRef.State.ACTIVE, ref.orElseThrow().state());
  }

  @Test
  void pendingTargetIsReturnedWithPendingState() {
    InMemoryFlussTieringLinkStore store = new InMemoryFlussTieringLinkStore();
    store.upsertPending(SOURCE, TARGET);

    FlussLakeTieringIndex index = new FlussLakeTieringIndex(store);
    assertEquals(
        LakeTieringRef.State.PENDING, index.findByLakeTarget(TARGET).orElseThrow().state());
  }

  @Test
  void detachedTargetIsReturnedWithDetachedState() {
    InMemoryFlussTieringLinkStore store = new InMemoryFlussTieringLinkStore();
    store.upsertPending(SOURCE, TARGET);
    store.detach(SOURCE);

    FlussLakeTieringIndex index = new FlussLakeTieringIndex(store);
    assertEquals(
        LakeTieringRef.State.DETACHED, index.findByLakeTarget(TARGET).orElseThrow().state());
  }

  @Test
  void constructorRejectsNullStore() {
    assertThrows(NullPointerException.class, () -> new FlussLakeTieringIndex(null));
  }
}
