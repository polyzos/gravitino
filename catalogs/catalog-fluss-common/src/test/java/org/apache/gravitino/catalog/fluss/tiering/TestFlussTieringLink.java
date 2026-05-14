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
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.time.Instant;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.tiering.LakeTieringRef;
import org.junit.jupiter.api.Test;

class TestFlussTieringLink {

  private static final NameIdentifier SOURCE =
      NameIdentifier.of("fluss_streaming", "events", "page_views");
  private static final NameIdentifier TARGET =
      NameIdentifier.of("iceberg_lake", "events", "page_views");
  private static final Instant T0 = Instant.parse("2026-05-14T00:00:00Z");

  @Test
  void withStateProducesNewInstance() {
    FlussTieringLink pending =
        new FlussTieringLink(SOURCE, TARGET, FlussTieringLink.State.PENDING, T0);
    FlussTieringLink active = pending.withState(FlussTieringLink.State.ACTIVE);

    assertNotSame(pending, active);
    assertEquals(FlussTieringLink.State.PENDING, pending.state());
    assertEquals(FlussTieringLink.State.ACTIVE, active.state());
    assertEquals(pending.source(), active.source());
    assertEquals(pending.target(), active.target());
  }

  @Test
  void withStateRefreshesTimestamp() {
    FlussTieringLink old = new FlussTieringLink(SOURCE, TARGET, FlussTieringLink.State.PENDING, T0);
    FlussTieringLink renewed = old.withState(FlussTieringLink.State.ACTIVE);
    // The renewed instance must carry a wall-clock timestamp newer than the synthetic T0.
    assertNotEquals(T0, renewed.updatedAt());
  }

  @Test
  void toRefMapsSourceCatalogAndState() {
    FlussTieringLink link = new FlussTieringLink(SOURCE, TARGET, FlussTieringLink.State.ACTIVE, T0);
    LakeTieringRef ref = link.toRef();

    assertEquals(SOURCE, ref.source());
    assertEquals("fluss_streaming", ref.sourceCatalogName());
    assertEquals(LakeTieringRef.State.ACTIVE, ref.state());
  }

  @Test
  void toRefMapsPendingState() {
    FlussTieringLink link =
        new FlussTieringLink(SOURCE, TARGET, FlussTieringLink.State.PENDING, T0);
    assertEquals(LakeTieringRef.State.PENDING, link.toRef().state());
  }

  @Test
  void toRefMapsDetachedState() {
    FlussTieringLink link =
        new FlussTieringLink(SOURCE, TARGET, FlussTieringLink.State.DETACHED, T0);
    assertEquals(LakeTieringRef.State.DETACHED, link.toRef().state());
  }

  @Test
  void equalityIsValueBased() {
    FlussTieringLink a = new FlussTieringLink(SOURCE, TARGET, FlussTieringLink.State.ACTIVE, T0);
    FlussTieringLink b = new FlussTieringLink(SOURCE, TARGET, FlussTieringLink.State.ACTIVE, T0);
    FlussTieringLink c = new FlussTieringLink(SOURCE, TARGET, FlussTieringLink.State.PENDING, T0);
    assertEquals(a, b);
    assertEquals(a.hashCode(), b.hashCode());
    assertNotEquals(a, c);
    assertSame(a.source(), a.source()); // accessor returns the same reference for value identity
  }
}
