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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.apache.gravitino.NameIdentifier;
import org.junit.jupiter.api.Test;

class TestLakeTieringRef {

  private static final NameIdentifier SOURCE =
      NameIdentifier.of("fluss_streaming", "events", "page_views");

  @Test
  void accessorsReturnConstructorArgs() {
    LakeTieringRef ref = new LakeTieringRef(SOURCE, "fluss_streaming", LakeTieringRef.State.ACTIVE);
    assertEquals(SOURCE, ref.source());
    assertEquals("fluss_streaming", ref.sourceCatalogName());
    assertEquals(LakeTieringRef.State.ACTIVE, ref.state());
  }

  @Test
  void equalityIsValueBased() {
    LakeTieringRef a = new LakeTieringRef(SOURCE, "fluss_streaming", LakeTieringRef.State.ACTIVE);
    LakeTieringRef b = new LakeTieringRef(SOURCE, "fluss_streaming", LakeTieringRef.State.ACTIVE);
    LakeTieringRef c = new LakeTieringRef(SOURCE, "fluss_streaming", LakeTieringRef.State.PENDING);
    assertEquals(a, b);
    assertEquals(a.hashCode(), b.hashCode());
    assertNotEquals(a, c);
  }

  @Test
  void constructorRejectsNullSource() {
    assertThrows(
        NullPointerException.class,
        () -> new LakeTieringRef(null, "fluss_streaming", LakeTieringRef.State.ACTIVE));
  }

  @Test
  void constructorRejectsNullCatalogName() {
    assertThrows(
        NullPointerException.class,
        () -> new LakeTieringRef(SOURCE, null, LakeTieringRef.State.ACTIVE));
  }

  @Test
  void constructorRejectsNullState() {
    assertThrows(
        NullPointerException.class, () -> new LakeTieringRef(SOURCE, "fluss_streaming", null));
  }
}
