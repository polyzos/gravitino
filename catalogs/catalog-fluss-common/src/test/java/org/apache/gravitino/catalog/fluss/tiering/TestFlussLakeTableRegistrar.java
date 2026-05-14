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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.exceptions.TableAlreadyExistsException;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.types.Types;
import org.junit.jupiter.api.Test;

class TestFlussLakeTableRegistrar {

  private static final NameIdentifier SOURCE =
      NameIdentifier.of("fluss_streaming", "events", "page_views");
  private static final NameIdentifier TARGET =
      NameIdentifier.of("iceberg_lake", "events", "page_views");

  @Test
  void firstCallCreatesTableAndCarriesTierSourceProperty() {
    RecordingTableDispatcher tables = new RecordingTableDispatcher();
    FlussLakeTableRegistrar registrar = new FlussLakeTableRegistrar(tables);

    boolean created =
        registrar.registerLakeTable(
            new FlussTieringLink(SOURCE, TARGET, FlussTieringLink.State.PENDING, Instant.now()),
            () -> columns());

    assertTrue(created);
    assertEquals(1, tables.callCount);
    assertEquals(TARGET, tables.lastIdent);
    assertNotNull(tables.lastProperties);
    assertEquals(
        SOURCE.toString(),
        tables.lastProperties.get(FlussLakeTableRegistrar.TIERING_SOURCE_PROPERTY));
    assertTrue(tables.lastComment.contains(SOURCE.toString()));
  }

  @Test
  void duplicateCreateIsTreatedAsIdempotent() {
    RecordingTableDispatcher tables = new RecordingTableDispatcher();
    tables.failNextWith = new TableAlreadyExistsException("already exists");
    FlussLakeTableRegistrar registrar = new FlussLakeTableRegistrar(tables);

    boolean created =
        registrar.registerLakeTable(
            new FlussTieringLink(SOURCE, TARGET, FlussTieringLink.State.PENDING, Instant.now()),
            () -> columns());

    assertFalse(created);
  }

  @Test
  void columnsSupplierIsInvokedExactlyOnce() {
    RecordingTableDispatcher tables = new RecordingTableDispatcher();
    FlussLakeTableRegistrar registrar = new FlussLakeTableRegistrar(tables);
    int[] invocations = new int[] {0};

    registrar.registerLakeTable(
        new FlussTieringLink(SOURCE, TARGET, FlussTieringLink.State.PENDING, Instant.now()),
        () -> {
          invocations[0]++;
          return columns();
        });

    assertEquals(1, invocations[0]);
  }

  @Test
  void rejectsNullLink() {
    FlussLakeTableRegistrar registrar = new FlussLakeTableRegistrar(new RecordingTableDispatcher());
    assertThrows(
        NullPointerException.class, () -> registrar.registerLakeTable(null, this::columns));
  }

  @Test
  void rejectsNullColumnsSupplier() {
    FlussLakeTableRegistrar registrar = new FlussLakeTableRegistrar(new RecordingTableDispatcher());
    assertThrows(
        NullPointerException.class,
        () ->
            registrar.registerLakeTable(
                new FlussTieringLink(SOURCE, TARGET, FlussTieringLink.State.PENDING, Instant.now()),
                null));
  }

  @Test
  void constructorRejectsNullDispatcher() {
    assertThrows(NullPointerException.class, () -> new FlussLakeTableRegistrar(null));
  }

  private Column[] columns() {
    return new Column[] {Column.of("id", Types.LongType.get(), "primary id")};
  }
}
