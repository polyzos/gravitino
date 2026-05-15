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

import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.types.Types;
import org.junit.jupiter.api.Test;

class TestFlussLakeTableRegistrar {

  private static final NameIdentifier SOURCE =
      NameIdentifier.of("prod", "fluss_streaming", "events", "page_views");
  private static final NameIdentifier TARGET =
      NameIdentifier.of("prod", "iceberg_lake", "events", "page_views");

  @Test
  void stampsTieringSourcePropertyViaAlterTable() {
    RecordingTableDispatcher tables = new RecordingTableDispatcher();
    FlussLakeTableRegistrar registrar = new FlussLakeTableRegistrar(tables);

    boolean stamped = registrar.registerLakeTable(SOURCE, TARGET, this::columns);

    assertTrue(stamped);
    assertEquals(1, tables.alterCallCount);
    assertEquals(TARGET, tables.lastAlterIdent);
    assertNotNull(tables.lastAlterChanges);
    assertEquals(1, tables.lastAlterChanges.length);
    TableChange.SetProperty setProp = (TableChange.SetProperty) tables.lastAlterChanges[0];
    assertEquals(FlussLakeTableRegistrar.TIERING_SOURCE_PROPERTY, setProp.getProperty());
    assertEquals(SOURCE.toString(), setProp.getValue());
  }

  @Test
  void returnsFalseWhenLakeTableIsMissing() {
    RecordingTableDispatcher tables = new RecordingTableDispatcher();
    tables.alterNextWith = new NoSuchTableException("missing");
    FlussLakeTableRegistrar registrar = new FlussLakeTableRegistrar(tables);

    assertFalse(registrar.registerLakeTable(SOURCE, TARGET, this::columns));
  }

  @Test
  void rejectsNullSource() {
    FlussLakeTableRegistrar registrar = new FlussLakeTableRegistrar(new RecordingTableDispatcher());
    assertThrows(
        NullPointerException.class, () -> registrar.registerLakeTable(null, TARGET, this::columns));
  }

  @Test
  void rejectsNullTarget() {
    FlussLakeTableRegistrar registrar = new FlussLakeTableRegistrar(new RecordingTableDispatcher());
    assertThrows(
        NullPointerException.class, () -> registrar.registerLakeTable(SOURCE, null, this::columns));
  }

  @Test
  void rejectsNullColumnsSupplier() {
    FlussLakeTableRegistrar registrar = new FlussLakeTableRegistrar(new RecordingTableDispatcher());
    assertThrows(
        NullPointerException.class, () -> registrar.registerLakeTable(SOURCE, TARGET, null));
  }

  @Test
  void constructorRejectsNullDispatcher() {
    assertThrows(NullPointerException.class, () -> new FlussLakeTableRegistrar(null));
  }

  private Column[] columns() {
    return new Column[] {Column.of("id", Types.LongType.get(), "primary id")};
  }
}
