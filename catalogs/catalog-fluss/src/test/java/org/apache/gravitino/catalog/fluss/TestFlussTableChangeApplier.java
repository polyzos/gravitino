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
package org.apache.gravitino.catalog.fluss;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.types.Types;
import org.junit.jupiter.api.Test;

/** Unit tests for {@link FlussTableChangeApplier}. Pure logic — no Fluss server required. */
public class TestFlussTableChangeApplier {

  @Test
  public void testRejectsRenameTable() {
    assertThrows(
        UnsupportedOperationException.class,
        () -> FlussTableChangeApplier.validate(TableChange.rename("new_name")));
  }

  @Test
  public void testRejectsUpdateComment() {
    assertThrows(
        UnsupportedOperationException.class,
        () -> FlussTableChangeApplier.validate(TableChange.updateComment("new comment")));
  }

  @Test
  public void testRejectsNonNullableAddColumn() {
    TableChange c = TableChange.addColumn(new String[] {"x"}, Types.IntegerType.get(), false);
    assertThrows(IllegalArgumentException.class, () -> FlussTableChangeApplier.validate(c));
  }

  @Test
  public void testAcceptsNullableAddColumnAtDefaultPosition() {
    TableChange c = TableChange.addColumn(new String[] {"x"}, Types.IntegerType.get(), true);
    assertDoesNotThrow(() -> FlussTableChangeApplier.validate(c));
  }

  @Test
  public void testRejectsAddColumnAtNonDefaultPosition() {
    TableChange c =
        TableChange.addColumn(
            new String[] {"x"},
            Types.IntegerType.get(),
            null,
            TableChange.ColumnPosition.first(),
            true);
    assertThrows(IllegalArgumentException.class, () -> FlussTableChangeApplier.validate(c));
  }

  @Test
  public void testRejectsDeleteColumn() {
    TableChange c = TableChange.deleteColumn(new String[] {"x"}, true);
    assertThrows(UnsupportedOperationException.class, () -> FlussTableChangeApplier.validate(c));
  }

  @Test
  public void testRejectsRenameColumn() {
    TableChange c = TableChange.renameColumn(new String[] {"x"}, "y");
    assertThrows(UnsupportedOperationException.class, () -> FlussTableChangeApplier.validate(c));
  }

  @Test
  public void testRejectsUpdateColumnType() {
    TableChange c = TableChange.updateColumnType(new String[] {"x"}, Types.LongType.get());
    assertThrows(UnsupportedOperationException.class, () -> FlussTableChangeApplier.validate(c));
  }

  @Test
  public void testAcceptsAlterableSetProperty() {
    TableChange c = TableChange.setProperty(FlussPropertyKeys.TABLE_DATALAKE_ENABLED, "true");
    assertDoesNotThrow(() -> FlussTableChangeApplier.validate(c));
  }

  @Test
  public void testRejectsImmutableSetProperty() {
    TableChange c = TableChange.setProperty("bucket.num", "32");
    assertThrows(IllegalArgumentException.class, () -> FlussTableChangeApplier.validate(c));
  }

  @Test
  public void testAcceptsAlterableRemoveProperty() {
    TableChange c = TableChange.removeProperty(FlussPropertyKeys.TABLE_STATISTICS_COLUMNS);
    assertDoesNotThrow(() -> FlussTableChangeApplier.validate(c));
  }

  @Test
  public void testRejectsImmutableRemoveProperty() {
    TableChange c = TableChange.removeProperty("bucket.num");
    assertThrows(IllegalArgumentException.class, () -> FlussTableChangeApplier.validate(c));
  }
}
