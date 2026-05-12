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

import com.google.common.collect.ImmutableSet;
import java.util.Set;
import org.apache.gravitino.rel.TableChange;

/**
 * Filters Gravitino {@link TableChange}s into Fluss-compatible operations. Anything outside the
 * policy below is rejected at the adapter boundary (Phase 1 alter matrix).
 */
public final class FlussTableChangeApplier {
  private static final Set<String> ALTERABLE_TABLE_OPTIONS =
      ImmutableSet.of(
          FlussPropertyKeys.TABLE_DATALAKE_ENABLED,
          FlussPropertyKeys.TABLE_DATALAKE_FRESHNESS,
          FlussPropertyKeys.TABLE_DATALAKE_AUTO_COMPACTION,
          FlussPropertyKeys.TABLE_LOG_TIERED_LOCAL_SEGMENTS,
          FlussPropertyKeys.TABLE_AUTO_PARTITION_NUM_RETENTION,
          FlussPropertyKeys.TABLE_STATISTICS_COLUMNS);

  private FlussTableChangeApplier() {}

  /** Validate; throws if any change is not supported in Fluss 0.9. */
  public static void validate(TableChange... changes) {
    for (TableChange c : changes) {
      if (c instanceof TableChange.RenameTable) {
        throw new UnsupportedOperationException("Fluss has no rename API");
      }
      if (c instanceof TableChange.UpdateComment) {
        throw new UnsupportedOperationException("Fluss does not expose comment update");
      }
      if (c instanceof TableChange.AddColumn) {
        TableChange.AddColumn add = (TableChange.AddColumn) c;
        if (!add.isNullable()) {
          throw new IllegalArgumentException("Fluss only accepts nullable AddColumn");
        }
        if (add.getPosition() != null && !(add.getPosition() instanceof TableChange.Default)) {
          throw new IllegalArgumentException("Fluss only accepts AddColumn at last position");
        }
      }
      if (c instanceof TableChange.DeleteColumn
          || c instanceof TableChange.RenameColumn
          || c instanceof TableChange.UpdateColumnType
          || c instanceof TableChange.UpdateColumnPosition
          || c instanceof TableChange.UpdateColumnDefaultValue
          || c instanceof TableChange.UpdateColumnNullability
          || c instanceof TableChange.UpdateColumnAutoIncrement
          || c instanceof TableChange.UpdateColumnComment) {
        throw new UnsupportedOperationException(
            "Fluss does not support modifying existing columns: " + c.getClass().getSimpleName());
      }
      if (c instanceof TableChange.AddIndex || c instanceof TableChange.DeleteIndex) {
        throw new UnsupportedOperationException("Indexes are creation-time only in Fluss");
      }
      if (c instanceof TableChange.SetProperty) {
        TableChange.SetProperty sp = (TableChange.SetProperty) c;
        if (!ALTERABLE_TABLE_OPTIONS.contains(sp.getProperty())) {
          throw new IllegalArgumentException(
              "Property " + sp.getProperty() + " is not in the Fluss alterable allow-list");
        }
      }
      if (c instanceof TableChange.RemoveProperty) {
        TableChange.RemoveProperty rp = (TableChange.RemoveProperty) c;
        if (!ALTERABLE_TABLE_OPTIONS.contains(rp.getProperty())) {
          throw new IllegalArgumentException(
              "Property " + rp.getProperty() + " is not in the Fluss alterable allow-list");
        }
      }
    }
  }
}
