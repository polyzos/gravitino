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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.types.DataType;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.expressions.Expression;
import org.apache.gravitino.rel.expressions.NamedReference;
import org.apache.gravitino.rel.expressions.distributions.Distribution;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.expressions.transforms.Transforms;
import org.apache.gravitino.rel.indexes.Index;

/** Builders that translate Gravitino table metadata into Fluss table descriptors and changes. */
public final class FlussDescriptorBuilders {
  private FlussDescriptorBuilders() {}

  /** Build a {@link TableDescriptor} from Gravitino-side createTable arguments. */
  public static TableDescriptor buildTableDescriptor(
      Column[] columns,
      @Nullable String comment,
      @Nullable Map<String, String> properties,
      @Nullable Transform[] partitioning,
      @Nullable Distribution distribution,
      @Nullable Index[] indexes) {
    List<Schema.Column> schemaColumns = new ArrayList<>(columns.length);
    for (Column c : columns) {
      DataType type = FlussDataTypeConverter.toFluss(c.dataType()).copy(c.nullable());
      schemaColumns.add(new Schema.Column(c.name(), type, c.comment()));
    }
    Schema.Builder schemaBuilder = Schema.newBuilder().fromColumns(schemaColumns);
    if (indexes != null) {
      for (Index idx : indexes) {
        if (idx.type() == Index.IndexType.PRIMARY_KEY) {
          List<String> pkCols = new ArrayList<>();
          for (String[] field : idx.fieldNames()) {
            pkCols.add(field[0]);
          }
          schemaBuilder.primaryKey(pkCols);
        } else {
          // Fluss 0.9 only supports primary-key indexes. Reject everything else
          // explicitly (UNIQUE_KEY, future enum values) instead of silently
          // dropping — users would otherwise see a successful CREATE and a
          // missing index on read-back. Mirrors the loud rejection style used
          // for non-identity partitioning and non-HASH distribution.
          throw new IllegalArgumentException(
              "Fluss only supports PRIMARY_KEY indexes, got " + idx.type() + " on " + idx.name());
        }
      }
    }
    Schema schema = schemaBuilder.build();

    TableDescriptor.Builder builder = TableDescriptor.builder().schema(schema);
    if (comment != null) {
      builder.comment(comment);
    }
    if (properties != null && !properties.isEmpty()) {
      // Split properties between Fluss-engine-recognized table config (`table.*`)
      // and arbitrary user-defined custom properties. The engine reads keys like
      // table.datalake.enabled / table.datalake.freshness / table.replication.factor
      // ONLY from `properties(...)`. Anything dumped into `customProperties(...)` is
      // invisible to TableConfig.isDataLakeEnabled() and friends — which is why
      // before this split the tiering observer never saw any tier-enabled tables
      // even after a successful CREATE TABLE with table.datalake.enabled=true.
      Map<String, String> engineProps = new HashMap<>();
      Map<String, String> customProps = new HashMap<>();
      for (Map.Entry<String, String> e : properties.entrySet()) {
        if (e.getKey().startsWith("table.")) {
          engineProps.put(e.getKey(), e.getValue());
        } else {
          customProps.put(e.getKey(), e.getValue());
        }
      }
      if (!engineProps.isEmpty()) {
        builder.properties(engineProps);
      }
      if (!customProps.isEmpty()) {
        builder.customProperties(customProps);
      }
    }
    if (partitioning != null && partitioning.length > 0) {
      List<String> partCols = new ArrayList<>();
      for (Transform t : partitioning) {
        if (t instanceof Transforms.IdentityTransform) {
          partCols.add(((Transforms.IdentityTransform) t).fieldName()[0]);
        } else {
          throw new IllegalArgumentException(
              "Fluss only supports identity partitioning, got " + t.getClass().getSimpleName());
        }
      }
      builder.partitionedBy(partCols);
    }
    if (distribution != null) {
      List<String> bucketCols = new ArrayList<>();
      for (Expression expr : distribution.expressions()) {
        if (expr instanceof NamedReference) {
          bucketCols.add(((NamedReference) expr).fieldName()[0]);
        }
      }
      int number = distribution.number();
      builder.distributedBy(number <= 0 ? null : number, bucketCols);
    }
    return builder.build();
  }

  /** Translate Gravitino {@link org.apache.gravitino.rel.TableChange}s into Fluss table changes. */
  public static List<TableChange> toFlussChanges(org.apache.gravitino.rel.TableChange[] changes) {
    List<TableChange> out = new ArrayList<>(changes.length);
    for (org.apache.gravitino.rel.TableChange c : changes) {
      if (c instanceof org.apache.gravitino.rel.TableChange.AddColumn) {
        org.apache.gravitino.rel.TableChange.AddColumn add =
            (org.apache.gravitino.rel.TableChange.AddColumn) c;
        DataType type = FlussDataTypeConverter.toFluss(add.getDataType()).copy(add.isNullable());
        out.add(
            TableChange.addColumn(
                add.fieldName()[0], type, add.getComment(), TableChange.ColumnPosition.last()));
      } else if (c instanceof org.apache.gravitino.rel.TableChange.SetProperty) {
        org.apache.gravitino.rel.TableChange.SetProperty sp =
            (org.apache.gravitino.rel.TableChange.SetProperty) c;
        out.add(TableChange.set(sp.getProperty(), sp.getValue()));
      } else if (c instanceof org.apache.gravitino.rel.TableChange.RemoveProperty) {
        org.apache.gravitino.rel.TableChange.RemoveProperty rp =
            (org.apache.gravitino.rel.TableChange.RemoveProperty) c;
        out.add(TableChange.reset(rp.getProperty()));
      } else {
        throw new UnsupportedOperationException(
            "Unsupported TableChange: " + c.getClass().getSimpleName());
      }
    }
    return out;
  }
}
