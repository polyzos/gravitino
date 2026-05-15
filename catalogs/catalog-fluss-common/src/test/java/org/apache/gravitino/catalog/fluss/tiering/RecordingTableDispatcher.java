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

import java.util.Map;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.catalog.TableDispatcher;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.expressions.distributions.Distribution;
import org.apache.gravitino.rel.expressions.sorts.SortOrder;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.indexes.Index;

/**
 * Minimal {@link TableDispatcher} fake that records the arguments passed to {@code alterTable}.
 * Every other method throws {@link UnsupportedOperationException} because {@link
 * FlussLakeTableRegistrar} only calls {@code alterTable}.
 */
final class RecordingTableDispatcher implements TableDispatcher {

  int alterCallCount;
  NameIdentifier lastAlterIdent;
  TableChange[] lastAlterChanges;

  /** If set, the next {@code alterTable} call throws this exception instead of recording. */
  NoSuchTableException alterNextWith;

  @Override
  public Table createTable(
      NameIdentifier ident,
      Column[] columns,
      String comment,
      Map<String, String> properties,
      Transform[] partitions,
      Distribution distribution,
      SortOrder[] sortOrders,
      Index[] indexes) {
    throw new UnsupportedOperationException();
  }

  @Override
  public NameIdentifier[] listTables(Namespace namespace) {
    throw new UnsupportedOperationException();
  }

  @Override
  public Table loadTable(NameIdentifier ident) throws NoSuchTableException {
    throw new UnsupportedOperationException();
  }

  @Override
  public Table alterTable(NameIdentifier ident, TableChange... changes) {
    if (alterNextWith != null) {
      NoSuchTableException err = alterNextWith;
      alterNextWith = null;
      throw err;
    }
    alterCallCount++;
    lastAlterIdent = ident;
    lastAlterChanges = changes;
    return null;
  }

  @Override
  public boolean dropTable(NameIdentifier ident) {
    throw new UnsupportedOperationException();
  }

  @Override
  public boolean purgeTable(NameIdentifier ident) {
    throw new UnsupportedOperationException();
  }
}
