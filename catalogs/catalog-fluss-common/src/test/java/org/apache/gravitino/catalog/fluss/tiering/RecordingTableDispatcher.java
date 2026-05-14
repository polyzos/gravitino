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
import org.apache.gravitino.exceptions.TableAlreadyExistsException;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.expressions.distributions.Distribution;
import org.apache.gravitino.rel.expressions.sorts.SortOrder;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.indexes.Index;

/**
 * Minimal {@link TableDispatcher} fake that records the arguments passed to {@code createTable}.
 * Every other method throws {@link UnsupportedOperationException} because {@link
 * FlussLakeTableRegistrar} only calls {@code createTable}.
 */
final class RecordingTableDispatcher implements TableDispatcher {

  int callCount;
  NameIdentifier lastIdent;
  String lastComment;
  Map<String, String> lastProperties;

  /** If set, the next {@code createTable} call throws this exception instead of recording. */
  TableAlreadyExistsException failNextWith;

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
    if (failNextWith != null) {
      TableAlreadyExistsException err = failNextWith;
      failNextWith = null;
      throw err;
    }
    callCount++;
    lastIdent = ident;
    lastComment = comment;
    lastProperties = properties;
    return null; // FlussLakeTableRegistrar ignores the return value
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
    throw new UnsupportedOperationException();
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
