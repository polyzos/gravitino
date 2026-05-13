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

package org.apache.gravitino.flink.connector.fluss;

import java.util.Optional;
import org.apache.flink.table.catalog.AbstractCatalog;
import org.apache.flink.table.factories.CatalogFactory;
import org.apache.flink.table.factories.Factory;
import org.apache.fluss.flink.catalog.FlinkCatalogFactory;
import org.apache.gravitino.flink.connector.PartitionConverter;
import org.apache.gravitino.flink.connector.SchemaAndTablePropertiesConverter;
import org.apache.gravitino.flink.connector.catalog.BaseCatalog;

/**
 * Thin wrapper around the native Fluss {@link org.apache.fluss.flink.catalog.FlinkCatalog}.
 * Gravitino owns metadata (auth, listing, CRUD); the wrapped catalog provides the runtime
 * read/write factory.
 */
public class GravitinoFlussCatalog extends BaseCatalog {

  private final AbstractCatalog flussCatalog;

  /**
   * Constructs the Gravitino-Fluss catalog wrapper.
   *
   * @param context Flink catalog factory context (name + options).
   * @param defaultDatabase database used when callers omit the database part of a table path.
   * @param schemaAndTablePropertiesConverter converter between Gravitino and Flink schema/table
   *     properties.
   * @param partitionConverter converter between Gravitino and Flink partition specs.
   */
  protected GravitinoFlussCatalog(
      CatalogFactory.Context context,
      String defaultDatabase,
      SchemaAndTablePropertiesConverter schemaAndTablePropertiesConverter,
      PartitionConverter partitionConverter) {
    super(
        context.getName(),
        context.getOptions(),
        defaultDatabase,
        schemaAndTablePropertiesConverter,
        partitionConverter);
    this.flussCatalog = new FlinkCatalogFactory().createCatalog(context);
  }

  @Override
  protected AbstractCatalog realCatalog() {
    return flussCatalog;
  }

  /**
   * Delegates to the wrapped Fluss {@code FlinkCatalog} for the runtime factory — that catalog
   * already constructs {@code FlinkTableFactory(LakeFlinkCatalog)} with its own internal lake
   * catalog, so reusing it avoids re-instantiating those collaborators.
   */
  @Override
  public Optional<Factory> getFactory() {
    return flussCatalog.getFactory();
  }
}
