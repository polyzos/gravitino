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

import java.util.Collections;
import java.util.Set;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.table.catalog.Catalog;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.gravitino.flink.connector.CatalogPropertiesConverter;
import org.apache.gravitino.flink.connector.DefaultPartitionConverter;
import org.apache.gravitino.flink.connector.PartitionConverter;
import org.apache.gravitino.flink.connector.SchemaAndTablePropertiesConverter;
import org.apache.gravitino.flink.connector.catalog.BaseCatalogFactory;
import org.apache.gravitino.flink.connector.utils.FactoryUtils;

/** Factory that creates {@link GravitinoFlussCatalog}; discovered through Flink SPI. */
public class GravitinoFlussCatalogFactory implements BaseCatalogFactory {

  @Override
  public Catalog createCatalog(Context context) {
    final FactoryUtil.CatalogFactoryHelper helper =
        FactoryUtils.createCatalogFactoryHelper(this, context);
    String defaultDatabase =
        helper.getOptions().get(GravitinoFlussCatalogFactoryOptions.DEFAULT_DATABASE);
    return newCatalog(
        context, defaultDatabase, schemaAndTablePropertiesConverter(), partitionConverter());
  }

  /**
   * Hook used by versioned baseline modules (e.g. {@code GravitinoFlussCatalogFactoryFlink118}) to
   * plug in a version-specific {@link GravitinoFlussCatalog} subclass without rewriting {@link
   * #createCatalog(Context)}.
   *
   * @param context Flink catalog factory context (name + options).
   * @param defaultDatabase resolved default database name.
   * @param schemaAndTablePropertiesConverter the converter to inject.
   * @param partitionConverter the partition converter to inject.
   * @return the wrapped catalog instance.
   */
  protected Catalog newCatalog(
      Context context,
      String defaultDatabase,
      SchemaAndTablePropertiesConverter schemaAndTablePropertiesConverter,
      PartitionConverter partitionConverter) {
    return new GravitinoFlussCatalog(
        context, defaultDatabase, schemaAndTablePropertiesConverter, partitionConverter);
  }

  @Override
  public String factoryIdentifier() {
    return GravitinoFlussCatalogFactoryOptions.IDENTIFIER;
  }

  @Override
  public Set<ConfigOption<?>> requiredOptions() {
    return Collections.emptySet();
  }

  @Override
  public Set<ConfigOption<?>> optionalOptions() {
    return Collections.emptySet();
  }

  @Override
  public String gravitinoCatalogProvider() {
    return "fluss";
  }

  @Override
  public org.apache.gravitino.Catalog.Type gravitinoCatalogType() {
    return org.apache.gravitino.Catalog.Type.RELATIONAL;
  }

  @Override
  public CatalogPropertiesConverter catalogPropertiesConverter() {
    return FlussPropertiesConverter.INSTANCE;
  }

  /**
   * Returns the converter used by {@link GravitinoFlussCatalog} for schema and table property
   * translation. Mirrors the convention of the Paimon adapter (non-override, factory-level).
   *
   * @return the schema/table properties converter for this adapter.
   */
  public SchemaAndTablePropertiesConverter schemaAndTablePropertiesConverter() {
    return FlussPropertiesConverter.INSTANCE;
  }

  @Override
  public PartitionConverter partitionConverter() {
    return DefaultPartitionConverter.INSTANCE;
  }
}
