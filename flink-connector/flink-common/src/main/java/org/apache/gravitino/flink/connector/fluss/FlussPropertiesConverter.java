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

import java.util.HashMap;
import java.util.Map;
import org.apache.flink.table.catalog.ObjectPath;
import org.apache.gravitino.flink.connector.CatalogPropertiesConverter;
import org.apache.gravitino.flink.connector.SchemaAndTablePropertiesConverter;

/**
 * Converts Gravitino-side catalog properties into native Fluss catalog options.
 *
 * <p>The mapping rules are:
 *
 * <ol>
 *   <li>{@code bootstrap.servers} is identity-mapped in both directions.
 *   <li>{@code flink.bypass.<x>} → {@code <x>} on the Fluss catalog (handled by the default {@link
 *       CatalogPropertiesConverter#toFlinkCatalogProperties(java.util.Map)}).
 *   <li>{@code gravitino.bypass.*} is intentionally <strong>not</strong> propagated to the engine
 *       runtime.
 *   <li>All other unknown keys are dropped (returning {@code null} from the transform methods).
 * </ol>
 *
 * <p>Schema and table properties pass through unchanged via the default {@link
 * SchemaAndTablePropertiesConverter} implementations — Fluss accepts its table options verbatim.
 */
public class FlussPropertiesConverter
    implements CatalogPropertiesConverter, SchemaAndTablePropertiesConverter {

  /** Singleton instance used by the factory and catalog. */
  public static final FlussPropertiesConverter INSTANCE = new FlussPropertiesConverter();

  /** Gravitino catalog property holding Fluss bootstrap addresses. */
  public static final String BOOTSTRAP_SERVERS = "bootstrap.servers";

  private FlussPropertiesConverter() {}

  @Override
  public String transformPropertyToGravitinoCatalog(String configKey) {
    if (BOOTSTRAP_SERVERS.equals(configKey)) {
      return BOOTSTRAP_SERVERS;
    }
    return null;
  }

  @Override
  public String transformPropertyToFlinkCatalog(String configKey) {
    if (BOOTSTRAP_SERVERS.equals(configKey)) {
      return BOOTSTRAP_SERVERS;
    }
    return null;
  }

  @Override
  public String getFlinkCatalogType() {
    return GravitinoFlussCatalogFactoryOptions.IDENTIFIER;
  }

  /**
   * Merges the catalog-level {@code bootstrap.servers} into each table's per-table option map.
   *
   * <p>Fluss's own {@code FlinkTableFactory.toFlussClientConfig} (in {@code fluss-flink-1.18})
   * reads {@code bootstrap.servers} from the per-table options it receives from {@code
   * DynamicTableFactory.Context.getCatalogTable().getOptions()}, not from the catalog config. The
   * {@link SchemaAndTablePropertiesConverter} default returns only the Gravitino table properties,
   * so without this override the catalog-level {@code bootstrap.servers} never reaches Fluss's
   * factory and INSERT/SELECT planning fails with a {@code NullPointerException} at {@code
   * Configuration.setValueInternal}. Table-level overrides (rare, but supported) take precedence
   * over the catalog value.
   *
   * @param flinkCatalogProperties catalog-level options (already converted to Flink form).
   * @param gravitinoTableProperties per-table options as stored in Gravitino.
   * @param tablePath identifier of the table being loaded; unused here.
   * @return the merged per-table option map handed to Flink.
   */
  @Override
  public Map<String, String> toFlinkTableProperties(
      Map<String, String> flinkCatalogProperties,
      Map<String, String> gravitinoTableProperties,
      ObjectPath tablePath) {
    Map<String, String> merged = new HashMap<>(gravitinoTableProperties);
    String catalogBootstrap = flinkCatalogProperties.get(BOOTSTRAP_SERVERS);
    if (catalogBootstrap != null && !merged.containsKey(BOOTSTRAP_SERVERS)) {
      merged.put(BOOTSTRAP_SERVERS, catalogBootstrap);
    }
    return merged;
  }
}
