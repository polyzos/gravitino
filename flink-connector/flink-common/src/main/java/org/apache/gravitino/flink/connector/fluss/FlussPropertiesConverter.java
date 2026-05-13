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
}
