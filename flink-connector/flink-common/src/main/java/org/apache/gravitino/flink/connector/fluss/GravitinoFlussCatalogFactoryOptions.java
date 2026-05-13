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

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.fluss.flink.catalog.FlinkCatalogOptions;

/** Static config-option holders for {@link GravitinoFlussCatalogFactory}. */
public class GravitinoFlussCatalogFactoryOptions {

  /** SPI identifier surfaced through Flink's {@code CREATE CATALOG ... WITH ('type' = '<id>')}. */
  public static final String IDENTIFIER = "gravitino-fluss";

  /**
   * The {@code default-database} catalog option. Both the key and the default value are taken from
   * Fluss's own {@link FlinkCatalogOptions#DEFAULT_DATABASE}, mirroring the convention used by the
   * Paimon adapter so a Fluss-side rename surfaces as a compile break here instead of silent drift.
   */
  public static final ConfigOption<String> DEFAULT_DATABASE =
      ConfigOptions.key(FlinkCatalogOptions.DEFAULT_DATABASE.key())
          .stringType()
          .defaultValue(FlinkCatalogOptions.DEFAULT_DATABASE.defaultValue());

  private GravitinoFlussCatalogFactoryOptions() {}
}
