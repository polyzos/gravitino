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

import com.google.common.collect.ImmutableMap;
import java.util.Map;
import org.apache.gravitino.connector.BaseCatalogPropertiesMetadata;
import org.apache.gravitino.connector.PropertyEntry;

/** Catalog-level property schema for Fluss. */
public class FlussCatalogPropertiesMetadata extends BaseCatalogPropertiesMetadata {

  private static final Map<String, PropertyEntry<?>> ENTRIES =
      ImmutableMap.<String, PropertyEntry<?>>builder()
          .put(
              FlussPropertyKeys.BOOTSTRAP_SERVERS,
              PropertyEntry.stringRequiredPropertyEntry(
                  FlussPropertyKeys.BOOTSTRAP_SERVERS,
                  "Comma-separated Fluss coordinator endpoints (host:port).",
                  false,
                  false))
          .put(
              FlussPropertyKeys.CLIENT_REQUEST_TIMEOUT_MS,
              PropertyEntry.longOptionalPropertyEntry(
                  FlussPropertyKeys.CLIENT_REQUEST_TIMEOUT_MS,
                  "Timeout used to bound Admin future.get(...) calls (ms).",
                  false,
                  FlussPropertyKeys.DEFAULT_REQUEST_TIMEOUT_MS,
                  false))
          .put(
              FlussPropertyKeys.RECONCILE_INTERVAL_MS,
              PropertyEntry.longOptionalPropertyEntry(
                  FlussPropertyKeys.RECONCILE_INTERVAL_MS,
                  "Interval (ms) for the Fluss authorization-plugin ACL drift reconciler. "
                      + "0 disables reconciliation; synchronous grant/revoke pushes still happen.",
                  false,
                  FlussPropertyKeys.DEFAULT_RECONCILE_INTERVAL_MS,
                  false))
          .build();

  @Override
  protected Map<String, PropertyEntry<?>> specificPropertyEntries() {
    return ENTRIES;
  }
}
