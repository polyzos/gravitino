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

import java.util.Map;
import org.apache.fluss.config.Configuration;

/**
 * Shared translator from Gravitino catalog properties to a Fluss {@link Configuration}. Used by
 * both the catalog plugin and the authorization plugin so that bootstrap-server resolution and
 * {@code gravitino.bypass.*} forwarding behave identically on both sides.
 */
public final class FlussConfigs {
  private FlussConfigs() {}

  /** Builds a Fluss {@link Configuration} from the given Gravitino property map. */
  public static Configuration fromProperties(Map<String, String> props) {
    String bootstrap = props.get(FlussPropertyKeys.BOOTSTRAP_SERVERS);
    if (bootstrap == null || bootstrap.isEmpty()) {
      throw new IllegalArgumentException(
          "Missing required catalog property: " + FlussPropertyKeys.BOOTSTRAP_SERVERS);
    }
    Configuration c = new Configuration();
    c.setString("bootstrap.servers", bootstrap);
    props.forEach(
        (k, v) -> {
          if (k.startsWith(FlussPropertyKeys.GRAVITINO_BYPASS_PREFIX)) {
            c.setString(k.substring(FlussPropertyKeys.GRAVITINO_BYPASS_PREFIX.length()), v);
          }
        });
    return c;
  }

  /** Parses the request-timeout property; falls back to the documented default. */
  public static long requestTimeoutMs(Map<String, String> props) {
    String v = props.get(FlussPropertyKeys.CLIENT_REQUEST_TIMEOUT_MS);
    if (v == null) {
      return FlussPropertyKeys.DEFAULT_REQUEST_TIMEOUT_MS;
    }
    try {
      return Long.parseLong(v);
    } catch (NumberFormatException e) {
      return FlussPropertyKeys.DEFAULT_REQUEST_TIMEOUT_MS;
    }
  }
}
