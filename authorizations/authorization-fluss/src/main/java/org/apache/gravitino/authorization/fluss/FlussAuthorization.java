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
package org.apache.gravitino.authorization.fluss;

import java.util.Map;
import org.apache.gravitino.connector.authorization.AuthorizationPlugin;
import org.apache.gravitino.connector.authorization.BaseAuthorization;

/**
 * Fluss authorization provider. Discovered through {@code
 * META-INF/services/org.apache.gravitino.connector.authorization.AuthorizationProvider} and
 * selected when a catalog sets {@code authorization-provider=fluss}.
 */
public class FlussAuthorization extends BaseAuthorization<FlussAuthorization> {

  /**
   * @return The short name of the authorization provider.
   */
  @Override
  public String shortName() {
    return "fluss";
  }

  /**
   * Constructs a new {@link FlussAuthorizationPlugin} bound to the catalog's Fluss properties.
   *
   * @param metalake the metalake name.
   * @param catalogProvider the catalog provider (expected to be {@code "fluss"}).
   * @param config the catalog configuration map (must include {@code bootstrap.servers}).
   * @return a configured {@link AuthorizationPlugin}.
   */
  @Override
  public AuthorizationPlugin newPlugin(
      String metalake, String catalogProvider, Map<String, String> config) {
    return new FlussAuthorizationPlugin(metalake, config);
  }
}
