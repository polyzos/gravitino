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

import org.apache.gravitino.connector.capability.Capability;
import org.apache.gravitino.connector.capability.CapabilityResult;

/**
 * Fluss catalog capability flags. Reflects the catalog-side surface in Phase 1: partitioning is
 * identity-only, distribution is hash-only, primary keys are creation-time.
 */
public class FlussCatalogCapability implements Capability {
  @Override
  public CapabilityResult specificationOnName(Scope scope, String name) {
    if (name == null || name.isEmpty()) {
      return CapabilityResult.unsupported("Names must be non-empty");
    }
    if (name.length() > 200) {
      return CapabilityResult.unsupported("Names must be <= 200 characters");
    }
    return CapabilityResult.SUPPORTED;
  }

  @Override
  public CapabilityResult columnNotNull() {
    return CapabilityResult.SUPPORTED;
  }

  @Override
  public CapabilityResult columnDefaultValue() {
    return CapabilityResult.unsupported("Fluss columns do not carry default values.");
  }
}
