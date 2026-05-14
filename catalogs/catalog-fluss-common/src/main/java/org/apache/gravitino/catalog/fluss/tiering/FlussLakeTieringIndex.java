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

import java.util.Objects;
import java.util.Optional;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.tiering.LakeTieringIndex;
import org.apache.gravitino.tiering.LakeTieringRef;

/**
 * Adapts a {@link FlussTieringLinkStore} to the {@link LakeTieringIndex} SPI consumed by {@code
 * core}.
 *
 * <p>This is the only place {@code catalog-fluss-common} is observed by {@code core}: core depends
 * on {@code LakeTieringIndex}, this class implements it, and the binding lives in the Fluss module
 * where the {@code Store} is produced. Keeps the dependency direction clean.
 */
public final class FlussLakeTieringIndex implements LakeTieringIndex {

  private final FlussTieringLinkStore store;

  /**
   * @param store the underlying tier-link store (non-null).
   */
  public FlussLakeTieringIndex(FlussTieringLinkStore store) {
    this.store = Objects.requireNonNull(store, "store");
  }

  @Override
  public Optional<LakeTieringRef> findByLakeTarget(NameIdentifier lakeTable) {
    return store.loadByTarget(lakeTable).map(FlussTieringLink::toRef);
  }
}
