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
package org.apache.gravitino.tiering;

import java.util.Optional;
import org.apache.gravitino.NameIdentifier;

/**
 * Read-only lookup the core layer uses to ask: "is this {@link NameIdentifier} the lake-side target
 * of a streaming tier link?".
 *
 * <p>Implementations live in streaming-catalog modules (today: {@code catalog-fluss-common}). The
 * SPI itself carries no Fluss-specific types so {@code core} can depend on it without inverting the
 * dependency direction between {@code core} and the catalog modules.
 *
 * <p>The primary consumer is {@link TieringWriteGuard}, which calls {@link #findByLakeTarget} on
 * every {@code grantPrivilegesToRole} call and rejects writes against {@link
 * LakeTieringRef.State#ACTIVE} tier targets.
 */
public interface LakeTieringIndex {

  /**
   * Returns a reference to the tier link iff {@code lakeTable} is the target of a known tier link.
   * Returns {@link Optional#empty()} for any table that is not a tier target.
   *
   * <p>Implementations must be safe to call from any server-side thread.
   *
   * @param lakeTable the lake-side table identifier to look up.
   * @return a tier-link reference if {@code lakeTable} is a tier target; empty otherwise.
   */
  Optional<LakeTieringRef> findByLakeTarget(NameIdentifier lakeTable);

  /**
   * A {@link LakeTieringIndex} that never matches anything. Used as a safe default when no
   * streaming catalog has registered an implementation yet.
   */
  LakeTieringIndex EMPTY = lakeTable -> Optional.empty();
}
