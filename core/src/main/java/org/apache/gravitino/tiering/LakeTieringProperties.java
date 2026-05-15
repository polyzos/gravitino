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

/**
 * Public property keys that constitute the lake-tiering protocol between Gravitino's core
 * write-protection layer and the streaming-catalog modules that produce lake-side {@code
 * TableEntity}s.
 *
 * <p>The protocol is intentionally minimal: one key, set on the <em>lake</em> table, declares "this
 * entity was materialised by tiering from the named streaming source." The streaming-side source
 * carries no Gravitino-controlled tiering properties — Fluss owns "is tiering enabled?" via its own
 * {@code table.datalake.enabled} table config, and lake-entity existence in Gravitino IS the
 * activation signal.
 */
public final class LakeTieringProperties {

  /**
   * Property set on the <em>lake</em> table when a streaming-catalog observer materialises its
   * counterpart as a Gravitino-managed {@code TableEntity}. Encodes the fully-qualified name of the
   * streaming-side source — used by {@link LakeTieringIndex} to resolve "is this lake table a tier
   * target?" in O(1).
   */
  public static final String TIERING_SOURCE = "gravitino.tiering.source";

  private LakeTieringProperties() {
    // not instantiable
  }
}
