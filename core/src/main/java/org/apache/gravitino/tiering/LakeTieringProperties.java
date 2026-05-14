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
 * write-protection layer and the streaming-catalog modules that drive the tier state machine.
 *
 * <p>These property keys appear on {@code TableEntity} property maps and are visible to clients via
 * the REST API — they are part of the protocol surface, not internal implementation detail.
 * Producers (e.g. {@code FlussLakeTableRegistrar}, {@code EntityStoreFlussTieringLinkStore}) and
 * consumers (e.g. {@code EntityStoreLakeTieringIndex}) reference these constants so a rename in one
 * place propagates everywhere.
 */
public final class LakeTieringProperties {

  /**
   * Property set on the <em>source</em> table (streaming side, e.g. a Fluss table) when tiering is
   * enabled. Encodes the fully-qualified name of the lake counterpart.
   */
  public static final String TIERING_TARGET = "gravitino.tiering.target";

  /**
   * Property set on the <em>source</em> table tracking the lifecycle state of the tier link. One of
   * {@link LakeTieringRef.State#name()}.
   */
  public static final String TIERING_STATE = "gravitino.tiering.state";

  /**
   * Property set on the <em>lake</em> table when the streaming-catalog observer materialises its
   * counterpart as a Gravitino-managed {@code TableEntity}. Encodes the fully-qualified name of the
   * streaming-side source — used by {@link LakeTieringIndex} to resolve "is this lake table a tier
   * target?" in O(1).
   */
  public static final String TIERING_SOURCE = "gravitino.tiering.source";

  private LakeTieringProperties() {
    // not instantiable
  }
}
