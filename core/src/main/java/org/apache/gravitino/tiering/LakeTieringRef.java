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

import java.util.Objects;
import org.apache.gravitino.NameIdentifier;

/**
 * Minimal, immutable view of a streaming-to-lake tier link as seen by core-side consumers (e.g.
 * {@link TieringWriteGuard}).
 *
 * <p>The full link model lives in the streaming catalog module that produces it (today {@code
 * catalog-fluss-common}). This type carries only the fields {@code core} needs in order to keep the
 * dependency direction clean — core does not depend on any catalog module.
 */
public final class LakeTieringRef {

  /** Lifecycle state of a tier link. */
  public enum State {
    /** The link is registered but the lake counterpart has no readable snapshot yet. */
    PENDING,
    /** The lake counterpart is readable; lake-side enforcement applies. */
    ACTIVE,
    /** The link has been severed; the lake counterpart is no longer tier-managed. */
    DETACHED
  }

  private final NameIdentifier source;
  private final String sourceCatalogName;
  private final State state;

  /**
   * Constructs a new {@code LakeTieringRef}.
   *
   * @param source the streaming-side table identifier (non-null).
   * @param sourceCatalogName top-level catalog name of the source (non-null).
   * @param state current lifecycle state (non-null).
   */
  public LakeTieringRef(NameIdentifier source, String sourceCatalogName, State state) {
    this.source = Objects.requireNonNull(source, "source");
    this.sourceCatalogName = Objects.requireNonNull(sourceCatalogName, "sourceCatalogName");
    this.state = Objects.requireNonNull(state, "state");
  }

  /** Returns the streaming-side table identifier. */
  public NameIdentifier source() {
    return source;
  }

  /** Returns the top-level catalog name of the streaming-side source. */
  public String sourceCatalogName() {
    return sourceCatalogName;
  }

  /** Returns the current state of the link. */
  public State state() {
    return state;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (!(o instanceof LakeTieringRef)) return false;
    LakeTieringRef that = (LakeTieringRef) o;
    return source.equals(that.source)
        && sourceCatalogName.equals(that.sourceCatalogName)
        && state == that.state;
  }

  @Override
  public int hashCode() {
    return Objects.hash(source, sourceCatalogName, state);
  }

  @Override
  public String toString() {
    return "LakeTieringRef{source=" + source + ", state=" + state + "}";
  }
}
