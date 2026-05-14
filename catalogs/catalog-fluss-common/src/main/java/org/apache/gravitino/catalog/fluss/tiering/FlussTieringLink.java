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

import java.time.Instant;
import java.util.Objects;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.tiering.LakeTieringRef;

/**
 * Immutable link between a Fluss source table and its Gravitino-managed lake counterpart.
 *
 * <p>{@code FlussTieringLink} is the Fluss-side representation; consumers in {@code core} that only
 * need the projection {@link TieringWriteGuard} cares about should call {@link #toRef()} to obtain
 * a {@link LakeTieringRef}.
 *
 * <p>The class is deliberately final and field-private — Fluss-side observers transition state by
 * producing a new instance via {@link #withState(State)}; the old value remains valid for any
 * concurrent read. There is no in-place mutation.
 */
public final class FlussTieringLink {

  /** Lifecycle state machine. */
  public enum State {
    /** The link exists; no readable lake snapshot yet, no Gravitino lake entity registered. */
    PENDING,
    /**
     * A readable snapshot exists; the lake counterpart is registered as a Gravitino TableEntity.
     */
    ACTIVE,
    /** The link has been severed; the lake counterpart is independent from the streaming table. */
    DETACHED
  }

  private final NameIdentifier source;
  private final NameIdentifier target;
  private final State state;
  private final Instant updatedAt;

  /**
   * Constructs a new {@code FlussTieringLink}.
   *
   * @param source Fluss-side table identifier (non-null).
   * @param target Gravitino lake-side table identifier (non-null).
   * @param state current state (non-null).
   * @param updatedAt last transition timestamp (non-null).
   */
  public FlussTieringLink(
      NameIdentifier source, NameIdentifier target, State state, Instant updatedAt) {
    this.source = Objects.requireNonNull(source, "source");
    this.target = Objects.requireNonNull(target, "target");
    this.state = Objects.requireNonNull(state, "state");
    this.updatedAt = Objects.requireNonNull(updatedAt, "updatedAt");
  }

  /** Returns the Fluss-side source table identifier. */
  public NameIdentifier source() {
    return source;
  }

  /** Returns the Gravitino-managed lake-side target identifier. */
  public NameIdentifier target() {
    return target;
  }

  /** Returns the current state. */
  public State state() {
    return state;
  }

  /** Returns the timestamp of the last state transition. */
  public Instant updatedAt() {
    return updatedAt;
  }

  /**
   * Returns a copy of this link with the given new state and a fresh {@link Instant#now()}
   * timestamp. The original instance is unchanged.
   *
   * @param newState the next state (non-null).
   * @return a new link instance with {@code newState}.
   */
  public FlussTieringLink withState(State newState) {
    return new FlussTieringLink(source, target, newState, Instant.now());
  }

  /** Projects this link to the core-side {@link LakeTieringRef} view. */
  public LakeTieringRef toRef() {
    return new LakeTieringRef(source, source.namespace().level(0), toRefState(state));
  }

  private static LakeTieringRef.State toRefState(State s) {
    switch (s) {
      case PENDING:
        return LakeTieringRef.State.PENDING;
      case ACTIVE:
        return LakeTieringRef.State.ACTIVE;
      case DETACHED:
        return LakeTieringRef.State.DETACHED;
      default:
        throw new IllegalStateException("Unknown state: " + s);
    }
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (!(o instanceof FlussTieringLink)) return false;
    FlussTieringLink that = (FlussTieringLink) o;
    return source.equals(that.source)
        && target.equals(that.target)
        && state == that.state
        && updatedAt.equals(that.updatedAt);
  }

  @Override
  public int hashCode() {
    return Objects.hash(source, target, state, updatedAt);
  }

  @Override
  public String toString() {
    return "FlussTieringLink{source=" + source + ", target=" + target + ", state=" + state + "}";
  }
}
