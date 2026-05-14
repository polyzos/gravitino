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
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import org.apache.gravitino.NameIdentifier;

/**
 * In-memory {@link FlussTieringLinkStore}. Suitable for unit tests and for early Phase-3 wiring
 * before the entity-store-backed implementation lands. Thread-safe via a single {@link
 * ReentrantReadWriteLock}.
 *
 * <p>This implementation maintains both a source-keyed map and a target-keyed map so that {@link
 * #loadByTarget(NameIdentifier)} stays O(1) — which matters because {@code TieringWriteGuard} calls
 * it on every grant attempt.
 */
public final class InMemoryFlussTieringLinkStore implements FlussTieringLinkStore {

  private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
  private final Map<NameIdentifier, FlussTieringLink> bySource = new HashMap<>();
  private final Map<NameIdentifier, FlussTieringLink> byTarget = new HashMap<>();

  @Override
  public Optional<FlussTieringLink> loadBySource(NameIdentifier source) {
    Objects.requireNonNull(source, "source");
    lock.readLock().lock();
    try {
      return Optional.ofNullable(bySource.get(source));
    } finally {
      lock.readLock().unlock();
    }
  }

  @Override
  public Optional<FlussTieringLink> loadByTarget(NameIdentifier target) {
    Objects.requireNonNull(target, "target");
    lock.readLock().lock();
    try {
      return Optional.ofNullable(byTarget.get(target));
    } finally {
      lock.readLock().unlock();
    }
  }

  @Override
  public List<FlussTieringLink> listByState(FlussTieringLink.State state) {
    Objects.requireNonNull(state, "state");
    lock.readLock().lock();
    try {
      List<FlussTieringLink> out = new ArrayList<>();
      for (FlussTieringLink link : bySource.values()) {
        if (link.state() == state) {
          out.add(link);
        }
      }
      return out;
    } finally {
      lock.readLock().unlock();
    }
  }

  @Override
  public void upsertPending(NameIdentifier source, NameIdentifier target) {
    Objects.requireNonNull(source, "source");
    Objects.requireNonNull(target, "target");
    lock.writeLock().lock();
    try {
      FlussTieringLink previous = bySource.get(source);
      if (previous != null) {
        // Maintain the target-index symmetry if the target is changing.
        byTarget.remove(previous.target());
      }
      FlussTieringLink link =
          new FlussTieringLink(source, target, FlussTieringLink.State.PENDING, Instant.now());
      bySource.put(source, link);
      byTarget.put(target, link);
    } finally {
      lock.writeLock().unlock();
    }
  }

  @Override
  public void activate(NameIdentifier source) {
    Objects.requireNonNull(source, "source");
    lock.writeLock().lock();
    try {
      FlussTieringLink link = bySource.get(source);
      if (link == null) {
        throw new IllegalStateException("No tier link for source " + source);
      }
      if (link.state() == FlussTieringLink.State.DETACHED) {
        throw new IllegalStateException("Cannot activate a DETACHED tier link: " + source);
      }
      if (link.state() == FlussTieringLink.State.ACTIVE) {
        return; // already activated
      }
      FlussTieringLink activated = link.withState(FlussTieringLink.State.ACTIVE);
      bySource.put(source, activated);
      byTarget.put(activated.target(), activated);
    } finally {
      lock.writeLock().unlock();
    }
  }

  @Override
  public void detach(NameIdentifier source) {
    Objects.requireNonNull(source, "source");
    lock.writeLock().lock();
    try {
      FlussTieringLink link = bySource.get(source);
      if (link == null) {
        return; // idempotent
      }
      FlussTieringLink detached = link.withState(FlussTieringLink.State.DETACHED);
      bySource.put(source, detached);
      byTarget.put(detached.target(), detached);
    } finally {
      lock.writeLock().unlock();
    }
  }
}
