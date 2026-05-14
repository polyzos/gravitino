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

import java.util.List;
import java.util.Optional;
import org.apache.gravitino.NameIdentifier;

/**
 * Persistence-layer contract for {@link FlussTieringLink}s. Implementations decide where the state
 * lives: an in-memory map for unit tests, the Gravitino entity store for production.
 *
 * <p>All methods must be safe to call from any server thread; implementations are expected to
 * provide their own synchronisation appropriate to their backing store.
 */
public interface FlussTieringLinkStore {

  /**
   * Looks up a link by its Fluss-side source identifier.
   *
   * @param source the Fluss table identifier.
   * @return the link if registered, {@link Optional#empty()} otherwise.
   */
  Optional<FlussTieringLink> loadBySource(NameIdentifier source);

  /**
   * Looks up a link by its Gravitino-managed lake-side target identifier. Used by {@link
   * FlussLakeTieringIndex#findByLakeTarget} so the core layer can answer "is this lake table a tier
   * target?".
   *
   * @param target the lake-side table identifier.
   * @return the link if registered, {@link Optional#empty()} otherwise.
   */
  Optional<FlussTieringLink> loadByTarget(NameIdentifier target);

  /**
   * Returns every link currently in the given state. Used by {@code FlussTieringLinkObserver} to
   * find {@link FlussTieringLink.State#PENDING} links that may have become readable.
   *
   * @param state the state to filter by.
   * @return zero-or-more links in {@code state}.
   */
  List<FlussTieringLink> listByState(FlussTieringLink.State state);

  /**
   * Creates (or replaces) a {@link FlussTieringLink.State#PENDING} link from {@code source} to
   * {@code target}. If a link already exists for {@code source}, its target is replaced and its
   * state is reset to {@code PENDING}.
   *
   * @param source the Fluss-side source.
   * @param target the lake-side target.
   */
  void upsertPending(NameIdentifier source, NameIdentifier target);

  /**
   * Transitions the link for {@code source} from {@link FlussTieringLink.State#PENDING} to {@link
   * FlussTieringLink.State#ACTIVE}. No-op if the link is already ACTIVE; throws if no link exists
   * or if the link is DETACHED.
   *
   * @param source the Fluss-side source.
   */
  void activate(NameIdentifier source);

  /**
   * Transitions the link for {@code source} to {@link FlussTieringLink.State#DETACHED}. Idempotent.
   *
   * @param source the Fluss-side source.
   */
  void detach(NameIdentifier source);
}
