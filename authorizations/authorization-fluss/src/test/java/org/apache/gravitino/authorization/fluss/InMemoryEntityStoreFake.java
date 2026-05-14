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

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.gravitino.Config;
import org.apache.gravitino.Entity;
import org.apache.gravitino.Entity.EntityType;
import org.apache.gravitino.EntityAlreadyExistsException;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.HasIdentifier;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.utils.Executable;

/**
 * Minimal in-memory {@link EntityStore} fake used only by tests in this module. Implements the
 * subset of methods {@link EntityStoreExpectedAclProvider} calls — {@code list} and {@code get} —
 * and reasonable no-op/throwing stubs for the rest. Not thread-safe beyond {@link
 * ConcurrentHashMap}'s built-in guarantees; tests don't exercise concurrent mutation.
 *
 * <p>Why a fake instead of Mockito? Phase 1's testing philosophy (see {@code IMPLEMENTATION.md}
 * §1.1) prohibits Mockito-based mocking of services we depend on; the same reasoning applies to
 * Gravitino's own {@link EntityStore}. A small real implementation keeps the provider's call path
 * under test.
 */
class InMemoryEntityStoreFake implements EntityStore {

  private final Map<NameIdentifier, Entity> entities = new ConcurrentHashMap<>();

  /** Adds (or overwrites) an entity. Returns {@code this} for fluent test setup. */
  <E extends Entity & HasIdentifier> InMemoryEntityStoreFake withEntity(E entity) {
    entities.put(entity.nameIdentifier(), entity);
    return this;
  }

  @Override
  public void initialize(Config config) {}

  @Override
  @SuppressWarnings("unchecked")
  public <E extends Entity & HasIdentifier> List<E> list(
      Namespace namespace, Class<E> type, EntityType entityType) throws IOException {
    List<E> out = new ArrayList<>();
    for (Map.Entry<NameIdentifier, Entity> e : entities.entrySet()) {
      if (e.getKey().namespace().equals(namespace) && type.isInstance(e.getValue())) {
        out.add((E) e.getValue());
      }
    }
    return out;
  }

  @Override
  public boolean exists(NameIdentifier ident, EntityType entityType) {
    return entities.containsKey(ident);
  }

  @Override
  public <E extends Entity & HasIdentifier> void put(E e, boolean overwritten)
      throws EntityAlreadyExistsException {
    NameIdentifier ident = e.nameIdentifier();
    if (!overwritten && entities.containsKey(ident)) {
      throw new EntityAlreadyExistsException("Entity %s already exists", ident);
    }
    entities.put(ident, e);
  }

  @Override
  public <E extends Entity & HasIdentifier> E update(
      NameIdentifier ident, Class<E> type, EntityType entityType, Function<E, E> updater) {
    throw new UnsupportedOperationException("update() not used in these tests");
  }

  @Override
  @SuppressWarnings("unchecked")
  public <E extends Entity & HasIdentifier> E get(
      NameIdentifier ident, EntityType entityType, Class<E> cl) throws NoSuchEntityException {
    Entity e = entities.get(ident);
    if (e == null) {
      throw new NoSuchEntityException("Entity %s does not exist", ident);
    }
    return (E) e;
  }

  @Override
  @SuppressWarnings("unchecked")
  public <E extends Entity & HasIdentifier> List<E> batchGet(
      List<NameIdentifier> idents, EntityType entityType, Class<E> clazz) {
    List<E> out = new ArrayList<>(idents.size());
    for (NameIdentifier ident : idents) {
      out.add((E) entities.get(ident));
    }
    return out;
  }

  @Override
  public boolean delete(NameIdentifier ident, EntityType entityType, boolean cascade) {
    return entities.remove(ident) != null;
  }

  @Override
  public int batchDelete(List<Pair<NameIdentifier, EntityType>> entitiesToDelete, boolean cascade) {
    throw new UnsupportedOperationException("batchDelete() not used in these tests");
  }

  @Override
  public <E extends Entity & HasIdentifier> void batchPut(List<E> batch, boolean overwritten) {
    throw new UnsupportedOperationException("batchPut() not used in these tests");
  }

  @Override
  public <R, E extends Exception> R executeInTransaction(Executable<R, E> executable)
      throws E, IOException {
    return executable.execute();
  }

  @Override
  public void close() {}
}
