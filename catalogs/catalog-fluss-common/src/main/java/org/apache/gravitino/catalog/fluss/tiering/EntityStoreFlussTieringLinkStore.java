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

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import org.apache.gravitino.Entity.EntityType;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.meta.TableEntity;
import org.apache.gravitino.tiering.LakeTieringProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Production {@link FlussTieringLinkStore} implementation that piggy-backs on Gravitino's existing
 * {@code TableEntity} property storage rather than introducing a new entity type. The link state is
 * encoded as two properties on the Fluss source {@code TableEntity}:
 *
 * <ul>
 *   <li>{@code gravitino.tiering.target} — fully-qualified name of the lake counterpart.
 *   <li>{@code gravitino.tiering.state} — one of {@code PENDING}, {@code ACTIVE}, {@code DETACHED}.
 * </ul>
 *
 * <p>The lake-side back-reference ({@link FlussLakeTableRegistrar#TIERING_SOURCE_PROPERTY}, set by
 * {@code FlussLakeTableRegistrar} when the lake counterpart is materialised) is used to answer
 * {@link #loadByTarget(NameIdentifier)} in O(1) without scanning the source catalog.
 *
 * <p>The store talks to {@link EntityStore} directly rather than going through the {@code
 * TableDispatcher} chain — these properties are Gravitino-side bookkeeping and should not trigger
 * the catalog plugin's {@code alterTable} (which for a Fluss source would round-trip the property
 * to the Fluss broker).
 *
 * <p>This design has three deliberate consequences:
 *
 * <ul>
 *   <li>No new schema migration is needed; the link rides on the existing {@code TableEntity}
 *       table-property mechanism.
 *   <li>When the Fluss source table is dropped, the link disappears with it.
 *   <li>{@link #listByState(FlussTieringLink.State)} requires listing all tables in the configured
 *       schemas and projecting their properties. The observer poll interval is in seconds and the
 *       tier-enabled population is small, so this is acceptable.
 * </ul>
 */
public final class EntityStoreFlussTieringLinkStore implements FlussTieringLinkStore {

  static final String TIERING_TARGET_PROPERTY = LakeTieringProperties.TIERING_TARGET;
  static final String TIERING_STATE_PROPERTY = LakeTieringProperties.TIERING_STATE;

  private static final Logger LOG = LoggerFactory.getLogger(EntityStoreFlussTieringLinkStore.class);

  private final EntityStore entityStore;
  private final Namespace sourceCatalogNamespace;
  private final List<Namespace> hintedSchemas = new ArrayList<>();

  /**
   * Constructs the store.
   *
   * @param entityStore the Gravitino entity store (non-null).
   * @param sourceCatalogNamespace the {@link Namespace} of the Fluss catalog this store is scoped
   *     to — i.e. {@code Namespace.of(metalake, flussCatalog)} (non-null).
   */
  public EntityStoreFlussTieringLinkStore(
      EntityStore entityStore, Namespace sourceCatalogNamespace) {
    this.entityStore = Objects.requireNonNull(entityStore, "entityStore");
    this.sourceCatalogNamespace =
        Objects.requireNonNull(sourceCatalogNamespace, "sourceCatalogNamespace");
  }

  @Override
  public Optional<FlussTieringLink> loadBySource(NameIdentifier source) {
    Objects.requireNonNull(source, "source");
    try {
      TableEntity t = entityStore.get(source, EntityType.TABLE, TableEntity.class);
      return projectLink(source, t.properties());
    } catch (NoSuchEntityException missing) {
      return Optional.empty();
    } catch (IOException io) {
      throw new RuntimeException("Failed to load source table " + source, io);
    }
  }

  @Override
  public Optional<FlussTieringLink> loadByTarget(NameIdentifier target) {
    Objects.requireNonNull(target, "target");
    try {
      TableEntity lake = entityStore.get(target, EntityType.TABLE, TableEntity.class);
      Map<String, String> props = lake.properties();
      if (props == null) {
        return Optional.empty();
      }
      String sourceFqdn = props.get(FlussLakeTableRegistrar.TIERING_SOURCE_PROPERTY);
      if (sourceFqdn == null) {
        return Optional.empty();
      }
      return loadBySource(NameIdentifier.parse(sourceFqdn));
    } catch (NoSuchEntityException missing) {
      return Optional.empty();
    } catch (IOException io) {
      throw new RuntimeException("Failed to load lake target " + target, io);
    }
  }

  @Override
  public List<FlussTieringLink> listByState(FlussTieringLink.State state) {
    Objects.requireNonNull(state, "state");
    List<FlussTieringLink> out = new ArrayList<>();
    for (Namespace schemaNs : hintedSchemas) {
      try {
        List<TableEntity> tables = entityStore.list(schemaNs, TableEntity.class, EntityType.TABLE);
        for (TableEntity t : tables) {
          NameIdentifier ident = NameIdentifier.of(schemaNs, t.name());
          Optional<FlussTieringLink> link = projectLink(ident, t.properties());
          link.filter(l -> l.state() == state).ifPresent(out::add);
        }
      } catch (IOException io) {
        LOG.warn("Failed to list tables in schema {} during tiering sweep", schemaNs, io);
      }
    }
    return out;
  }

  @Override
  public void upsertPending(NameIdentifier source, NameIdentifier target) {
    Objects.requireNonNull(source, "source");
    Objects.requireNonNull(target, "target");
    mutateProperties(
        source,
        props -> {
          props.put(TIERING_TARGET_PROPERTY, target.toString());
          props.put(TIERING_STATE_PROPERTY, FlussTieringLink.State.PENDING.name());
        });
  }

  @Override
  public void activate(NameIdentifier source) {
    Objects.requireNonNull(source, "source");
    FlussTieringLink current =
        loadBySource(source)
            .orElseThrow(() -> new IllegalStateException("No tiering link for source " + source));
    if (current.state() == FlussTieringLink.State.DETACHED) {
      throw new IllegalStateException("Cannot activate a DETACHED tiering link: " + source);
    }
    if (current.state() == FlussTieringLink.State.ACTIVE) {
      return; // idempotent
    }
    mutateProperties(
        source, props -> props.put(TIERING_STATE_PROPERTY, FlussTieringLink.State.ACTIVE.name()));
  }

  @Override
  public void detach(NameIdentifier source) {
    Objects.requireNonNull(source, "source");
    if (!loadBySource(source).isPresent()) {
      return; // idempotent
    }
    mutateProperties(
        source, props -> props.put(TIERING_STATE_PROPERTY, FlussTieringLink.State.DETACHED.name()));
  }

  /**
   * Returns the namespace of the source catalog this store is scoped to. Exposed for observer
   * wiring.
   */
  public Namespace sourceCatalogNamespace() {
    return sourceCatalogNamespace;
  }

  /**
   * Hints a schema to include in {@link #listByState} sweeps. Idempotent. The Fluss catalog plugin
   * bootstrap populates this from the source catalog's schema list at observer startup.
   *
   * @param schemaNamespace namespace identifying a {@code (metalake, catalog, schema)} triple in
   *     the source catalog (non-null).
   */
  public void hintSchema(Namespace schemaNamespace) {
    Objects.requireNonNull(schemaNamespace, "schemaNamespace");
    if (!hintedSchemas.contains(schemaNamespace)) {
      hintedSchemas.add(schemaNamespace);
    }
  }

  // --- helpers ---------------------------------------------------------

  private Optional<FlussTieringLink> projectLink(NameIdentifier source, Map<String, String> props) {
    if (props == null) {
      return Optional.empty();
    }
    String targetFqdn = props.get(TIERING_TARGET_PROPERTY);
    String stateName = props.get(TIERING_STATE_PROPERTY);
    if (targetFqdn == null || stateName == null) {
      return Optional.empty();
    }
    FlussTieringLink.State state;
    try {
      state = FlussTieringLink.State.valueOf(stateName);
    } catch (IllegalArgumentException unrecognised) {
      LOG.warn("Skipping malformed tiering state {} on {}", stateName, source);
      return Optional.empty();
    }
    return Optional.of(
        new FlussTieringLink(source, NameIdentifier.parse(targetFqdn), state, Instant.now()));
  }

  /**
   * Loads the table entity for {@code source}, applies {@code mutator} to a copy of its property
   * map, and writes back a new entity. Uses {@link EntityStore#update} so the change is atomic.
   */
  private void mutateProperties(
      NameIdentifier source, java.util.function.Consumer<Map<String, String>> mutator) {
    try {
      entityStore.update(
          source,
          TableEntity.class,
          EntityType.TABLE,
          old -> {
            Map<String, String> next =
                old.properties() == null ? new HashMap<>() : new HashMap<>(old.properties());
            mutator.accept(next);
            return TableEntity.builder()
                .withId(old.id())
                .withName(old.name())
                .withNamespace(old.namespace())
                .withAuditInfo(old.auditInfo())
                .withColumns(old.columns())
                .withProperties(next)
                .withPartitioning(old.partitioning())
                .withSortOrders(old.sortOrders())
                .withDistribution(old.distribution())
                .withIndexes(old.indexes())
                .withComment(old.comment())
                .build();
          });
    } catch (IOException io) {
      throw new RuntimeException("Failed to update tiering properties on " + source, io);
    }
  }
}
