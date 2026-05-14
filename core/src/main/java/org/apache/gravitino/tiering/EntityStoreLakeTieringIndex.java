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

import java.io.IOException;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import org.apache.gravitino.Entity.EntityType;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.meta.TableEntity;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Production {@link LakeTieringIndex} implementation that answers "is this lake table a tier
 * target?" by reading the lake {@code TableEntity}'s {@link LakeTieringProperties#TIERING_SOURCE}
 * back-reference directly from the entity store.
 *
 * <p>This implementation is deliberately metalake-wide and streaming-vendor-neutral: it does not
 * know about Fluss (or any other streaming catalog) specifically. As long as a streaming-catalog
 * observer follows the {@link LakeTieringProperties} contract — write {@code
 * gravitino.tiering.source} on the lake {@code TableEntity} on activation, and maintain {@code
 * gravitino.tiering.state} on the streaming-side source — this index resolves the link in O(1) for
 * any combination of streaming/lake catalogs in a metalake.
 *
 * <p>The {@code core} module ships this implementation so {@link TieringWriteGuard} can be wired
 * with a real index at server boot without {@code core} depending on any catalog module.
 */
public final class EntityStoreLakeTieringIndex implements LakeTieringIndex {

  private static final Logger LOG = LoggerFactory.getLogger(EntityStoreLakeTieringIndex.class);

  private final EntityStore entityStore;

  /**
   * Constructs the index.
   *
   * @param entityStore the Gravitino entity store (non-null).
   */
  public EntityStoreLakeTieringIndex(EntityStore entityStore) {
    this.entityStore = Objects.requireNonNull(entityStore, "entityStore");
  }

  @Override
  public Optional<LakeTieringRef> findByLakeTarget(NameIdentifier lakeTable) {
    Objects.requireNonNull(lakeTable, "lakeTable");

    String sourceFqdn = readTieringSourceProperty(lakeTable);
    if (sourceFqdn == null) {
      return Optional.empty();
    }

    NameIdentifier source = NameIdentifier.parse(sourceFqdn);
    LakeTieringRef.State state = readStreamingSideState(source);
    if (state == null) {
      // The lake back-reference exists but the streaming-side state is missing or malformed —
      // treat the link as absent rather than assuming a default state.
      return Optional.empty();
    }
    return Optional.of(new LakeTieringRef(source, source.namespace().level(0), state));
  }

  /**
   * Reads {@link LakeTieringProperties#TIERING_SOURCE} from the lake {@code TableEntity}, or null
   * if the entity does not exist or carries no back-reference.
   */
  private String readTieringSourceProperty(NameIdentifier lakeTable) {
    try {
      TableEntity lake = entityStore.get(lakeTable, EntityType.TABLE, TableEntity.class);
      Map<String, String> props = lake.properties();
      return props == null ? null : props.get(LakeTieringProperties.TIERING_SOURCE);
    } catch (NoSuchEntityException missing) {
      return null;
    } catch (IOException io) {
      LOG.warn("Failed to load lake table {} during tiering lookup", lakeTable, io);
      return null;
    }
  }

  /**
   * Reads {@link LakeTieringProperties#TIERING_STATE} from the streaming-side source {@code
   * TableEntity} and projects it to {@link LakeTieringRef.State}. Returns null on any error — the
   * calling guard treats null as "link does not exist" rather than throwing.
   */
  private LakeTieringRef.State readStreamingSideState(NameIdentifier source) {
    try {
      TableEntity sourceTable = entityStore.get(source, EntityType.TABLE, TableEntity.class);
      Map<String, String> props = sourceTable.properties();
      if (props == null) {
        return null;
      }
      String stateName = props.get(LakeTieringProperties.TIERING_STATE);
      if (stateName == null) {
        return null;
      }
      try {
        return LakeTieringRef.State.valueOf(stateName);
      } catch (IllegalArgumentException unrecognised) {
        LOG.warn("Skipping malformed tiering state {} on {}", stateName, source);
        return null;
      }
    } catch (NoSuchEntityException missing) {
      return null;
    } catch (IOException io) {
      LOG.warn("Failed to load streaming source {} during tiering lookup", source, io);
      return null;
    }
  }
}
