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

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.authorization.Privilege;
import org.apache.gravitino.authorization.Privileges;
import org.apache.gravitino.authorization.SecurableObject;
import org.apache.gravitino.authorization.SecurableObjects;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.junit.jupiter.api.Test;

class TestTieringWriteGuard {

  private static final String METALAKE = "prod";
  private static final NameIdentifier FLUSS_SRC =
      NameIdentifier.of("fluss_streaming", "events", "page_views");
  // The index is keyed by the fully qualified, metalake-prefixed identifier — that's what
  // the guard now passes to LakeTieringIndex.findByLakeTarget after the fix that prepends
  // the metalake to SecurableObject#fullName().
  private static final NameIdentifier LAKE_TGT =
      NameIdentifier.of(METALAKE, "iceberg_lake", "events", "page_views");

  /** Minimal in-package fake — avoids Mockito, matches Phase 1/2 philosophy. */
  private static final class FakeIndex implements LakeTieringIndex {
    private final Map<NameIdentifier, LakeTieringRef> entries = new HashMap<>();

    void put(NameIdentifier lake, LakeTieringRef ref) {
      entries.put(lake, ref);
    }

    @Override
    public Optional<LakeTieringRef> findByLakeTarget(NameIdentifier lakeTable) {
      return Optional.ofNullable(entries.get(lakeTable));
    }
  }

  private static SecurableObject lakeTable(
      String table, org.apache.gravitino.authorization.Privilege priv) {
    SecurableObject catalog = SecurableObjects.ofCatalog("iceberg_lake", Collections.emptyList());
    SecurableObject schema = SecurableObjects.ofSchema(catalog, "events", Collections.emptyList());
    return SecurableObjects.ofTable(schema, table, Arrays.asList(priv));
  }

  @Test
  void rejectsModifyOnActiveLinkTarget() {
    FakeIndex index = new FakeIndex();
    index.put(
        LAKE_TGT, new LakeTieringRef(FLUSS_SRC, "fluss_streaming", LakeTieringRef.State.ACTIVE));
    TieringWriteGuard guard = new TieringWriteGuard(index);

    List<SecurableObject> objects =
        Arrays.asList(lakeTable("page_views", Privileges.ModifyTable.allow()));

    ForbiddenException ex =
        assertThrows(ForbiddenException.class, () -> guard.validate(METALAKE, objects));
    assertTrue(ex.getMessage().contains("fluss_streaming"));
    assertTrue(ex.getMessage().contains("page_views"));
  }

  @Test
  void allowsSelectOnActiveLinkTarget() {
    FakeIndex index = new FakeIndex();
    index.put(
        LAKE_TGT, new LakeTieringRef(FLUSS_SRC, "fluss_streaming", LakeTieringRef.State.ACTIVE));
    TieringWriteGuard guard = new TieringWriteGuard(index);

    List<SecurableObject> objects =
        Arrays.asList(lakeTable("page_views", Privileges.SelectTable.allow()));

    assertDoesNotThrow(() -> guard.validate(METALAKE, objects));
  }

  @Test
  void allowsModifyOnPendingLink() {
    FakeIndex index = new FakeIndex();
    index.put(
        LAKE_TGT, new LakeTieringRef(FLUSS_SRC, "fluss_streaming", LakeTieringRef.State.PENDING));
    TieringWriteGuard guard = new TieringWriteGuard(index);

    List<SecurableObject> objects =
        Arrays.asList(lakeTable("page_views", Privileges.ModifyTable.allow()));

    assertDoesNotThrow(() -> guard.validate(METALAKE, objects));
  }

  @Test
  void allowsModifyOnDetachedLink() {
    FakeIndex index = new FakeIndex();
    index.put(
        LAKE_TGT, new LakeTieringRef(FLUSS_SRC, "fluss_streaming", LakeTieringRef.State.DETACHED));
    TieringWriteGuard guard = new TieringWriteGuard(index);

    List<SecurableObject> objects =
        Arrays.asList(lakeTable("page_views", Privileges.ModifyTable.allow()));

    assertDoesNotThrow(() -> guard.validate(METALAKE, objects));
  }

  @Test
  void allowsModifyOnNonTierTable() {
    TieringWriteGuard guard = new TieringWriteGuard(new FakeIndex()); // empty index

    List<SecurableObject> objects =
        Arrays.asList(lakeTable("page_views", Privileges.ModifyTable.allow()));

    assertDoesNotThrow(() -> guard.validate(METALAKE, objects));
  }

  @Test
  void emptyIndexIsTransparent() {
    TieringWriteGuard guard = new TieringWriteGuard(LakeTieringIndex.EMPTY);

    List<SecurableObject> objects =
        Arrays.asList(lakeTable("page_views", Privileges.ModifyTable.allow()));

    assertDoesNotThrow(() -> guard.validate(METALAKE, objects));
  }

  @Test
  void emptyObjectListIsNoOp() {
    TieringWriteGuard guard = new TieringWriteGuard(LakeTieringIndex.EMPTY);
    assertDoesNotThrow(() -> guard.validate(METALAKE, Collections.emptyList()));
  }

  @Test
  void nullObjectListIsRejected() {
    TieringWriteGuard guard = new TieringWriteGuard(LakeTieringIndex.EMPTY);
    assertThrows(
        NullPointerException.class, () -> guard.validate(METALAKE, (List<SecurableObject>) null));
  }

  // ---- (MetadataObject, Iterable<Privilege>) overload ----

  @Test
  void singleObjectOverloadRejectsModifyOnActive() {
    FakeIndex index = new FakeIndex();
    index.put(
        LAKE_TGT, new LakeTieringRef(FLUSS_SRC, "fluss_streaming", LakeTieringRef.State.ACTIVE));
    TieringWriteGuard guard = new TieringWriteGuard(index);

    MetadataObject lake =
        MetadataObjects.of(
            Arrays.asList("iceberg_lake", "events", "page_views"), MetadataObject.Type.TABLE);
    java.util.List<Privilege> privs = Arrays.asList(Privileges.ModifyTable.allow());

    assertThrows(
        org.apache.gravitino.exceptions.ForbiddenException.class,
        () -> guard.validate(METALAKE, lake, privs));
  }

  @Test
  void singleObjectOverloadAllowsSelectOnActive() {
    FakeIndex index = new FakeIndex();
    index.put(
        LAKE_TGT, new LakeTieringRef(FLUSS_SRC, "fluss_streaming", LakeTieringRef.State.ACTIVE));
    TieringWriteGuard guard = new TieringWriteGuard(index);

    MetadataObject lake =
        MetadataObjects.of(
            Arrays.asList("iceberg_lake", "events", "page_views"), MetadataObject.Type.TABLE);

    assertDoesNotThrow(
        () -> guard.validate(METALAKE, lake, Arrays.asList(Privileges.SelectTable.allow())));
  }

  @Test
  void singleObjectOverloadIgnoresNonTableTypes() {
    FakeIndex index = new FakeIndex();
    index.put(
        LAKE_TGT, new LakeTieringRef(FLUSS_SRC, "fluss_streaming", LakeTieringRef.State.ACTIVE));
    TieringWriteGuard guard = new TieringWriteGuard(index);

    MetadataObject schema =
        MetadataObjects.of(Arrays.asList("iceberg_lake", "events"), MetadataObject.Type.SCHEMA);

    // Even with MODIFY_TABLE listed, the guard does not apply to non-TABLE securables.
    assertDoesNotThrow(
        () -> guard.validate(METALAKE, schema, Arrays.asList(Privileges.ModifyTable.allow())));
  }

  @Test
  void singleObjectOverloadRejectsNulls() {
    TieringWriteGuard guard = new TieringWriteGuard(LakeTieringIndex.EMPTY);
    MetadataObject lake =
        MetadataObjects.of(
            Arrays.asList("iceberg_lake", "events", "page_views"), MetadataObject.Type.TABLE);
    assertThrows(
        NullPointerException.class,
        () -> guard.validate(METALAKE, (MetadataObject) null, Collections.emptyList()));
    assertThrows(NullPointerException.class, () -> guard.validate(METALAKE, lake, null));
  }
}
