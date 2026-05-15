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

import static org.apache.gravitino.Configs.CATALOG_CACHE_EVICTION_INTERVAL_MS;
import static org.apache.gravitino.Configs.DEFAULT_ENTITY_RELATIONAL_STORE;
import static org.apache.gravitino.Configs.ENTITY_RELATIONAL_JDBC_BACKEND_DRIVER;
import static org.apache.gravitino.Configs.ENTITY_RELATIONAL_JDBC_BACKEND_MAX_CONNECTIONS;
import static org.apache.gravitino.Configs.ENTITY_RELATIONAL_JDBC_BACKEND_URL;
import static org.apache.gravitino.Configs.ENTITY_RELATIONAL_JDBC_BACKEND_WAIT_MILLISECONDS;
import static org.apache.gravitino.Configs.ENTITY_RELATIONAL_STORE;
import static org.apache.gravitino.Configs.ENTITY_STORE;
import static org.apache.gravitino.Configs.RELATIONAL_ENTITY_STORE;
import static org.apache.gravitino.Configs.SERVICE_ADMINS;
import static org.apache.gravitino.Configs.STORE_DELETE_AFTER_TIME;
import static org.apache.gravitino.Configs.STORE_TRANSACTION_MAX_SKEW_TIME;
import static org.apache.gravitino.Configs.TREE_LOCK_CLEAN_INTERVAL;
import static org.apache.gravitino.Configs.TREE_LOCK_MAX_NODE_IN_MEMORY;
import static org.apache.gravitino.Configs.TREE_LOCK_MIN_NODE_IN_MEMORY;
import static org.apache.gravitino.Configs.VERSION_RETENTION_COUNT;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.common.collect.Lists;
import java.io.File;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.Config;
import org.apache.gravitino.Configs;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.EntityStoreFactory;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.authorization.AccessControlManager;
import org.apache.gravitino.authorization.Privilege;
import org.apache.gravitino.authorization.Privileges;
import org.apache.gravitino.authorization.SecurableObject;
import org.apache.gravitino.authorization.SecurableObjects;
import org.apache.gravitino.catalog.CatalogManager;
import org.apache.gravitino.connector.BaseCatalog;
import org.apache.gravitino.connector.authorization.AuthorizationPlugin;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.lock.LockManager;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.BaseMetalake;
import org.apache.gravitino.meta.CatalogEntity;
import org.apache.gravitino.meta.SchemaVersion;
import org.apache.gravitino.storage.RandomIdGenerator;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.mockito.Mockito;

/**
 * Integration test exercising {@link TieringWriteGuard} through the live {@link
 * AccessControlManager} grant path with a real H2-backed entity store.
 *
 * <p>This IT's job is to verify that the Phase-3 wiring — {@code AccessControlManager(store, idGen,
 * config, lakeTieringIndex)} → {@code RoleManager.tieringWriteGuard} → {@code
 * PermissionManager.tieringWriteGuard} — actually fires the guard in the live grant path. The
 * negative branches (PENDING/DETACHED links, SELECT_TABLE on ACTIVE targets, non-tier tables) are
 * exhaustively covered by the unit test {@code TestTieringWriteGuard}, which targets the same
 * {@link LakeTieringIndex} interface; this IT keeps the focus on the wiring positive case so it
 * does not need to seed the full schema/table entity hierarchy that {@code
 * AuthorizationUtils.callAuthorizationPluginForSecurableObjects} requires once the guard does
 * <em>not</em> reject.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public class TieringWriteGuardLiveIT {

  private static final String METALAKE = "tier_metalake";
  private static final String LAKE_CATALOG = "iceberg_lake";
  private static final String FLUSS_CATALOG = "fluss_streaming";
  private static final String SCHEMA = "events";
  private static final String TABLE = "page_views";

  private static final NameIdentifier FLUSS_SOURCE =
      NameIdentifier.of(FLUSS_CATALOG, SCHEMA, TABLE);
  // The guard now parses {@code metalake.catalog.schema.table} from the securable's fullName,
  // so the index must be keyed by the same 4-part identifier.
  private static final NameIdentifier LAKE_TARGET =
      NameIdentifier.of(METALAKE, LAKE_CATALOG, SCHEMA, TABLE);

  private static final String JDBC_STORE_PATH =
      "/tmp/gravitino_tieringGuardIT_" + UUID.randomUUID().toString().replace("-", "");
  private static final String DB_DIR = JDBC_STORE_PATH + "/testdb";

  private static EntityStore entityStore;
  private static AccessControlManager accessControlManager;
  private static MapBackedLakeTieringIndex tieringIndex;
  private final Config config = Mockito.mock(Config.class);

  /** Map-backed {@link LakeTieringIndex} so each test sets up exactly what it needs. */
  static final class MapBackedLakeTieringIndex implements LakeTieringIndex {
    final Map<NameIdentifier, LakeTieringRef> entries = new HashMap<>();

    void put(NameIdentifier lake, LakeTieringRef ref) {
      entries.put(lake, ref);
    }

    void clear() {
      entries.clear();
    }

    @Override
    public Optional<LakeTieringRef> findByLakeTarget(NameIdentifier lakeTable) {
      return Optional.ofNullable(entries.get(lakeTable));
    }
  }

  @BeforeAll
  public void setUp() throws Exception {
    new File(DB_DIR).mkdirs();

    when(config.get(SERVICE_ADMINS)).thenReturn(Lists.newArrayList("admin"));
    when(config.get(ENTITY_STORE)).thenReturn(RELATIONAL_ENTITY_STORE);
    when(config.get(ENTITY_RELATIONAL_STORE)).thenReturn(DEFAULT_ENTITY_RELATIONAL_STORE);
    when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_URL))
        .thenReturn(String.format("jdbc:h2:file:%s;DB_CLOSE_DELAY=-1;MODE=MYSQL", DB_DIR));
    when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_DRIVER)).thenReturn("org.h2.Driver");
    when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_MAX_CONNECTIONS)).thenReturn(100);
    when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_WAIT_MILLISECONDS)).thenReturn(1000L);
    when(config.get(STORE_TRANSACTION_MAX_SKEW_TIME)).thenReturn(1000L);
    when(config.get(STORE_DELETE_AFTER_TIME)).thenReturn(20 * 60 * 1000L);
    when(config.get(VERSION_RETENTION_COUNT)).thenReturn(1L);
    when(config.get(CATALOG_CACHE_EVICTION_INTERVAL_MS)).thenReturn(1000L);
    when(config.get(Configs.CACHE_ENABLED)).thenReturn(true);
    when(config.get(Configs.CACHE_MAX_ENTRIES)).thenReturn(10_000);
    when(config.get(Configs.CACHE_EXPIRATION_TIME)).thenReturn(3_600_000L);
    when(config.get(Configs.CACHE_WEIGHER_ENABLED)).thenReturn(true);
    when(config.get(Configs.CACHE_STATS_ENABLED)).thenReturn(false);
    when(config.get(Configs.CACHE_IMPLEMENTATION)).thenReturn("caffeine");
    when(config.get(Configs.CACHE_LOCK_SEGMENTS)).thenReturn(16);
    Mockito.doReturn(100000L).when(config).get(TREE_LOCK_MAX_NODE_IN_MEMORY);
    Mockito.doReturn(1000L).when(config).get(TREE_LOCK_MIN_NODE_IN_MEMORY);
    Mockito.doReturn(36000L).when(config).get(TREE_LOCK_CLEAN_INTERVAL);

    FieldUtils.writeField(GravitinoEnv.getInstance(), "lockManager", new LockManager(config), true);

    entityStore = EntityStoreFactory.createEntityStore(config);
    entityStore.initialize(config);

    BaseMetalake metalake =
        BaseMetalake.builder()
            .withId(1L)
            .withName(METALAKE)
            .withAuditInfo(
                AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build())
            .withVersion(SchemaVersion.V_0_1)
            .build();
    entityStore.put(metalake, true);

    CatalogEntity lakeCatalog =
        CatalogEntity.builder()
            .withId(2L)
            .withName(LAKE_CATALOG)
            .withNamespace(Namespace.of(METALAKE))
            .withType(Catalog.Type.RELATIONAL)
            .withProvider("test")
            .withAuditInfo(
                AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build())
            .build();
    entityStore.put(lakeCatalog, true);

    tieringIndex = new MapBackedLakeTieringIndex();
    accessControlManager =
        new AccessControlManager(entityStore, new RandomIdGenerator(), config, tieringIndex);

    FieldUtils.writeField(GravitinoEnv.getInstance(), "entityStore", entityStore, true);
    FieldUtils.writeField(
        GravitinoEnv.getInstance(), "accessControlDispatcher", accessControlManager, true);
    CatalogManager catalogManager = mock(CatalogManager.class);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "catalogManager", catalogManager, true);
    BaseCatalog catalog = mock(BaseCatalog.class);
    when(catalogManager.loadCatalog(any())).thenReturn(catalog);
    when(catalog.getAuthorizationPlugin()).thenReturn(mock(AuthorizationPlugin.class));
  }

  @AfterAll
  public void tearDown() throws Exception {
    if (entityStore != null) {
      entityStore.close();
      entityStore = null;
    }
  }

  private static SecurableObject lakeTableSecurable(Privilege privilege) {
    SecurableObject cat = SecurableObjects.ofCatalog(LAKE_CATALOG, Collections.emptyList());
    SecurableObject schema = SecurableObjects.ofSchema(cat, SCHEMA, Collections.emptyList());
    return SecurableObjects.ofTable(schema, TABLE, Arrays.asList(privilege));
  }

  /**
   * Wiring check: when the {@link LakeTieringIndex} reports the lake table as an ACTIVE tier
   * target, creating a role that requests {@code MODIFY_TABLE} on it is rejected by {@link
   * TieringWriteGuard} <em>before</em> the role row is persisted.
   *
   * <p>This is the primary integration assertion of Phase 3: the guard is wired into the live
   * {@code AccessControlManager.createRole} call path and runs ahead of any entity-store writes.
   */
  @Test
  void createRoleWithModifyTableOnActiveTierTargetIsRejected() {
    tieringIndex.clear();
    tieringIndex.put(
        LAKE_TARGET, new LakeTieringRef(FLUSS_SOURCE, FLUSS_CATALOG, LakeTieringRef.State.ACTIVE));

    List<SecurableObject> objects =
        Collections.singletonList(lakeTableSecurable(Privileges.ModifyTable.allow()));

    ForbiddenException ex =
        assertThrows(
            ForbiddenException.class,
            () ->
                accessControlManager.createRole(
                    METALAKE, "denied_role_" + UUID.randomUUID(), Collections.emptyMap(), objects));
    assertTrue(ex.getMessage().contains(FLUSS_CATALOG));
    assertTrue(ex.getMessage().contains(TABLE));
  }

  /**
   * Symmetric wiring check for {@code AccessControlManager.grantPrivilegeToRole}: granting an
   * additional {@code MODIFY_TABLE} on the same lake table when it is an ACTIVE tier target is
   * rejected by the guard. The role is created with a benign {@code SELECT_TABLE} grant first; the
   * subsequent guard-firing call is the one under test.
   *
   * <p>(The role itself is created with the lake table as the catalog-level securable to avoid the
   * schema-entity lookup that runs after the guard for table-level securables — the test's focus is
   * the grant flow, not the create flow.)
   */
  @Test
  void grantPrivilegeOfModifyTableOnActiveTierTargetIsRejected() {
    tieringIndex.clear();

    // Step 1: create a role with a benign catalog-level securable. No table-level securables yet,
    // so no schema lookup is triggered.
    String role = "grant_denied_role_" + UUID.randomUUID();
    accessControlManager.createRole(
        METALAKE,
        role,
        Collections.emptyMap(),
        Collections.singletonList(
            SecurableObjects.ofCatalog(
                LAKE_CATALOG, Collections.singletonList(Privileges.UseCatalog.allow()))));

    // Step 2: the lake table becomes a tier target.
    tieringIndex.put(
        LAKE_TARGET, new LakeTieringRef(FLUSS_SOURCE, FLUSS_CATALOG, LakeTieringRef.State.ACTIVE));

    // Step 3: an attempt to grant MODIFY_TABLE on the lake table must hit the guard.
    java.util.Set<Privilege> privs = new java.util.HashSet<>();
    privs.add(Privileges.ModifyTable.allow());

    ForbiddenException ex =
        assertThrows(
            ForbiddenException.class,
            () ->
                accessControlManager.grantPrivilegeToRole(
                    METALAKE,
                    role,
                    org.apache.gravitino.MetadataObjects.of(
                        Arrays.asList(LAKE_CATALOG, SCHEMA, TABLE),
                        org.apache.gravitino.MetadataObject.Type.TABLE),
                    privs));
    assertTrue(ex.getMessage().contains(FLUSS_CATALOG));
    assertTrue(ex.getMessage().contains(TABLE));
  }
}
