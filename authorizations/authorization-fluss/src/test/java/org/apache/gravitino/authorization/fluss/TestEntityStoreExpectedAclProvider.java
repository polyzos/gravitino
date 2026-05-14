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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.time.Instant;
import java.util.Collections;
import java.util.Set;
import org.apache.fluss.security.acl.AclBinding;
import org.apache.fluss.security.acl.OperationType;
import org.apache.fluss.security.acl.ResourceType;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.authorization.Privileges;
import org.apache.gravitino.authorization.SecurableObject;
import org.apache.gravitino.authorization.SecurableObjects;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.CatalogEntity;
import org.apache.gravitino.meta.GroupEntity;
import org.apache.gravitino.meta.RoleEntity;
import org.apache.gravitino.meta.UserEntity;
import org.apache.gravitino.utils.NamespaceUtil;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Drives {@link EntityStoreExpectedAclProvider} against a real (in-memory) {@link
 * org.apache.gravitino.EntityStore} fake. Covers the production path end-to-end without spinning up
 * a Fluss container — all Fluss types involved are value-objects.
 */
class TestEntityStoreExpectedAclProvider {

  private static final String METALAKE = "prod";
  private static final String FLUSS_CATALOG = "fluss_streaming";
  private static final String MYSQL_CATALOG = "mysql_oltp";

  private InMemoryEntityStoreFake store;
  private EntityStoreExpectedAclProvider provider;

  @BeforeEach
  void setUp() {
    store = new InMemoryEntityStoreFake();
    provider = new EntityStoreExpectedAclProvider(METALAKE, store);
    seedCatalogs();
  }

  @Test
  void emptyMetalakeYieldsEmptyExpectedSet() {
    assertEquals(0, provider.expected().size());
  }

  @Test
  void userWithSelectTableOnFlussTableProducesReadBinding() {
    store
        .withEntity(
            roleFor(
                "stream_reader",
                tableSo(FLUSS_CATALOG, "events", "page_views", Privileges.SelectTable.allow())))
        .withEntity(userFor("alice", "stream_reader"));

    Set<AclBinding> acls = provider.expected();

    assertEquals(1, acls.size());
    AclBinding b = acls.iterator().next();
    assertEquals(ResourceType.TABLE, b.getResource().getType());
    assertEquals(OperationType.READ, b.getAccessControlEntry().getOperationType());
    assertEquals("alice", b.getAccessControlEntry().getPrincipal().getName());
    assertEquals(
        RoleExpander.USER_PRINCIPAL_TYPE, b.getAccessControlEntry().getPrincipal().getType());
  }

  @Test
  void securablesInNonFlussCatalogsAreFilteredOut() {
    store
        .withEntity(
            roleFor(
                "mixed_role",
                tableSo(FLUSS_CATALOG, "events", "page_views", Privileges.SelectTable.allow()),
                tableSo(MYSQL_CATALOG, "ops", "orders", Privileges.SelectTable.allow())))
        .withEntity(userFor("alice", "mixed_role"));

    Set<AclBinding> acls = provider.expected();

    // Only the Fluss securable should expand; the MySQL one is filtered.
    assertEquals(1, acls.size());
    assertTrue(
        acls.stream().allMatch(a -> a.getResource().getName().startsWith("events.")),
        "Expected only events.* table bindings, got: " + acls);
  }

  @Test
  void groupGrantUsesGroupPrincipalType() {
    store
        .withEntity(
            roleFor(
                "analyst_role",
                tableSo(FLUSS_CATALOG, "events", "page_views", Privileges.SelectTable.allow())))
        .withEntity(groupFor("analysts", "analyst_role"));

    Set<AclBinding> acls = provider.expected();

    assertEquals(1, acls.size());
    AclBinding b = acls.iterator().next();
    assertEquals(
        RoleExpander.GROUP_PRINCIPAL_TYPE, b.getAccessControlEntry().getPrincipal().getType());
    assertEquals("analysts", b.getAccessControlEntry().getPrincipal().getName());
  }

  @Test
  void modifyTableExpandsToWriteAndAlter() {
    store
        .withEntity(
            roleFor(
                "writer",
                tableSo(FLUSS_CATALOG, "events", "clicks", Privileges.ModifyTable.allow())))
        .withEntity(userFor("bob", "writer"));

    Set<AclBinding> acls = provider.expected();

    assertEquals(2, acls.size());
    assertTrue(
        acls.stream()
            .anyMatch(a -> a.getAccessControlEntry().getOperationType() == OperationType.WRITE));
    assertTrue(
        acls.stream()
            .anyMatch(a -> a.getAccessControlEntry().getOperationType() == OperationType.ALTER));
  }

  @Test
  void staleRoleReferenceIsSkippedSilently() {
    // User references a role that doesn't exist; provider should skip without throwing.
    store.withEntity(userFor("alice", "nonexistent_role"));
    assertEquals(0, provider.expected().size());
  }

  @Test
  void multiplePrincipalsAggregateIntoOneSet() {
    store
        .withEntity(
            roleFor(
                "r1",
                tableSo(FLUSS_CATALOG, "events", "page_views", Privileges.SelectTable.allow())))
        .withEntity(
            roleFor(
                "r2", tableSo(FLUSS_CATALOG, "events", "clicks", Privileges.SelectTable.allow())))
        .withEntity(userFor("alice", "r1"))
        .withEntity(userFor("bob", "r2"))
        .withEntity(groupFor("analysts", "r1"));

    Set<AclBinding> acls = provider.expected();

    assertEquals(3, acls.size());
    assertTrue(
        acls.stream()
            .anyMatch(a -> "alice".equals(a.getAccessControlEntry().getPrincipal().getName())));
    assertTrue(
        acls.stream()
            .anyMatch(a -> "bob".equals(a.getAccessControlEntry().getPrincipal().getName())));
    assertTrue(
        acls.stream()
            .anyMatch(a -> "analysts".equals(a.getAccessControlEntry().getPrincipal().getName())));
  }

  // ── Helpers ────────────────────────────────────────────────────────────

  private void seedCatalogs() {
    store
        .withEntity(catalogEntity(FLUSS_CATALOG, "fluss"))
        .withEntity(catalogEntity(MYSQL_CATALOG, "jdbc-mysql"));
  }

  private CatalogEntity catalogEntity(String name, String provider) {
    return CatalogEntity.builder()
        .withId(1L)
        .withName(name)
        .withNamespace(Namespace.of(METALAKE))
        .withType(Catalog.Type.RELATIONAL)
        .withProvider(provider)
        .withAuditInfo(audit())
        .build();
  }

  private RoleEntity roleFor(String name, SecurableObject... securables) {
    return RoleEntity.builder()
        .withId(1L)
        .withName(name)
        .withNamespace(NamespaceUtil.ofRole(METALAKE))
        .withAuditInfo(audit())
        .withProperties(ImmutableMap.of())
        .withSecurableObjects(ImmutableList.copyOf(securables))
        .build();
  }

  private UserEntity userFor(String name, String... roleNames) {
    return UserEntity.builder()
        .withId(1L)
        .withName(name)
        .withNamespace(NamespaceUtil.ofUser(METALAKE))
        .withRoleNames(ImmutableList.copyOf(roleNames))
        .withRoleIds(Collections.emptyList())
        .withAuditInfo(audit())
        .build();
  }

  private GroupEntity groupFor(String name, String... roleNames) {
    return GroupEntity.builder()
        .withId(1L)
        .withName(name)
        .withNamespace(NamespaceUtil.ofGroup(METALAKE))
        .withRoleNames(ImmutableList.copyOf(roleNames))
        .withRoleIds(Collections.emptyList())
        .withAuditInfo(audit())
        .build();
  }

  private SecurableObject tableSo(
      String catalog, String schema, String table, org.apache.gravitino.authorization.Privilege p) {
    return SecurableObjects.ofTable(
        SecurableObjects.ofSchema(
            SecurableObjects.ofCatalog(catalog, Collections.emptyList()),
            schema,
            Collections.emptyList()),
        table,
        Collections.singletonList(p));
  }

  private AuditInfo audit() {
    return AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build();
  }
}
