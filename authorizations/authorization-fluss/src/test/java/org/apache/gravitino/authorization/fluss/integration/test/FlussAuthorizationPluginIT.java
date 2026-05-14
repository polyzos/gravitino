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
package org.apache.gravitino.authorization.fluss.integration.test;

import static org.apache.gravitino.catalog.fluss.FlussPropertyKeys.BOOTSTRAP_SERVERS;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.time.Instant;
import java.util.Collection;
import java.util.Collections;
import java.util.Map;
import java.util.UUID;
import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.security.acl.AclBinding;
import org.apache.fluss.security.acl.AclBindingFilter;
import org.apache.fluss.security.acl.OperationType;
import org.apache.fluss.security.acl.ResourceType;
import org.apache.gravitino.authorization.Privileges;
import org.apache.gravitino.authorization.Role;
import org.apache.gravitino.authorization.SecurableObject;
import org.apache.gravitino.authorization.SecurableObjects;
import org.apache.gravitino.authorization.User;
import org.apache.gravitino.authorization.fluss.FlussAuthorizationPlugin;
import org.apache.gravitino.authorization.fluss.RoleExpander;
import org.apache.gravitino.catalog.fluss.FlussConnectorOps;
import org.apache.gravitino.integration.test.container.ContainerSuite;
import org.apache.gravitino.integration.test.container.FlussContainer;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.RoleEntity;
import org.apache.gravitino.meta.UserEntity;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Integration test for {@link FlussAuthorizationPlugin} against a real Fluss cluster with the
 * authorizer enabled (see {@link ContainerSuite#startFlussContainer()}). Every assertion is
 * cross-checked by calling {@code admin.listAcls(AclBindingFilter.ANY)} directly so the test fails
 * if our plugin and Fluss disagree about which {@code AclBinding}s exist.
 *
 * <p>Same philosophy as {@code CatalogFlussIT} — no Mockito, no Gravitino-server boot.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public class FlussAuthorizationPluginIT {

  private static final Logger LOG = LoggerFactory.getLogger(FlussAuthorizationPluginIT.class);
  private static final ContainerSuite CONTAINERS = ContainerSuite.getInstance();
  private static final String METALAKE = "test_metalake";
  private static final String CATALOG = "fluss_streaming";

  private FlussAuthorizationPlugin plugin;
  private Connection adminConn;
  private String testDb;

  @BeforeAll
  public void setUp() throws Exception {
    Assumptions.assumeTrue(isDockerAvailable(), "Skipping: Docker daemon not reachable");
    CONTAINERS.startFlussContainer();
    FlussContainer coordinator = CONTAINERS.getFlussCoordinatorContainer();
    String bootstrapServers = coordinator.getBootstrapServers();
    LOG.info("Fluss bootstrap.servers = {}", bootstrapServers);

    Map<String, String> props = ImmutableMap.of(BOOTSTRAP_SERVERS, bootstrapServers);
    plugin = new FlussAuthorizationPlugin(METALAKE, props);

    Configuration cfg = new Configuration();
    cfg.setString("bootstrap.servers", bootstrapServers);
    adminConn = ConnectionFactory.createConnection(cfg);

    // Per-class database so independent runs don't collide on ACL state.
    testDb = "acl_it_" + UUID.randomUUID().toString().replace("-", "").substring(0, 8);
  }

  @AfterAll
  public void tearDown() throws Exception {
    if (plugin != null) {
      plugin.close();
    }
    if (adminConn != null) {
      adminConn.close();
    }
  }

  @AfterEach
  public void cleanAcls() throws Exception {
    // Drop every ACL between tests so each one sees a clean slate.
    try (Admin admin = adminConn.getAdmin()) {
      admin.dropAcls(Collections.singletonList(AclBindingFilter.ANY)).all().get();
    }
  }

  // ── Tests ──────────────────────────────────────────────────────────────

  @Test
  public void grantSelectTablePushesReadAclThatAdminCanSee() throws Exception {
    Role role = roleWith("stream_reader", tableSo("page_views", Privileges.SelectTable.allow()));
    User alice = userNamed("alice");

    Boolean ok = plugin.onGrantedRolesToUser(ImmutableList.of(role), alice);
    Assertions.assertTrue(ok);

    Collection<AclBinding> acls = listAllAcls();
    Assertions.assertTrue(
        acls.stream()
            .anyMatch(
                a ->
                    a.getResource().getType() == ResourceType.TABLE
                        && testDb.equals(extractDb(a.getResource().getName()))
                        && "page_views".equals(extractTable(a.getResource().getName()))
                        && a.getAccessControlEntry().getOperationType() == OperationType.READ
                        && "alice".equals(a.getAccessControlEntry().getPrincipal().getName())
                        && RoleExpander.USER_PRINCIPAL_TYPE.equals(
                            a.getAccessControlEntry().getPrincipal().getType())),
        "Expected a TABLE/READ/ALLOW binding for User:alice but got " + acls);
  }

  @Test
  public void grantModifyTablePushesBothWriteAndAlter() throws Exception {
    Role role = roleWith("stream_writer", tableSo("events", Privileges.ModifyTable.allow()));
    User bob = userNamed("bob");

    plugin.onGrantedRolesToUser(ImmutableList.of(role), bob);

    Collection<AclBinding> acls = listAllAcls();
    Assertions.assertTrue(
        acls.stream()
            .anyMatch(
                a ->
                    a.getAccessControlEntry().getOperationType() == OperationType.WRITE
                        && "bob".equals(a.getAccessControlEntry().getPrincipal().getName())),
        "Expected a WRITE binding for User:bob");
    Assertions.assertTrue(
        acls.stream()
            .anyMatch(
                a ->
                    a.getAccessControlEntry().getOperationType() == OperationType.ALTER
                        && "bob".equals(a.getAccessControlEntry().getPrincipal().getName())),
        "Expected an ALTER binding for User:bob");
  }

  @Test
  public void revokeRemovesThePreviouslyGrantedAcl() throws Exception {
    Role role = roleWith("stream_reader", tableSo("page_views", Privileges.SelectTable.allow()));
    User alice = userNamed("alice");

    plugin.onGrantedRolesToUser(ImmutableList.of(role), alice);
    Assertions.assertFalse(
        listAllAcls().isEmpty(), "Pre-condition: grant created at least one ACL");

    plugin.onRevokedRolesFromUser(ImmutableList.of(role), alice);
    Collection<AclBinding> after = listAllAcls();
    Assertions.assertTrue(
        after.stream()
            .noneMatch(a -> "alice".equals(a.getAccessControlEntry().getPrincipal().getName())),
        "Expected no ACLs left for User:alice but got " + after);
  }

  @Test
  public void groupGrantUsesGroupPrincipalType() throws Exception {
    Role role = roleWith("analyst_role", tableSo("page_views", Privileges.SelectTable.allow()));
    // The plugin only needs the group's name; a minimal stub suffices here.
    org.apache.gravitino.authorization.Group analysts = groupNamed("analysts");

    plugin.onGrantedRolesToGroup(ImmutableList.of(role), analysts);

    Collection<AclBinding> acls = listAllAcls();
    Assertions.assertTrue(
        acls.stream()
            .anyMatch(
                a ->
                    "analysts".equals(a.getAccessControlEntry().getPrincipal().getName())
                        && RoleExpander.GROUP_PRINCIPAL_TYPE.equals(
                            a.getAccessControlEntry().getPrincipal().getType())),
        "Expected a Group:analysts binding but got " + acls);
  }

  @Test
  public void onUserRemovedDropsEveryAclForThatPrincipal() throws Exception {
    Role role1 = roleWith("r1", tableSo("page_views", Privileges.SelectTable.allow()));
    Role role2 = roleWith("r2", tableSo("clicks", Privileges.ModifyTable.allow()));
    User alice = userNamed("alice");

    plugin.onGrantedRolesToUser(ImmutableList.of(role1, role2), alice);
    Assertions.assertTrue(
        listAllAcls().stream()
            .anyMatch(a -> "alice".equals(a.getAccessControlEntry().getPrincipal().getName())),
        "Pre-condition: ACLs for alice are present");

    plugin.onUserRemoved(alice);

    Collection<AclBinding> after = listAllAcls();
    Assertions.assertTrue(
        after.stream()
            .noneMatch(a -> "alice".equals(a.getAccessControlEntry().getPrincipal().getName())),
        "Expected zero ACLs left for User:alice after onUserRemoved but got " + after);
  }

  @Test
  public void securableObjectsOutsideFlussScopeAreSilentlyIgnored() throws Exception {
    // A FILESET privilege has no Fluss-side equivalent; it should not throw and should not
    // produce any ACL.
    SecurableObject fileset =
        SecurableObjects.ofFileset(
            SecurableObjects.ofSchema(
                SecurableObjects.ofCatalog(CATALOG, Collections.emptyList()),
                testDb,
                Collections.emptyList()),
            "raw_files",
            Collections.singletonList(Privileges.ReadFileset.allow()));
    Role role =
        RoleEntity.builder()
            .withId(1L)
            .withName("fs_reader")
            .withAuditInfo(emptyAudit())
            .withSecurableObjects(ImmutableList.of(fileset))
            .build();

    plugin.onGrantedRolesToUser(ImmutableList.of(role), userNamed("alice"));

    Collection<AclBinding> acls = listAllAcls();
    Assertions.assertTrue(
        acls.stream()
            .noneMatch(a -> "alice".equals(a.getAccessControlEntry().getPrincipal().getName())),
        "Expected no ACLs for non-Fluss securable but got " + acls);
  }

  @Test
  public void outOfBandAclDeletionIsReconciledByReconciler() throws Exception {
    // 1. Grant SELECT_TABLE via the plugin (creates the ACL we expect Fluss to keep).
    Role role = roleWith("stream_reader", tableSo("page_views", Privileges.SelectTable.allow()));
    User alice = userNamed("alice");
    plugin.onGrantedRolesToUser(ImmutableList.of(role), alice);

    Collection<AclBinding> created = listAllAcls();
    AclBinding expected =
        created.stream()
            .filter(a -> "alice".equals(a.getAccessControlEntry().getPrincipal().getName()))
            .filter(
                a ->
                    a.getAccessControlEntry().getOperationType()
                        == org.apache.fluss.security.acl.OperationType.READ)
            .findFirst()
            .orElseThrow(() -> new AssertionError("expected the grant to create a READ binding"));

    // 2. Drop it out-of-band — simulates a sysadmin running `fluss-cli acl delete`.
    try (Admin admin = adminConn.getAdmin()) {
      admin
          .dropAcls(
              Collections.singletonList(
                  new AclBindingFilter(
                      new org.apache.fluss.security.acl.ResourceFilter(
                          expected.getResource().getType(), expected.getResource().getName()),
                      new org.apache.fluss.security.acl.AccessControlEntryFilter(
                          expected.getAccessControlEntry().getPrincipal(),
                          expected.getAccessControlEntry().getHost(),
                          expected.getAccessControlEntry().getOperationType(),
                          expected.getAccessControlEntry().getPermissionType()))))
          .all()
          .get();
    }
    Assertions.assertTrue(
        listAllAcls().stream()
            .noneMatch(a -> "alice".equals(a.getAccessControlEntry().getPrincipal().getName())),
        "Pre-condition: out-of-band drop should have removed the binding");

    // 3. Run one reconciler tick against a fixed expected set; the binding should come back.
    FlussConnectorOps reconcilerOps = freshOps();
    try {
      org.apache.gravitino.authorization.fluss.FlussAclReconciler reconciler =
          new org.apache.gravitino.authorization.fluss.FlussAclReconciler(
              reconcilerOps, () -> com.google.common.collect.ImmutableSet.of(expected));
      try {
        reconciler.reconcileOnce();
      } finally {
        reconciler.close();
      }
    } finally {
      reconcilerOps.close();
    }

    Assertions.assertTrue(
        listAllAcls().stream()
            .anyMatch(
                a ->
                    "alice".equals(a.getAccessControlEntry().getPrincipal().getName())
                        && a.getAccessControlEntry().getOperationType()
                            == org.apache.fluss.security.acl.OperationType.READ),
        "Expected the reconciler to have re-created the dropped READ binding for User:alice");
  }

  // ── Helpers ────────────────────────────────────────────────────────────

  private FlussConnectorOps freshOps() {
    String bootstrap = CONTAINERS.getFlussCoordinatorContainer().getBootstrapServers();
    Configuration cfg = new Configuration();
    cfg.setString("bootstrap.servers", bootstrap);
    return new FlussConnectorOps(
        ConnectionFactory.createConnection(cfg),
        org.apache.gravitino.catalog.fluss.FlussPropertyKeys.DEFAULT_REQUEST_TIMEOUT_MS);
  }

  private Role roleWith(String name, SecurableObject so) {
    return RoleEntity.builder()
        .withId(1L)
        .withName(name)
        .withAuditInfo(emptyAudit())
        .withSecurableObjects(ImmutableList.of(so))
        .build();
  }

  private SecurableObject tableSo(
      String tableName, org.apache.gravitino.authorization.Privilege p) {
    return SecurableObjects.ofTable(
        SecurableObjects.ofSchema(
            SecurableObjects.ofCatalog(CATALOG, Collections.emptyList()),
            testDb,
            Collections.emptyList()),
        tableName,
        Collections.singletonList(p));
  }

  private User userNamed(String name) {
    return UserEntity.builder()
        .withId(1L)
        .withName(name)
        .withRoleNames(Collections.emptyList())
        .withRoleIds(Collections.emptyList())
        .withAuditInfo(emptyAudit())
        .build();
  }

  private org.apache.gravitino.authorization.Group groupNamed(String name) {
    return org.apache.gravitino.meta.GroupEntity.builder()
        .withId(1L)
        .withName(name)
        .withRoleNames(Collections.emptyList())
        .withRoleIds(Collections.emptyList())
        .withAuditInfo(emptyAudit())
        .build();
  }

  private AuditInfo emptyAudit() {
    return AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build();
  }

  private Collection<AclBinding> listAllAcls() throws Exception {
    try (Admin admin = adminConn.getAdmin()) {
      return admin.listAcls(AclBindingFilter.ANY).get();
    }
  }

  /**
   * Fluss table-resource names use a splitter (see {@code Resource.TABLE_SPLITTER}). Extracts the
   * database segment from a {@code "<db><sep><table>"} resource name.
   */
  private static String extractDb(String resourceName) {
    int sep = resourceName.indexOf('.');
    return sep < 0 ? resourceName : resourceName.substring(0, sep);
  }

  private static String extractTable(String resourceName) {
    int sep = resourceName.indexOf('.');
    return sep < 0 ? resourceName : resourceName.substring(sep + 1);
  }

  private static boolean isDockerAvailable() {
    try {
      return org.testcontainers.DockerClientFactory.instance().isDockerAvailable();
    } catch (Exception e) {
      return false;
    }
  }
}
