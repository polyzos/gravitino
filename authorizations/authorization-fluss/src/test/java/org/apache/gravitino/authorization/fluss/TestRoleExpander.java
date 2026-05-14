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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Collections;
import java.util.List;
import org.apache.fluss.security.acl.AclBinding;
import org.apache.fluss.security.acl.OperationType;
import org.apache.fluss.security.acl.PermissionType;
import org.apache.fluss.security.acl.ResourceType;
import org.apache.gravitino.authorization.Privileges;
import org.apache.gravitino.authorization.SecurableObject;
import org.apache.gravitino.authorization.SecurableObjects;
import org.junit.jupiter.api.Test;

/** Pure-mapping tests for {@link RoleExpander} — no Fluss container required. */
class TestRoleExpander {

  @Test
  void selectTableMapsToReadOnTable() {
    SecurableObject so =
        SecurableObjects.ofTable(
            SecurableObjects.ofSchema(
                SecurableObjects.ofCatalog("fluss_streaming", Collections.emptyList()),
                "events",
                Collections.emptyList()),
            "page_views",
            Collections.singletonList(Privileges.SelectTable.allow()));

    List<AclBinding> acls = RoleExpander.expand(RoleExpander.USER_PRINCIPAL_TYPE, "alice", so);

    assertEquals(1, acls.size());
    AclBinding b = acls.get(0);
    assertEquals(ResourceType.TABLE, b.getResource().getType());
    assertEquals(OperationType.READ, b.getAccessControlEntry().getOperationType());
    assertEquals(PermissionType.ALLOW, b.getAccessControlEntry().getPermissionType());
    assertEquals("alice", b.getAccessControlEntry().getPrincipal().getName());
    assertEquals(
        RoleExpander.USER_PRINCIPAL_TYPE, b.getAccessControlEntry().getPrincipal().getType());
  }

  @Test
  void modifyTableExpandsToWriteAndAlter() {
    SecurableObject so =
        SecurableObjects.ofTable(
            SecurableObjects.ofSchema(
                SecurableObjects.ofCatalog("fluss_streaming", Collections.emptyList()),
                "events",
                Collections.emptyList()),
            "page_views",
            Collections.singletonList(Privileges.ModifyTable.allow()));

    List<AclBinding> acls = RoleExpander.expand(RoleExpander.USER_PRINCIPAL_TYPE, "alice", so);

    assertEquals(2, acls.size());
    assertTrue(
        acls.stream()
            .anyMatch(a -> a.getAccessControlEntry().getOperationType() == OperationType.WRITE));
    assertTrue(
        acls.stream()
            .anyMatch(a -> a.getAccessControlEntry().getOperationType() == OperationType.ALTER));
  }

  @Test
  void useSchemaMapsToDescribeOnDatabase() {
    SecurableObject so =
        SecurableObjects.ofSchema(
            SecurableObjects.ofCatalog("fluss_streaming", Collections.emptyList()),
            "events",
            Collections.singletonList(Privileges.UseSchema.allow()));

    List<AclBinding> acls = RoleExpander.expand(RoleExpander.USER_PRINCIPAL_TYPE, "alice", so);

    assertEquals(1, acls.size());
    AclBinding b = acls.get(0);
    assertEquals(ResourceType.DATABASE, b.getResource().getType());
    assertEquals("events", b.getResource().getName());
    assertEquals(OperationType.DESCRIBE, b.getAccessControlEntry().getOperationType());
  }

  @Test
  void createSchemaMapsToCreateOnCluster() {
    SecurableObject so =
        SecurableObjects.ofSchema(
            SecurableObjects.ofCatalog("fluss_streaming", Collections.emptyList()),
            "events",
            Collections.singletonList(Privileges.CreateSchema.allow()));

    List<AclBinding> acls = RoleExpander.expand(RoleExpander.USER_PRINCIPAL_TYPE, "alice", so);

    assertEquals(1, acls.size());
    AclBinding b = acls.get(0);
    assertEquals(ResourceType.CLUSTER, b.getResource().getType());
    assertEquals(OperationType.CREATE, b.getAccessControlEntry().getOperationType());
  }

  @Test
  void groupPrincipalTypeIsHonored() {
    SecurableObject so =
        SecurableObjects.ofTable(
            SecurableObjects.ofSchema(
                SecurableObjects.ofCatalog("fluss_streaming", Collections.emptyList()),
                "events",
                Collections.emptyList()),
            "page_views",
            Collections.singletonList(Privileges.SelectTable.allow()));

    List<AclBinding> acls = RoleExpander.expand(RoleExpander.GROUP_PRINCIPAL_TYPE, "analysts", so);

    assertEquals(1, acls.size());
    assertEquals(
        RoleExpander.GROUP_PRINCIPAL_TYPE,
        acls.get(0).getAccessControlEntry().getPrincipal().getType());
  }

  @Test
  void denyPrivilegesAreSkippedInPhase2a() {
    SecurableObject so =
        SecurableObjects.ofTable(
            SecurableObjects.ofSchema(
                SecurableObjects.ofCatalog("fluss_streaming", Collections.emptyList()),
                "events",
                Collections.emptyList()),
            "page_views",
            Collections.singletonList(Privileges.SelectTable.deny()));

    List<AclBinding> acls = RoleExpander.expand(RoleExpander.USER_PRINCIPAL_TYPE, "alice", so);

    assertNotNull(acls);
    assertEquals(0, acls.size());
  }
}
