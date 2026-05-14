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

import com.google.common.collect.ImmutableSet;
import java.util.Collections;
import org.apache.fluss.security.acl.AccessControlEntry;
import org.apache.fluss.security.acl.AclBinding;
import org.apache.fluss.security.acl.FlussPrincipal;
import org.apache.fluss.security.acl.OperationType;
import org.apache.fluss.security.acl.PermissionType;
import org.apache.fluss.security.acl.Resource;
import org.junit.jupiter.api.Test;

/**
 * Pure set-diff tests for {@link FlussAclReconciler#computeDiff}. These exercise the Gravitino-side
 * reconciliation logic without spinning up a Fluss cluster — the only piece of Fluss surface they
 * touch is the value classes {@link AclBinding} / {@link AccessControlEntry} / {@link Resource}.
 */
class TestFlussAclReconcilerDiff {

  private static AclBinding tableRead(String db, String table, String user) {
    return new AclBinding(
        Resource.table(db, table),
        new AccessControlEntry(
            new FlussPrincipal(user, "User"),
            AccessControlEntry.WILD_CARD_HOST,
            OperationType.READ,
            PermissionType.ALLOW));
  }

  @Test
  void noDriftYieldsEmptyDiff() {
    AclBinding a = tableRead("db", "t1", "alice");
    AclBinding b = tableRead("db", "t2", "bob");

    FlussAclReconciler.Diff d =
        FlussAclReconciler.computeDiff(ImmutableSet.of(a, b), ImmutableSet.of(a, b));

    assertTrue(d.toAdd().isEmpty());
    assertTrue(d.toRemove().isEmpty());
  }

  @Test
  void missingExpectedBindingIsAdded() {
    AclBinding a = tableRead("db", "t1", "alice");

    FlussAclReconciler.Diff d =
        FlussAclReconciler.computeDiff(ImmutableSet.of(a), Collections.emptyList());

    assertEquals(1, d.toAdd().size());
    assertEquals(0, d.toRemove().size());
    assertTrue(d.toAdd().contains(a));
  }

  @Test
  void unexpectedActualBindingIsRemoved() {
    AclBinding rogue = tableRead("db", "t1", "alice");

    FlussAclReconciler.Diff d =
        FlussAclReconciler.computeDiff(Collections.emptySet(), ImmutableSet.of(rogue));

    assertEquals(0, d.toAdd().size());
    assertEquals(1, d.toRemove().size());
    assertTrue(d.toRemove().contains(rogue));
  }

  @Test
  void mixedDriftSplitsCorrectly() {
    AclBinding shared = tableRead("db", "t1", "alice");
    AclBinding missing = tableRead("db", "t2", "alice");
    AclBinding extra = tableRead("db", "t3", "carol");

    FlussAclReconciler.Diff d =
        FlussAclReconciler.computeDiff(
            ImmutableSet.of(shared, missing), ImmutableSet.of(shared, extra));

    assertEquals(ImmutableSet.of(missing), d.toAdd());
    assertEquals(ImmutableSet.of(extra), d.toRemove());
  }
}
