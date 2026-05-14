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
package org.apache.gravitino.catalog.lakehouse.paimon.authorization;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.privilege.PrivilegeChecker;
import org.apache.paimon.privilege.PrivilegeManager;
import org.apache.paimon.privilege.PrivilegeType;
import org.junit.jupiter.api.Test;

class TestPaimonTieringPropagator {

  /**
   * Recording stub implementing {@link PrivilegeManager}. Pure interface, no super-ctor surprises
   * to dodge.
   */
  private static final class RecordingPrivilegeManager implements PrivilegeManager {

    String lastUser;
    String lastIdentifier;
    PrivilegeType lastPrivilege;
    String lastCreateUserPassword;
    int createUserCalls;
    int grantCalls;
    int revokeCalls;
    int revokeReturn = 1;
    RuntimeException nextCreateUserError;

    @Override
    public boolean privilegeEnabled() {
      return true;
    }

    @Override
    public void initializePrivilege(String rootPassword) {}

    @Override
    public void createUser(String user, String password) {
      createUserCalls++;
      if (nextCreateUserError != null) {
        RuntimeException err = nextCreateUserError;
        nextCreateUserError = null;
        throw err;
      }
      lastUser = user;
      lastCreateUserPassword = password;
    }

    @Override
    public void dropUser(String user) {}

    @Override
    public void grant(String user, String identifier, PrivilegeType privilege) {
      grantCalls++;
      lastUser = user;
      lastIdentifier = identifier;
      lastPrivilege = privilege;
    }

    @Override
    public int revoke(String user, String identifier, PrivilegeType privilege) {
      revokeCalls++;
      lastUser = user;
      lastIdentifier = identifier;
      lastPrivilege = privilege;
      return revokeReturn;
    }

    @Override
    public void objectRenamed(String oldIdentifier, String newIdentifier) {}

    @Override
    public void objectDropped(String identifier) {}

    @Override
    public PrivilegeChecker getPrivilegeChecker() {
      return null;
    }
  }

  private static final Identifier TABLE = Identifier.create("events", "page_views");

  @Test
  void ensureUserDelegatesToCreateUser() {
    RecordingPrivilegeManager m = new RecordingPrivilegeManager();
    PaimonTieringPropagator propagator = new PaimonTieringPropagator(m);

    propagator.ensureUser("bob", "secret");

    assertEquals(1, m.createUserCalls);
    assertEquals("bob", m.lastUser);
    assertEquals("secret", m.lastCreateUserPassword);
  }

  @Test
  void ensureUserSwallowsAlreadyExists() {
    RecordingPrivilegeManager m = new RecordingPrivilegeManager();
    m.nextCreateUserError = new RuntimeException("User bob already exists");
    PaimonTieringPropagator propagator = new PaimonTieringPropagator(m);

    // Must not throw.
    propagator.ensureUser("bob", "secret");
    propagator.ensureUser("bob", "secret");
    assertEquals(2, m.createUserCalls);
  }

  @Test
  void ensureUserPropagatesUnrelatedRuntimeException() {
    RecordingPrivilegeManager m = new RecordingPrivilegeManager();
    m.nextCreateUserError = new RuntimeException("permission denied");
    PaimonTieringPropagator propagator = new PaimonTieringPropagator(m);

    assertThrows(RuntimeException.class, () -> propagator.ensureUser("bob", "secret"));
  }

  @Test
  void grantSelectDelegatesWithSelectPrivilege() {
    RecordingPrivilegeManager m = new RecordingPrivilegeManager();
    PaimonTieringPropagator propagator = new PaimonTieringPropagator(m);

    propagator.grantSelect("bob", TABLE);

    assertEquals(1, m.grantCalls);
    assertEquals("bob", m.lastUser);
    assertEquals("events.page_views", m.lastIdentifier);
    assertEquals(PrivilegeType.SELECT, m.lastPrivilege);
  }

  @Test
  void revokeSelectReturnsRemovedCount() {
    RecordingPrivilegeManager m = new RecordingPrivilegeManager();
    m.revokeReturn = 2;
    PaimonTieringPropagator propagator = new PaimonTieringPropagator(m);

    int removed = propagator.revokeSelect("bob", TABLE);

    assertEquals(2, removed);
    assertEquals("events.page_views", m.lastIdentifier);
    assertEquals(PrivilegeType.SELECT, m.lastPrivilege);
  }

  @Test
  void revokeSelectZeroRowsIsTolerated() {
    RecordingPrivilegeManager m = new RecordingPrivilegeManager();
    m.revokeReturn = 0;
    PaimonTieringPropagator propagator = new PaimonTieringPropagator(m);

    assertEquals(0, propagator.revokeSelect("bob", TABLE));
  }

  @Test
  void constructorRejectsNullManager() {
    assertThrows(NullPointerException.class, () -> new PaimonTieringPropagator(null));
  }

  @Test
  void grantSelectRejectsNulls() {
    PaimonTieringPropagator propagator =
        new PaimonTieringPropagator(new RecordingPrivilegeManager());
    assertThrows(NullPointerException.class, () -> propagator.grantSelect(null, TABLE));
    assertThrows(NullPointerException.class, () -> propagator.grantSelect("bob", null));
  }

  @Test
  void revokeSelectRejectsNulls() {
    PaimonTieringPropagator propagator =
        new PaimonTieringPropagator(new RecordingPrivilegeManager());
    assertThrows(NullPointerException.class, () -> propagator.revokeSelect(null, TABLE));
    assertThrows(NullPointerException.class, () -> propagator.revokeSelect("bob", null));
  }
}
