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

import java.util.Objects;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.privilege.PrivilegeManager;
import org.apache.paimon.privilege.PrivilegeType;
import org.apache.paimon.privilege.PrivilegedCatalog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Pushes Gravitino {@code SELECT_TABLE} grants onto Paimon's native privilege subsystem via the
 * {@link PrivilegeManager} Java API. Uses the in-process Java API directly — no SQL session, no
 * procedure dispatch — symmetric to {@code authorization-fluss} calling {@code Admin.createAcls}.
 *
 * <p>This is NOT an {@code AuthorizationPlugin} SPI implementation. It is invoked from {@code
 * RoleManager} only when a granted/revoked role's securable resolves to a Paimon lake table that
 * was registered by {@code FlussLakeTableRegistrar} (i.e. carries the {@code
 * gravitino.tiering.source} property).
 *
 * <p>The propagator accepts a {@link PrivilegeManager} directly rather than a {@link
 * PrivilegedCatalog} for two reasons: (1) production wiring already holds a {@code
 * PrivilegedCatalog} and can obtain its manager via {@link PrivilegedCatalog#privilegeManager()};
 * (2) unit tests can stub the {@code PrivilegeManager} interface without the heavy {@code
 * PrivilegedCatalog} constructor dependencies.
 *
 * <p>Idempotency contract:
 *
 * <ul>
 *   <li>{@link #ensureUser(String, String)} swallows the "user already exists" runtime exception
 *       Paimon throws on the second call.
 *   <li>{@link #grantSelect(String, Identifier)} delegates to {@link PrivilegeManager#grant};
 *       Paimon's storage layer treats double grants as no-ops.
 *   <li>{@link #revokeSelect(String, Identifier)} delegates to {@link PrivilegeManager#revoke}
 *       which returns the number of rows removed (0 if absent).
 * </ul>
 */
public final class PaimonTieringPropagator {

  private static final Logger LOG = LoggerFactory.getLogger(PaimonTieringPropagator.class);

  private final PrivilegeManager privileges;

  /**
   * Constructs a new propagator over an already-initialised {@link PrivilegeManager}.
   *
   * @param privileges the Paimon privilege manager (non-null). In production, obtain via {@link
   *     PrivilegedCatalog#privilegeManager()}.
   */
  public PaimonTieringPropagator(PrivilegeManager privileges) {
    this.privileges = Objects.requireNonNull(privileges, "privileges");
  }

  /**
   * Ensures the given Paimon user exists. Tolerates "already exists" runtime failures and treats
   * them as a no-op.
   *
   * @param user the Paimon username (non-null).
   * @param generatedToken a propagator-generated password used iff the user must be created. Has no
   *     effect when the user already exists.
   */
  public void ensureUser(String user, String generatedToken) {
    Objects.requireNonNull(user, "user");
    Objects.requireNonNull(generatedToken, "generatedToken");
    try {
      privileges.createUser(user, generatedToken);
    } catch (RuntimeException e) {
      // Paimon throws a generic RuntimeException with a message like
      // "User X already exists". Treat as idempotent; bubble up anything else.
      String msg = e.getMessage();
      if (msg != null && msg.contains("already exists")) {
        LOG.debug("Paimon user {} already exists; createUser is idempotent", user);
        return;
      }
      throw e;
    }
  }

  /**
   * Grants {@link PrivilegeType#SELECT} on the given Paimon table to {@code user}.
   *
   * @param user the Paimon username (non-null).
   * @param table the Paimon table identifier (non-null).
   */
  public void grantSelect(String user, Identifier table) {
    Objects.requireNonNull(user, "user");
    Objects.requireNonNull(table, "table");
    privileges.grant(user, table.getFullName(), PrivilegeType.SELECT);
    LOG.debug("Granted SELECT on {} to Paimon user {}", table, user);
  }

  /**
   * Revokes {@link PrivilegeType#SELECT} on the given Paimon table from {@code user}. Tolerated
   * no-op if the grant was not present.
   *
   * @param user the Paimon username (non-null).
   * @param table the Paimon table identifier (non-null).
   * @return the number of grant rows removed (0 if none).
   */
  public int revokeSelect(String user, Identifier table) {
    Objects.requireNonNull(user, "user");
    Objects.requireNonNull(table, "table");
    int removed = privileges.revoke(user, table.getFullName(), PrivilegeType.SELECT);
    LOG.debug("Revoked SELECT on {} from Paimon user {} ({} rows)", table, user, removed);
    return removed;
  }
}
