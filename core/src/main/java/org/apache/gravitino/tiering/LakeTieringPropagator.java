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

import java.util.List;
import org.apache.gravitino.authorization.Role;
import org.apache.gravitino.authorization.User;

/**
 * Hook invoked from {@code PermissionManager} after a successful role-to-user grant or revoke so
 * Gravitino can propagate the resulting effective privileges to lake-side authorizers that need
 * out-of-band synchronisation (today: Paimon's native privilege subsystem).
 *
 * <p>The Iceberg leg does <em>not</em> need this hook because Gravitino's iceberg-rest-server
 * interceptor evaluates roles at request time directly from the entity store. The hook exists for
 * lake formats that have their own ACL store and require Gravitino to push grants into it.
 *
 * <p>Implementations are responsible for filtering to securables they own (e.g. Paimon catalogs)
 * and for skipping non-tier-managed tables. {@link #NOOP} is the default when no streaming
 * integration is configured.
 */
public interface LakeTieringPropagator {

  /**
   * Called when {@code roles} have been granted to {@code user}. The implementation walks the
   * roles' securables and propagates {@code SELECT_TABLE} grants to any lake-side authorizer that
   * needs them.
   *
   * @param roles the roles that were granted (non-null).
   * @param user the user receiving the roles (non-null).
   */
  void onGrantedRolesToUser(List<Role> roles, User user);

  /**
   * Called when {@code roles} have been revoked from {@code user}. Symmetric to {@link
   * #onGrantedRolesToUser}.
   *
   * @param roles the roles that were revoked (non-null).
   * @param user the user losing the roles (non-null).
   */
  void onRevokedRolesFromUser(List<Role> roles, User user);

  /** A propagator that does nothing — the default when no streaming integration is configured. */
  LakeTieringPropagator NOOP =
      new LakeTieringPropagator() {
        @Override
        public void onGrantedRolesToUser(List<Role> roles, User user) {}

        @Override
        public void onRevokedRolesFromUser(List<Role> roles, User user) {}
      };
}
