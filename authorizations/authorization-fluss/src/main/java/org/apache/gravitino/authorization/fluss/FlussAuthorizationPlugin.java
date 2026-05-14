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

import com.google.common.annotations.VisibleForTesting;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.security.acl.AccessControlEntryFilter;
import org.apache.fluss.security.acl.AclBinding;
import org.apache.fluss.security.acl.AclBindingFilter;
import org.apache.fluss.security.acl.FlussPrincipal;
import org.apache.fluss.security.acl.OperationType;
import org.apache.fluss.security.acl.PermissionType;
import org.apache.fluss.security.acl.ResourceFilter;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.authorization.Group;
import org.apache.gravitino.authorization.MetadataObjectChange;
import org.apache.gravitino.authorization.Owner;
import org.apache.gravitino.authorization.Role;
import org.apache.gravitino.authorization.RoleChange;
import org.apache.gravitino.authorization.SecurableObject;
import org.apache.gravitino.authorization.User;
import org.apache.gravitino.catalog.fluss.FlussConfigs;
import org.apache.gravitino.catalog.fluss.FlussConnectorOps;
import org.apache.gravitino.catalog.fluss.FlussPropertyKeys;
import org.apache.gravitino.connector.authorization.AuthorizationPlugin;
import org.apache.gravitino.exceptions.AuthorizationPluginException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Phase 2a Fluss authorization plugin. Synchronously pushes Gravitino role grants/revokes into
 * Fluss as {@link AclBinding}s through the Fluss {@code Admin} API.
 *
 * <p>SPI methods that have no Fluss-side counterpart (user/group lifecycle, role lifecycle,
 * metadata change) are implemented as idempotent no-ops that return {@code true}: Gravitino is
 * still the source of truth for those, and pushing them into Fluss only makes sense for grants on
 * Fluss securable objects.
 */
public class FlussAuthorizationPlugin implements AuthorizationPlugin {

  private static final Logger LOG = LoggerFactory.getLogger(FlussAuthorizationPlugin.class);

  private final String metalake;
  private final FlussConnectorOps ops;
  private final FlussAclReconciler reconciler;

  /**
   * Production constructor; resolves a Fluss {@link Connection} from the catalog config map and
   * optionally starts the ACL reconciler when {@code reconcile.interval-ms} > 0. The reconciler
   * shares the plugin's {@link FlussConnectorOps} so both push paths go through the same
   * exception-translation / timeout helper.
   */
  public FlussAuthorizationPlugin(String metalake, Map<String, String> config) {
    this.metalake = metalake;
    this.ops = openOps(config);
    long intervalMs =
        parseLongOrDefault(
            config.get(FlussPropertyKeys.RECONCILE_INTERVAL_MS),
            FlussPropertyKeys.DEFAULT_RECONCILE_INTERVAL_MS);
    if (intervalMs > 0) {
      this.reconciler =
          new FlussAclReconciler(this.ops, new EntityStoreExpectedAclProvider(metalake));
      this.reconciler.start(intervalMs);
      LOG.info("Started Fluss ACL reconciler for metalake={} interval={}ms", metalake, intervalMs);
    } else {
      this.reconciler = null;
    }
  }

  /** Test/IT constructor — caller-supplied {@link FlussConnectorOps}, no reconciler. */
  @VisibleForTesting
  FlussAuthorizationPlugin(String metalake, FlussConnectorOps ops) {
    this.metalake = metalake;
    this.ops = ops;
    this.reconciler = null;
  }

  private static FlussConnectorOps openOps(Map<String, String> config) {
    Configuration flussConfig = FlussConfigs.fromProperties(config);
    Connection connection = ConnectionFactory.createConnection(flussConfig);
    return new FlussConnectorOps(connection, FlussConfigs.requestTimeoutMs(config));
  }

  private static long parseLongOrDefault(String v, long fallback) {
    if (v == null) {
      return fallback;
    }
    try {
      return Long.parseLong(v);
    } catch (NumberFormatException e) {
      return fallback;
    }
  }

  // ---------- Role grant / revoke (the only methods that touch Fluss in Phase 2a) ----------

  @Override
  public Boolean onGrantedRolesToUser(List<Role> roles, User user)
      throws AuthorizationPluginException {
    return pushGrant(roles, RoleExpander.USER_PRINCIPAL_TYPE, user.name());
  }

  @Override
  public Boolean onRevokedRolesFromUser(List<Role> roles, User user)
      throws AuthorizationPluginException {
    return pushRevoke(roles, RoleExpander.USER_PRINCIPAL_TYPE, user.name());
  }

  @Override
  public Boolean onGrantedRolesToGroup(List<Role> roles, Group group)
      throws AuthorizationPluginException {
    return pushGrant(roles, RoleExpander.GROUP_PRINCIPAL_TYPE, group.name());
  }

  @Override
  public Boolean onRevokedRolesFromGroup(List<Role> roles, Group group)
      throws AuthorizationPluginException {
    return pushRevoke(roles, RoleExpander.GROUP_PRINCIPAL_TYPE, group.name());
  }

  private Boolean pushGrant(List<Role> roles, String principalType, String principalName) {
    List<AclBinding> bindings = expand(roles, principalType, principalName);
    if (bindings.isEmpty()) {
      return true;
    }
    try {
      ops.withAdmin(
          "createAcls",
          admin -> admin.createAcls(bindings).all(),
          "metalake",
          metalake,
          "principal",
          principalType + ":" + principalName,
          "size",
          bindings.size());
      return true;
    } catch (RuntimeException e) {
      throw new AuthorizationPluginException(
          e, "Failed to push Fluss ACL grant: %s", e.getMessage());
    }
  }

  private Boolean pushRevoke(List<Role> roles, String principalType, String principalName) {
    List<AclBinding> bindings = expand(roles, principalType, principalName);
    if (bindings.isEmpty()) {
      return true;
    }
    List<AclBindingFilter> filters =
        bindings.stream().map(FlussAuthorizationPlugin::toFilter).collect(Collectors.toList());
    try {
      ops.withAdmin(
          "dropAcls",
          admin -> admin.dropAcls(filters).all(),
          "metalake",
          metalake,
          "principal",
          principalType + ":" + principalName,
          "size",
          filters.size());
      return true;
    } catch (RuntimeException e) {
      throw new AuthorizationPluginException(e, "Failed to revoke Fluss ACL: %s", e.getMessage());
    }
  }

  private static List<AclBinding> expand(
      List<Role> roles, String principalType, String principalName) {
    List<AclBinding> out = new ArrayList<>();
    for (Role r : roles) {
      for (SecurableObject so : r.securableObjects()) {
        if (!isFlussRelevant(so)) {
          continue;
        }
        out.addAll(RoleExpander.expand(principalType, principalName, so));
      }
    }
    return out;
  }

  /**
   * Whether a securable maps to a Fluss resource. Phase 2a accepts SCHEMA and TABLE; anything else
   * is ignored.
   */
  private static boolean isFlussRelevant(SecurableObject so) {
    return so.type() == MetadataObject.Type.SCHEMA || so.type() == MetadataObject.Type.TABLE;
  }

  private static AclBindingFilter toFilter(AclBinding b) {
    return AclBindings.toFilter(b);
  }

  // ---------- No-op SPI methods (Gravitino-only entities, nothing to push into Fluss) ----------

  @Override
  public Boolean onUserAdded(User user) throws AuthorizationPluginException {
    return true;
  }

  @Override
  public Boolean onUserRemoved(User user) throws AuthorizationPluginException {
    return dropAllForPrincipal(RoleExpander.USER_PRINCIPAL_TYPE, user.name());
  }

  @Override
  public Boolean onUserAcquired(User user) throws AuthorizationPluginException {
    return true;
  }

  @Override
  public Boolean onGroupAdded(Group group) throws AuthorizationPluginException {
    return true;
  }

  @Override
  public Boolean onGroupRemoved(Group group) throws AuthorizationPluginException {
    return dropAllForPrincipal(RoleExpander.GROUP_PRINCIPAL_TYPE, group.name());
  }

  @Override
  public Boolean onGroupAcquired(Group group) throws AuthorizationPluginException {
    return true;
  }

  @Override
  public Boolean onOwnerSet(MetadataObject metadataObject, Owner preOwner, Owner newOwner)
      throws AuthorizationPluginException {
    // Phase 2a leaves owner semantics to Gravitino; future phases may map owner -> ALL operations.
    return true;
  }

  @Override
  public Boolean onRoleCreated(Role role) throws AuthorizationPluginException {
    return true;
  }

  @Override
  public Boolean onRoleAcquired(Role role) throws AuthorizationPluginException {
    return true;
  }

  @Override
  public Boolean onRoleDeleted(Role role) throws AuthorizationPluginException {
    // Bindings created from a now-deleted role are revoked individually through the
    // onRevokedRolesFromUser / onRevokedRolesFromGroup dispatch from Gravitino.
    return true;
  }

  @Override
  public Boolean onRoleUpdated(Role role, RoleChange... changes)
      throws AuthorizationPluginException {
    // Phase 2a does not synthesize diffs on role updates; the user/group hooks handle deltas.
    return true;
  }

  @Override
  public Boolean onMetadataUpdated(MetadataObjectChange... changes) throws RuntimeException {
    // Phase 2a does not reflect metadata renames into Fluss ACLs.
    return true;
  }

  /** Removes every ACL bound to the given principal. */
  private Boolean dropAllForPrincipal(String principalType, String principalName) {
    AclBindingFilter filter =
        new AclBindingFilter(
            ResourceFilter.ANY,
            new AccessControlEntryFilter(
                new FlussPrincipal(principalName, principalType),
                AccessControlEntryFilter.ANY.getHost(),
                OperationType.ANY,
                PermissionType.ANY));
    try {
      ops.withAdmin(
          "dropAcls",
          admin -> admin.dropAcls(Collections.singletonList(filter)).all(),
          "principal",
          principalType + ":" + principalName);
      return true;
    } catch (RuntimeException e) {
      LOG.warn("Failed to drop ACLs for removed principal {}:{}", principalType, principalName, e);
      return false;
    }
  }

  // ---------- Lifecycle ----------

  @Override
  public void close() throws IOException {
    if (reconciler != null) {
      reconciler.close();
    }
    if (ops != null) {
      ops.close();
    }
  }
}
