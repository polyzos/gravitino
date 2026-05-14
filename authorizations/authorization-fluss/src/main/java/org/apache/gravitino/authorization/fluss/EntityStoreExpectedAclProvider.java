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
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.fluss.security.acl.AclBinding;
import org.apache.gravitino.Entity.EntityType;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.authorization.SecurableObject;
import org.apache.gravitino.meta.CatalogEntity;
import org.apache.gravitino.meta.GroupEntity;
import org.apache.gravitino.meta.RoleEntity;
import org.apache.gravitino.meta.UserEntity;
import org.apache.gravitino.utils.NamespaceUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Production {@link ExpectedAclProvider} that projects a Gravitino metalake's role/grant graph onto
 * Fluss {@link AclBinding}s. Each invocation of {@link #expected()} walks every user and group in
 * the metalake, dereferences their granted roles, filters securables to those whose top-level
 * catalog has {@code provider=fluss}, and runs each through {@link RoleExpander}.
 *
 * <p>Read consistency: {@link EntityStore#list(org.apache.gravitino.Namespace, Class, EntityType)}
 * does not snapshot across calls. A grant that lands mid-walk may produce a slightly inconsistent
 * view for one reconciler tick — the next tick converges. Callers must not interpret a single
 * {@code expected()} result as authoritative state.
 *
 * <p>Empty-result safety: any {@link IOException} from the store is wrapped and re-thrown. The
 * {@link FlussAclReconciler} treats exceptions as a signal to skip the current tick, avoiding
 * destructive deletions when Gravitino's state is unreadable.
 */
public final class EntityStoreExpectedAclProvider implements ExpectedAclProvider {

  private static final Logger LOG = LoggerFactory.getLogger(EntityStoreExpectedAclProvider.class);

  private final String metalake;
  private final EntityStore store;

  /** Production ctor. Resolves the {@link EntityStore} from the {@link GravitinoEnv} singleton. */
  public EntityStoreExpectedAclProvider(String metalake) {
    this(metalake, GravitinoEnv.getInstance().entityStore());
  }

  /** Test/integration ctor that accepts a preconfigured store. */
  @VisibleForTesting
  EntityStoreExpectedAclProvider(String metalake, EntityStore store) {
    this.metalake = metalake;
    this.store = store;
  }

  @Override
  public Set<AclBinding> expected() {
    try {
      // Per-call cache: "is catalog X a fluss-provider catalog?" Avoids re-fetching the catalog
      // entity for every securable that lives in it.
      Map<String, Boolean> flussCatalogCache = new HashMap<>();

      List<RoleEntity> roles =
          store.list(NamespaceUtil.ofRole(metalake), RoleEntity.class, EntityType.ROLE);
      Map<String, RoleEntity> rolesByName =
          roles.stream().collect(Collectors.toMap(RoleEntity::name, r -> r, (a, b) -> a));

      Set<AclBinding> out = new HashSet<>();
      for (UserEntity u :
          store.list(NamespaceUtil.ofUser(metalake), UserEntity.class, EntityType.USER)) {
        expandPrincipal(
            out,
            RoleExpander.USER_PRINCIPAL_TYPE,
            u.name(),
            u.roleNames(),
            rolesByName,
            flussCatalogCache);
      }
      for (GroupEntity g :
          store.list(NamespaceUtil.ofGroup(metalake), GroupEntity.class, EntityType.GROUP)) {
        expandPrincipal(
            out,
            RoleExpander.GROUP_PRINCIPAL_TYPE,
            g.name(),
            g.roleNames(),
            rolesByName,
            flussCatalogCache);
      }
      return out;
    } catch (IOException e) {
      throw new RuntimeException("Failed to compute expected ACL set for metalake " + metalake, e);
    }
  }

  private void expandPrincipal(
      Set<AclBinding> out,
      String principalType,
      String principalName,
      List<String> roleNames,
      Map<String, RoleEntity> rolesByName,
      Map<String, Boolean> flussCatalogCache) {
    if (roleNames == null || roleNames.isEmpty()) {
      return;
    }
    for (String roleName : roleNames) {
      RoleEntity role = rolesByName.get(roleName);
      if (role == null) {
        // Stale grant reference (role deleted between role-list and user-list). Next tick
        // reconciles.
        LOG.debug(
            "Skipping stale role reference {}:{} -> role {} (deleted?)",
            principalType,
            principalName,
            roleName);
        continue;
      }
      List<SecurableObject> securableObjects = role.securableObjects();
      if (securableObjects == null) {
        continue;
      }
      for (SecurableObject so : securableObjects) {
        if (!isFlussRelevant(so)) {
          continue;
        }
        String catalog = topLevelCatalog(so);
        if (catalog == null) {
          continue;
        }
        if (!isFlussCatalog(catalog, flussCatalogCache)) {
          continue;
        }
        out.addAll(RoleExpander.expand(principalType, principalName, so));
      }
    }
  }

  private static boolean isFlussRelevant(SecurableObject so) {
    return so.type() == MetadataObject.Type.SCHEMA || so.type() == MetadataObject.Type.TABLE;
  }

  /**
   * Returns the catalog segment of a dotted-name securable. For TABLE ({@code cat.db.tbl}) and
   * SCHEMA ({@code cat.db}) the catalog is the leading segment.
   */
  private static String topLevelCatalog(SecurableObject so) {
    String full = so.fullName();
    if (full == null) {
      return null;
    }
    int dot = full.indexOf('.');
    return dot < 0 ? full : full.substring(0, dot);
  }

  private boolean isFlussCatalog(String catalogName, Map<String, Boolean> cache) {
    return cache.computeIfAbsent(
        catalogName,
        name -> {
          try {
            CatalogEntity c =
                store.get(
                    NameIdentifier.of(metalake, name), EntityType.CATALOG, CatalogEntity.class);
            return "fluss".equals(c.getProvider());
          } catch (Exception e) {
            // Catalog missing, store error, etc. — treat as "not a Fluss catalog" so we don't
            // emit phantom ACLs against a catalog we can't verify.
            return false;
          }
        });
  }
}
