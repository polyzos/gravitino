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

import java.util.ArrayList;
import java.util.List;
import org.apache.fluss.security.acl.AccessControlEntry;
import org.apache.fluss.security.acl.AclBinding;
import org.apache.fluss.security.acl.FlussPrincipal;
import org.apache.fluss.security.acl.OperationType;
import org.apache.fluss.security.acl.PermissionType;
import org.apache.fluss.security.acl.Resource;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.authorization.Privilege;
import org.apache.gravitino.authorization.SecurableObject;

/**
 * Pure function from Gravitino ({@link SecurableObject} + {@link Privilege}) to Fluss {@link
 * AclBinding}s. Phase 2a only maps {@link Privilege.Condition#ALLOW} entries.
 *
 * <p>Mapping table:
 *
 * <pre>
 *   USE_SCHEMA       -&gt; DESCRIBE on DATABASE
 *   CREATE_SCHEMA    -&gt; CREATE   on CLUSTER
 *   CREATE_TABLE     -&gt; CREATE   on the parent DATABASE (parent of the TABLE securable)
 *   SELECT_TABLE     -&gt; READ     on TABLE
 *   MODIFY_TABLE     -&gt; WRITE + ALTER on TABLE
 * </pre>
 *
 * Other privileges have no Fluss-side equivalent in 0.9-incubating and are silently dropped — the
 * privilege still lives in Gravitino, it just doesn't materialize as a Fluss ACL.
 */
public final class RoleExpander {

  /** The principal type used for Fluss principals; matches Fluss's wire format {@code User:x}. */
  public static final String USER_PRINCIPAL_TYPE = "User";

  /** The principal type used for Fluss group principals. */
  public static final String GROUP_PRINCIPAL_TYPE = "Group";

  private RoleExpander() {}

  /**
   * Expands every {@link SecurableObject} on a role into Fluss {@link AclBinding}s for the given
   * principal.
   *
   * @param principalType {@link #USER_PRINCIPAL_TYPE} or {@link #GROUP_PRINCIPAL_TYPE}.
   * @param principalName the bare principal name (e.g. {@code "alice"}, not {@code "User:alice"}).
   * @param object the Gravitino securable to expand.
   * @return the list of derived ACL bindings; empty if the privilege has no Fluss equivalent.
   */
  public static List<AclBinding> expand(
      String principalType, String principalName, SecurableObject object) {
    List<AclBinding> out = new ArrayList<>();
    FlussPrincipal principal = new FlussPrincipal(principalName, principalType);

    for (Privilege p : object.privileges()) {
      if (p.condition() != Privilege.Condition.ALLOW) {
        // Phase 2b will handle DENY; for now, skip.
        continue;
      }
      switch (p.name()) {
        case USE_SCHEMA:
          {
            Resource resource = databaseResourceOf(object);
            if (resource != null) {
              out.add(allow(resource, principal, OperationType.DESCRIBE));
            }
            break;
          }
        case CREATE_SCHEMA:
          out.add(allow(Resource.cluster(), principal, OperationType.CREATE));
          break;
        case CREATE_TABLE:
          {
            // CREATE_TABLE on a Gravitino TABLE securable maps to CREATE on the parent database;
            // on a SCHEMA securable it maps to CREATE on that database.
            Resource resource = databaseResourceOf(object);
            if (resource != null) {
              out.add(allow(resource, principal, OperationType.CREATE));
            }
            break;
          }
        case SELECT_TABLE:
          {
            Resource resource = tableResourceOf(object);
            if (resource != null) {
              out.add(allow(resource, principal, OperationType.READ));
            }
            break;
          }
        case MODIFY_TABLE:
          {
            Resource resource = tableResourceOf(object);
            if (resource != null) {
              out.add(allow(resource, principal, OperationType.WRITE));
              out.add(allow(resource, principal, OperationType.ALTER));
            }
            break;
          }
        default:
          // No Fluss equivalent in 0.9-incubating; silently ignored.
      }
    }
    return out;
  }

  /**
   * Returns the Fluss TABLE resource the securable refers to, or {@code null} if the securable is
   * not a table.
   */
  private static Resource tableResourceOf(SecurableObject so) {
    if (so.type() != MetadataObject.Type.TABLE) {
      return null;
    }
    // Gravitino TABLE fullName = "catalog.schema.table"; parent fullName = "catalog.schema".
    String parent = so.parent();
    if (parent == null) {
      return null;
    }
    String database = lastSegment(parent);
    return Resource.table(database, so.name());
  }

  /**
   * Returns the Fluss DATABASE resource the securable refers to. Works for SCHEMA securables (use
   * own name) and TABLE securables (use parent's last segment).
   */
  private static Resource databaseResourceOf(SecurableObject so) {
    switch (so.type()) {
      case SCHEMA:
        return Resource.database(so.name());
      case TABLE:
        String parent = so.parent();
        if (parent == null) {
          return null;
        }
        return Resource.database(lastSegment(parent));
      default:
        return null;
    }
  }

  private static String lastSegment(String dottedName) {
    int dot = dottedName.lastIndexOf('.');
    return dot < 0 ? dottedName : dottedName.substring(dot + 1);
  }

  private static AclBinding allow(Resource r, FlussPrincipal principal, OperationType op) {
    return new AclBinding(
        r,
        new AccessControlEntry(
            principal, AccessControlEntry.WILD_CARD_HOST, op, PermissionType.ALLOW));
  }
}
