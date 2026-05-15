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
import java.util.Objects;
import java.util.Optional;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.authorization.Privilege;
import org.apache.gravitino.authorization.SecurableObject;
import org.apache.gravitino.exceptions.ForbiddenException;

/**
 * Server-side pre-grant validator. Rejects {@link Privilege.Name#MODIFY_TABLE} grants on any
 * lake-side table that is currently the {@link LakeTieringRef.State#ACTIVE} target of a tier link.
 *
 * <p>Designed to be invoked from {@code RoleManager.createRole} and {@code
 * PermissionManager.grantPrivilegesToRole} <em>before</em> either {@code authorization-fluss} or a
 * Paimon privilege adapter is called. Because the {@code MODIFY_TABLE} row never reaches the entity
 * store on a denied grant, downstream enforcement layers (the Iceberg REST authorization
 * interceptor, Paimon's native authorizer) automatically refuse the write — there is nothing for
 * them to evaluate.
 *
 * <p>This class is dependency-injection friendly: pass in a {@link LakeTieringIndex} produced by
 * whichever streaming catalog module is enabled. With {@link LakeTieringIndex#EMPTY} the guard is a
 * no-op and is safe to wire unconditionally.
 */
public final class TieringWriteGuard {

  private final LakeTieringIndex tieringIndex;

  /**
   * Constructs a new {@code TieringWriteGuard}.
   *
   * @param tieringIndex the lake-tier lookup to consult (non-null; use {@link
   *     LakeTieringIndex#EMPTY} to disable the check).
   */
  public TieringWriteGuard(LakeTieringIndex tieringIndex) {
    this.tieringIndex = Objects.requireNonNull(tieringIndex, "tieringIndex");
  }

  /**
   * Validates a list of {@link SecurableObject}s about to be persisted as part of a role grant.
   * Throws {@link ForbiddenException} on the first object that would assign {@code MODIFY_TABLE} to
   * an ACTIVE tier target. Non-table objects, non-modify privileges, and unknown tables are left
   * untouched.
   *
   * @param metalake the metalake the role belongs to; required so the guard can build a fully
   *     qualified {@link NameIdentifier} ({@code metalake.catalog.schema.table}) for the entity
   *     store lookup. {@link SecurableObject#fullName()} omits the metalake.
   * @param objects the securables to validate (non-null; may be empty).
   * @throws ForbiddenException if any object would grant {@code MODIFY_TABLE} on a tier-managed
   *     lake table.
   */
  public void validate(String metalake, List<SecurableObject> objects) {
    Objects.requireNonNull(metalake, "metalake");
    Objects.requireNonNull(objects, "objects");
    for (SecurableObject so : objects) {
      validate(metalake, so, so.privileges());
    }
  }

  /**
   * Validates a single {@link MetadataObject} + a collection of privileges. This overload matches
   * the shape of {@code PermissionManager.grantPrivilegesToRole}, which already passes a {@link
   * MetadataObject} and a privilege set rather than a {@link SecurableObject}.
   *
   * @param metalake the metalake the grant targets; combined with {@code object.fullName()} to
   *     build the 4-part {@link NameIdentifier} the entity store expects.
   * @param object the target metadata object (non-null).
   * @param privileges the privileges about to be granted (non-null).
   * @throws ForbiddenException if {@code object} is a table that is the ACTIVE target of a tier
   *     link and {@code privileges} contains {@code MODIFY_TABLE}.
   */
  public void validate(
      String metalake, MetadataObject object, Iterable<? extends Privilege> privileges) {
    Objects.requireNonNull(metalake, "metalake");
    Objects.requireNonNull(object, "object");
    Objects.requireNonNull(privileges, "privileges");
    if (object.type() != MetadataObject.Type.TABLE) {
      return;
    }
    // SecurableObject#fullName() returns `catalog.schema.table` — a 3-part name without the
    // metalake. The entity store keys table entities by their fully qualified 4-part identifier
    // (`metalake.catalog.schema.table`), so we must prepend the metalake here. Without this,
    // EntityStore.get throws IllegalNamespaceException("namespace must have 3 levels") and the
    // guard silently degrades to "allow everything".
    NameIdentifier id = NameIdentifier.parse(metalake + "." + object.fullName());
    Optional<LakeTieringRef> ref = tieringIndex.findByLakeTarget(id);
    if (!ref.isPresent() || ref.get().state() != LakeTieringRef.State.ACTIVE) {
      return;
    }
    for (Privilege p : privileges) {
      if (p.name() == Privilege.Name.MODIFY_TABLE) {
        throw new ForbiddenException(
            "Table %s is tier-managed by streaming catalog %s; "
                + "writes must flow through the streaming side.",
            id, ref.get().sourceCatalogName());
      }
    }
  }
}
