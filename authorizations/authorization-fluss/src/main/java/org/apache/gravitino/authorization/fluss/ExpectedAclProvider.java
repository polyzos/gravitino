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

import java.util.Set;
import org.apache.fluss.security.acl.AclBinding;

/**
 * Strategy that returns the set of {@link AclBinding}s Gravitino expects to exist in Fluss right
 * now. The {@link FlussAclReconciler} compares this against {@code admin.listAcls(ANY)} to compute
 * the create/drop deltas needed to restore convergence.
 *
 * <p>Implementations are responsible for projecting Gravitino's authoritative state (roles, grants,
 * securable objects) onto the Fluss ACL model — typically by walking the metalake's roles and
 * per-user/group grants and running each through {@link RoleExpander}.
 */
@FunctionalInterface
public interface ExpectedAclProvider {

  /**
   * Returns every {@link AclBinding} that should be present in Fluss according to Gravitino's
   * authoritative state. May be expensive; the reconciler invokes it once per scheduled tick.
   */
  Set<AclBinding> expected();
}
