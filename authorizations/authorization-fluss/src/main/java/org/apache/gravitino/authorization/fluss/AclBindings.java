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

import org.apache.fluss.security.acl.AccessControlEntryFilter;
import org.apache.fluss.security.acl.AclBinding;
import org.apache.fluss.security.acl.AclBindingFilter;
import org.apache.fluss.security.acl.ResourceFilter;

/** Small utility for converting {@link AclBinding} ↔ {@link AclBindingFilter}. */
final class AclBindings {
  private AclBindings() {}

  /** Builds an exact-match {@link AclBindingFilter} for the given {@link AclBinding}. */
  static AclBindingFilter toFilter(AclBinding b) {
    return new AclBindingFilter(
        new ResourceFilter(b.getResource().getType(), b.getResource().getName()),
        new AccessControlEntryFilter(
            b.getAccessControlEntry().getPrincipal(),
            b.getAccessControlEntry().getHost(),
            b.getAccessControlEntry().getOperationType(),
            b.getAccessControlEntry().getPermissionType()));
  }
}
