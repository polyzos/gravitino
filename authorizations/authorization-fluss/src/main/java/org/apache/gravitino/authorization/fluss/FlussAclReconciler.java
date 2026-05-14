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
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.fluss.security.acl.AclBinding;
import org.apache.fluss.security.acl.AclBindingFilter;
import org.apache.gravitino.catalog.fluss.FlussConnectorOps;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Periodic drift detector. Compares the {@link AclBinding}s reported by Gravitino as expected (via
 * {@link ExpectedAclProvider}) against the actual ACLs Fluss has, and re-asserts the expected set
 * with {@code createAcls(missing)} + {@code dropAcls(unexpected)}.
 *
 * <p>The diff computation is exposed as a static helper ({@link #computeDiff}) so it can be unit
 * tested without a Fluss container; everything else needs the same Testcontainers-driven setup the
 * {@code FlussAuthorizationPluginIT} uses.
 */
public class FlussAclReconciler implements AutoCloseable {

  private static final Logger LOG = LoggerFactory.getLogger(FlussAclReconciler.class);

  private final ScheduledExecutorService scheduler =
      Executors.newSingleThreadScheduledExecutor(
          r -> {
            Thread t = new Thread(r, "fluss-acl-reconciler");
            t.setDaemon(true);
            return t;
          });

  private final FlussConnectorOps ops;
  private final ExpectedAclProvider provider;

  /** Constructs a reconciler bound to the given Fluss connection and expected-state provider. */
  public FlussAclReconciler(FlussConnectorOps ops, ExpectedAclProvider provider) {
    this.ops = ops;
    this.provider = provider;
  }

  /**
   * Schedules {@link #reconcileOnce()} at a fixed interval. The first run happens after {@code
   * intervalMs}; subsequent runs follow at the same cadence.
   */
  public void start(long intervalMs) {
    scheduler.scheduleAtFixedRate(
        this::reconcileOnce, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
  }

  /**
   * Runs a single reconciliation pass. Catches and logs every exception so a transient Fluss outage
   * doesn't kill the scheduler thread.
   */
  @VisibleForTesting
  public void reconcileOnce() {
    try {
      Set<AclBinding> expected = provider.expected();
      Collection<AclBinding> actual =
          ops.withAdmin("listAcls", admin -> admin.listAcls(AclBindingFilter.ANY));

      Diff diff = computeDiff(expected, actual);

      if (!diff.toAdd.isEmpty()) {
        ops.withAdmin(
            "createAcls", admin -> admin.createAcls(diff.toAdd).all(), "size", diff.toAdd.size());
      }
      if (!diff.toRemove.isEmpty()) {
        List<AclBindingFilter> filters =
            diff.toRemove.stream().map(AclBindings::toFilter).collect(Collectors.toList());
        ops.withAdmin("dropAcls", admin -> admin.dropAcls(filters).all(), "size", filters.size());
      }

      LOG.info(
          "ACL reconciliation: expected={} actual={} added={} removed={}",
          expected.size(),
          actual.size(),
          diff.toAdd.size(),
          diff.toRemove.size());
    } catch (Exception e) {
      LOG.warn("ACL reconciliation pass failed; will retry next interval", e);
    }
  }

  /**
   * Pure set diff: returns the bindings to add ({@code expected − actual}) and the bindings to
   * remove ({@code actual − expected}). Exposed for unit testing.
   *
   * @param expected the desired ACL set as projected from Gravitino's state.
   * @param actual the current ACL set returned by Fluss.
   * @return a {@link Diff} carrying the create and drop sets.
   */
  public static Diff computeDiff(Set<AclBinding> expected, Collection<AclBinding> actual) {
    Set<AclBinding> actualSet = new HashSet<>(actual);
    Set<AclBinding> toAdd = new HashSet<>(expected);
    toAdd.removeAll(actualSet);
    Set<AclBinding> toRemove = new HashSet<>(actualSet);
    toRemove.removeAll(expected);
    return new Diff(toAdd, toRemove);
  }

  @Override
  public void close() {
    scheduler.shutdownNow();
  }

  /** The result of {@link #computeDiff}: bindings that need to be created and bindings to drop. */
  public static final class Diff {
    private final Set<AclBinding> toAdd;
    private final Set<AclBinding> toRemove;

    Diff(Set<AclBinding> toAdd, Set<AclBinding> toRemove) {
      this.toAdd = Collections.unmodifiableSet(toAdd);
      this.toRemove = Collections.unmodifiableSet(toRemove);
    }

    /**
     * @return bindings present in {@code expected} but absent from {@code actual}.
     */
    public Set<AclBinding> toAdd() {
      return toAdd;
    }

    /**
     * @return bindings present in {@code actual} but absent from {@code expected}.
     */
    public Set<AclBinding> toRemove() {
      return toRemove;
    }
  }
}
