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
package org.apache.gravitino.integration.test.container;

import static org.testcontainers.shaded.org.awaitility.Awaitility.await;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.containers.Network;

/**
 * Testcontainers-backed Apache Fluss process (CoordinatorServer or TabletServer).
 *
 * <p>The container is parameterised by {@link Role}; each instance runs a single Fluss server
 * process. Compose a full cluster by starting a {@link ZooKeeperContainer}, one coordinator, and
 * one or more tablet-server containers on a shared {@link Network}. {@link ContainerSuite} provides
 * {@code startFlussContainer()} which performs that orchestration.
 *
 * <p>The apache/fluss image exposes {@code ENTRYPOINT ["/docker-entrypoint.sh"]} which reads the
 * {@code FLUSS_PROPERTIES} environment variable, appends it to the server config, runs {@code
 * envsubst} on the result, and then starts the role identified by its CMD argument ({@code
 * coordinatorServer} or {@code tabletServer}). We set {@code FLUSS_PROPERTIES} directly and pass
 * the role as the container command — no wrapper script needed.
 */
public class FlussContainer extends BaseContainer {

  /** Role of this Fluss container; controls the entrypoint command and required properties. */
  public enum Role {
    /** CoordinatorServer — bootstrap endpoint used by Fluss clients. */
    COORDINATOR("coordinatorServer", "coordinator"),
    /** TabletServer — stores partitions / kv state; must be paired with a coordinator. */
    TABLET("tabletServer", "tablet");

    private final String command;
    private final String tag;

    Role(String command, String tag) {
      this.command = command;
      this.tag = tag;
    }

    /** Returns the apache/fluss image CMD arg for this role. */
    public String command() {
      return command;
    }

    /** Returns a short tag for hostnames / logs. */
    public String tag() {
      return tag;
    }
  }

  private static final Logger LOG = LoggerFactory.getLogger(FlussContainer.class);

  /** Client listener port. */
  public static final int CLIENT_PORT = 9123;

  /** Default docker image name for Apache Fluss. */
  public static final String DEFAULT_FLUSS_IMAGE =
      Optional.ofNullable(System.getenv("GRAVITINO_CI_FLUSS_DOCKER_IMAGE"))
          .orElse("apache/fluss:0.9.0-incubating");

  /** Coordinator hostname / network alias. */
  public static final String COORDINATOR_HOST_NAME = "gravitino-ci-fluss-coordinator";

  /** Tablet-server hostname / network alias prefix. */
  public static final String TABLET_HOST_NAME_PREFIX = "gravitino-ci-fluss-tablet-";

  private final Role role;

  /**
   * Constructs a Fluss container; package-private — use {@link #builder(Role)}.
   *
   * @param role Fluss role to run inside this container.
   * @param image docker image coordinates.
   * @param hostName hostname used as docker network alias.
   * @param ports ports exposed by the container.
   * @param extraHosts extra /etc/hosts entries.
   * @param filesToMount files to copy into the container at startup.
   * @param envVars environment variables passed to the container.
   * @param network shared docker network or empty.
   */
  protected FlussContainer(
      Role role,
      String image,
      String hostName,
      Set<Integer> ports,
      Map<String, String> extraHosts,
      Map<String, String> filesToMount,
      Map<String, String> envVars,
      Optional<Network> network) {
    super(image, hostName, ports, extraHosts, filesToMount, envVars, network);
    // role must be assigned AFTER super() because BaseContainer calls setupContainer()
    // during construction; the role-specific command is applied here, after super() returns.
    this.role = role;
    container.withCommand(role.command());
    container.withStartupTimeout(Duration.ofMinutes(5));
    container.withLogConsumer(
        new PrintingContainerLog(String.format("%-22s| ", "fluss-" + role.tag())));
  }

  /**
   * Creates a new builder for the given role.
   *
   * @param role coordinator or tablet.
   * @return a fresh {@link Builder}.
   */
  public static Builder builder(Role role) {
    return new Builder(role);
  }

  /** Returns the role this container runs. */
  public Role getRole() {
    return role;
  }

  /**
   * Returns the bootstrap-servers address reachable from the test JVM. Only meaningful for {@link
   * Role#COORDINATOR} containers.
   *
   * @return {@code host:port} string for Fluss client {@code bootstrap.servers}.
   */
  public String getBootstrapServers() {
    return String.format("%s:%d", getContainerIpAddress(), CLIENT_PORT);
  }

  @Override
  public void start() {
    super.start();
    Preconditions.checkArgument(checkContainerStatus(5), "Fluss container startup failed!");
  }

  @Override
  protected boolean checkContainerStatus(int retryLimit) {
    String address = getContainerIpAddress();
    Preconditions.checkArgument(address != null && !address.isEmpty(), "Fluss IP not available");
    await()
        .atMost(2, TimeUnit.MINUTES)
        .pollInterval(60 / Math.max(retryLimit, 1), TimeUnit.SECONDS)
        .until(
            () -> {
              try (Socket s = new Socket()) {
                s.connect(new InetSocketAddress(address, CLIENT_PORT), 3000);
                LOG.info("Fluss {} listening on {}:{}", role.tag(), address, CLIENT_PORT);
                return true;
              } catch (Exception ex) {
                LOG.warn(
                    "Fluss {} not reachable yet at {}:{}: {}",
                    role.tag(),
                    address,
                    CLIENT_PORT,
                    ex.getMessage());
                return false;
              }
            });
    return true;
  }

  /** Builder for {@link FlussContainer}. */
  public static class Builder extends BaseContainer.Builder<Builder, FlussContainer> {

    private final Role role;
    private String zkAddress;
    private Integer tabletServerId;
    private String extraProperties;

    private Builder(Role role) {
      this.role = role;
      this.image = DEFAULT_FLUSS_IMAGE;
      this.hostName =
          role == Role.COORDINATOR ? COORDINATOR_HOST_NAME : TABLET_HOST_NAME_PREFIX + "0";
      this.exposePorts = ImmutableSet.of(CLIENT_PORT);
    }

    /**
     * Sets the ZooKeeper connect string.
     *
     * @param zkAddress host:port (e.g. {@code gravitino-ci-zookeeper:2181}).
     * @return this builder.
     */
    public Builder withZkAddress(String zkAddress) {
      this.zkAddress = zkAddress;
      return self;
    }

    /**
     * Sets the tablet-server id; required when role is {@link Role#TABLET}.
     *
     * @param id tablet-server id (0-based).
     * @return this builder.
     */
    public Builder withTabletServerId(int id) {
      this.tabletServerId = id;
      return self;
    }

    /**
     * Appends an extra YAML snippet to {@code FLUSS_PROPERTIES}.
     *
     * @param yaml raw YAML lines.
     * @return this builder.
     */
    public Builder withExtraProperties(String yaml) {
      this.extraProperties = yaml;
      return self;
    }

    @Override
    public FlussContainer build() {
      Preconditions.checkArgument(zkAddress != null, "withZkAddress(...) is required");
      if (role == Role.TABLET) {
        Preconditions.checkArgument(
            tabletServerId != null, "withTabletServerId(...) is required for TABLET role");
      }

      // Build FLUSS_PROPERTIES — the apache/fluss entrypoint appends this to server.yaml
      // and runs envsubst on the result, so ${HOSTNAME} (set by Docker to the container's
      // hostname) gets substituted at startup.
      //
      // Binding to ${HOSTNAME} is critical: Netty resolves it to the container's bridge IP
      // and registers exactly that endpoint in ZooKeeper. Binding to 0.0.0.0 makes Netty
      // register the IPv6 unspecified address (::) which the tablet server cannot connect
      // back to, causing a restart loop. The hostname is resolvable both inside the docker
      // network (via Docker DNS for the tablet server) and from the host (because we keep
      // it identical to the network alias, and the bridge IP is reachable via the
      // gravitino-ci network / OrbStack / mac-docker-connector).
      StringBuilder props = new StringBuilder();
      props.append("zookeeper.address: ").append(zkAddress).append("\n");
      props.append("bind.listeners: FLUSS://${HOSTNAME}:").append(CLIENT_PORT).append("\n");

      if (role == Role.TABLET) {
        props.append("tablet-server.id: ").append(tabletServerId).append("\n");
        props.append("data.dir: /tmp/fluss/data\n");
        props.append("remote.data.dir: /tmp/fluss/remote-data\n");
        props.append("kv.snapshot.interval: 0s\n");
      }

      if (extraProperties != null && !extraProperties.isEmpty()) {
        props.append(extraProperties).append("\n");
      }

      ImmutableMap.Builder<String, String> env = ImmutableMap.builder();
      env.putAll(envVars);
      env.put("FLUSS_PROPERTIES", props.toString());
      this.envVars = env.build();

      return new FlussContainer(
          role, image, hostName, exposePorts, extraHosts, filesToMount, envVars, network);
    }
  }
}
