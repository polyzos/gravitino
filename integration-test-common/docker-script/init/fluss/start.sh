#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Wrapper that resolves the container's reachable address at runtime
# and composes the FLUSS_PROPERTIES payload before delegating to the
# standard apache/fluss image entrypoint.
#
# Inputs (environment variables):
#   ROLE                  - "coordinator" or "tablet" (required)
#   ZK_ADDRESS            - ZooKeeper connect string, e.g. host:2181 (required)
#   ADVERTISED_HOST       - Optional; if unset the container's IP (`hostname -i`) is used
#   TABLET_SERVER_ID      - Required when ROLE=tablet
#   FLUSS_EXTRA_PROPERTIES - Optional YAML snippet appended to FLUSS_PROPERTIES
#
# CMD ARGS:
#   $1 - "coordinatorServer" or "tabletServer" (passed straight to the apache/fluss entrypoint)

set -e

if [ -z "${ZK_ADDRESS}" ]; then
  echo "FATAL: ZK_ADDRESS is not set" >&2
  exit 2
fi

IP=$(hostname -i | awk '{print $1}')
HOST="${ADVERTISED_HOST:-${IP}}"
echo "Fluss wrapper: container IP=${IP}, advertised host=${HOST}, role=${ROLE}"

CLIENT_PORT=9123
INTERNAL_PORT=9124

COMMON_PROPS="zookeeper.address: ${ZK_ADDRESS}
bind.listeners: CLIENT://0.0.0.0:${CLIENT_PORT}, INTERNAL://0.0.0.0:${INTERNAL_PORT}
advertised.listeners: CLIENT://${HOST}:${CLIENT_PORT}, INTERNAL://${HOST}:${INTERNAL_PORT}
internal.listener.name: INTERNAL"

ROLE_PROPS=""
if [ "${ROLE}" = "tablet" ]; then
  if [ -z "${TABLET_SERVER_ID}" ]; then
    echo "FATAL: TABLET_SERVER_ID must be set when ROLE=tablet" >&2
    exit 2
  fi
  ROLE_PROPS="tablet-server.id: ${TABLET_SERVER_ID}
kv.snapshot.interval: 0s
data.dir: /tmp/fluss/data
remote.data.dir: /tmp/fluss/remote-data"
fi

export FLUSS_PROPERTIES="${COMMON_PROPS}
${ROLE_PROPS}
${FLUSS_EXTRA_PROPERTIES:-}"

echo "===> FLUSS_PROPERTIES:"
echo "${FLUSS_PROPERTIES}"
echo "===> Delegating to apache/fluss entrypoint with args: $*"

# Locate the upstream entrypoint. Apache Fluss images ship
# `/docker-entrypoint.sh`; fall back to direct binary invocation if missing.
if [ -x /docker-entrypoint.sh ]; then
  exec /docker-entrypoint.sh "$@"
elif [ -x /opt/fluss/docker-entrypoint.sh ]; then
  exec /opt/fluss/docker-entrypoint.sh "$@"
else
  case "$1" in
    coordinatorServer)
      exec /opt/fluss/bin/coordinator-server.sh start-foreground
      ;;
    tabletServer)
      exec /opt/fluss/bin/tablet-server.sh start-foreground
      ;;
    *)
      exec "$@"
      ;;
  esac
fi
