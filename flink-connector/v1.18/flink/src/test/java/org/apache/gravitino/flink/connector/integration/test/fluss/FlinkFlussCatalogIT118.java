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

package org.apache.gravitino.flink.connector.integration.test.fluss;

/**
 * Flink-1.18 baseline runner for {@link FlinkFlussCatalogIT}.
 *
 * <p>Run with:
 *
 * <pre>{@code
 * ./gradlew :flink-connector:flink-1.18:test \
 *     --tests "*FlinkFlussCatalogIT118" \
 *     -PskipDockerTests=false
 * }</pre>
 *
 * Running against {@code :flink-connector:flink-common:test} reports "No tests found" because the
 * concrete subclass lives only in this baseline module's test source set; that's the same
 * arrangement Paimon/Iceberg/Hive/JDBC use.
 */
public class FlinkFlussCatalogIT118 extends FlinkFlussCatalogIT {}
