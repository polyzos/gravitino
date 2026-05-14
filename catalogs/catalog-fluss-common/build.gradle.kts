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
description = "catalog-fluss-common"

plugins {
  `maven-publish`
  id("java")
  id("idea")
}

dependencies {
  // Shared, version-pinned glue used by both :catalogs:catalog-fluss and
  // :authorizations:authorization-fluss. Keeping the Fluss-touching code here
  // means a single libs.fluss version bump propagates to both consumers.
  compileOnly(project(":api"))
  compileOnly(project(":core"))

  implementation(libs.fluss.client)
  implementation(libs.slf4j.api)

  // Tests need NameIdentifier (api) and the LakeTierIndex SPI (core) on the
  // test classpath - compileOnly above only covers main-source compilation.
  testImplementation(project(":api"))
  testImplementation(project(":common"))
  testImplementation(project(":core"))
  testImplementation(project(":core", "testArtifacts"))
  testImplementation(libs.junit.jupiter.api)
  testRuntimeOnly(libs.junit.jupiter.engine)
}
