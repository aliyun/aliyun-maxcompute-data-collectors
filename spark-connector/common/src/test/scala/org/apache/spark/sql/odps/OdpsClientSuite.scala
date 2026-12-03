/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.sql.odps

import org.scalatest.funsuite.AnyFunSuite

class OdpsClientSuite extends AnyFunSuite {

  test("write timeout is unset by default") {
    val restOptions = newClient().getEnvironmentSettings.getRestOptions.get()

    assert(!restOptions.getWriteTimeout.isPresent)
  }

  test("write timeout is configured through RestOptions") {
    val restOptions = newClient("odps.tunnel.write.timeout.seconds" -> "60")
      .getEnvironmentSettings
      .getRestOptions
      .get()

    assert(restOptions.getWriteTimeout.isPresent)
    assert(restOptions.getWriteTimeout.get() === 60)
  }

  private def newClient(options: (String, String)*): OdpsClient = {
    val builder = OdpsClient.builder()
      .loadDefaultsConf(false)
      .config("odps.access.id", "accessId")
      .config("odps.access.key", "accessKey")
      .config("odps.end.point", "http://localhost")
      .config("odps.project.name", "project")

    options.foreach { case (key, value) => builder.config(key, value) }
    new OdpsClient(builder)
  }
}
