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

package org.apache.spark.sql.execution.datasources.v2.odps

import org.scalatest.funsuite.AnyFunSuite

class OdpsOptionsV2Suite extends AnyFunSuite {
  test("distributed defaults stay on v1 and explicit providers are preserved") {
    val defaults = new OdpsOptions(Map.empty[String, String])
    assert(defaults.tableReadProvider == "v1")
    assert(defaults.tableWriteProvider == "v1")
    for (provider <- Seq("v1", "v2", "tunnel")) {
      val options = new OdpsOptions(Map("tableReadProvider" -> provider,
        "tableWriteProvider" -> provider))
      assert(options.tableReadProvider == provider)
      assert(options.tableWriteProvider == provider)
    }
  }

  test("v2 rejects unsupported parallelism before creating a session") {
    val error = intercept[IllegalArgumentException] {
      new OdpsOptions(Map("tableReadProvider" -> "v2", "splitParallelism" -> "10"))
    }
    assert(error.getMessage.contains("splitSizeInMB"))
    assert(new OdpsOptions(Map("tableReadProvider" -> "v1",
      "splitParallelism" -> "10")).splitParallelism == 10)
  }

  test("reader and writer compression codecs support independent overrides") {
    val defaults = new OdpsOptions(Map.empty[String, String])
    assert(defaults.odpsTableReaderCompressionCodec == "zstd")
    assert(defaults.odpsTableWriterCompressionCodec == "zstd")

    val legacy = new OdpsOptions(Map("tableCompressionCodec" -> "none"))
    assert(legacy.odpsTableReaderCompressionCodec == "none")
    assert(legacy.odpsTableWriterCompressionCodec == "none")

    val separate = new OdpsOptions(Map(
      "tableCompressionCodec" -> "zstd",
      "tableReaderCompressionCodec" -> "lz4_frame",
      "tableWriterCompressionCodec" -> "lz4_frame_native"))
    assert(separate.odpsTableReaderCompressionCodec == "lz4_frame")
    assert(separate.odpsTableWriterCompressionCodec == "lz4_frame_native")
  }

  test("upload aggregation is independent of Arrow batch and chunk sizes") {
    val defaults = new OdpsOptions(Map.empty[String, String])
    assert(defaults.writerUploadBufferSize == 262144)
    for (size <- Seq(0, 16384, 65536, 262144, 4194304)) {
      val options = new OdpsOptions(Map("tableWriteProvider" -> "v2",
        "writerUploadBufferSize" -> size.toString, "tableCompressionCodec" -> "zstd"))
      assert(options.writerUploadBufferSize == size)
      assert(options.writerChunkSize == defaults.writerChunkSize)
      assert(options.columnarWriterBatchSize == defaults.columnarWriterBatchSize)
    }
    val error = intercept[IllegalArgumentException] {
      new OdpsOptions(Map("writerUploadBufferSize" -> "-1"))
    }
    assert(error.getMessage.contains("writerUploadBufferSize"))
  }
}
