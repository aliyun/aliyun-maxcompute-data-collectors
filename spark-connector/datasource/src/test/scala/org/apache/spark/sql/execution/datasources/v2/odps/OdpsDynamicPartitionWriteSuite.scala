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

import scala.collection.JavaConverters._

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, Descending}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.connector.catalog.Identifier
import org.apache.spark.sql.connector.distributions.Distributions
import org.apache.spark.sql.connector.expressions.{NamedReference, SortDirection}
import org.apache.spark.sql.connector.write.{LogicalWriteInfo, RequiresDistributionAndOrdering}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.execution.datasources.v2.odps.extension.{OdpsExtensions, OdpsHashRepartition}
import org.apache.spark.sql.types.{IntegerType, StringType, StructField, StructType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

/** Exercises the production rules and WriteBuilder without contacting ODPS. */
class OdpsDynamicPartitionWriteSuite extends AnyFunSuite with BeforeAndAfterAll {
  private var spark: SparkSession = _
  private val staticKey = "writeOdpsStaticPartition"
  private val dynamicKey = "writeOdpsDynamicPartitionColumns"
  private val dataSchema = new StructType().add("id", IntegerType).add("payload", StringType)
  private val partitionSchema = new StructType().add("p1", StringType).add("p2", StringType)
  private val ident = Identifier.of(Array("offline_project"), "partitioned_table")
  private val catalog = new OdpsTableCatalog
  catalog.odpsOptions = new OdpsOptions(Map.empty[String, String])

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    spark = SparkSession.builder().master("local[1]")
      .appName(getClass.getSimpleName).config("spark.ui.enabled", "false").getOrCreate()
  }

  override protected def afterAll(): Unit = {
    try {
      if (spark != null) spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
    } finally {
      super.afterAll()
    }
  }

  private def table(bucketType: Option[String], sorted: Boolean = true): OdpsTable = {
    val bucket = bucketType.map(kind => OdpsBucketSpec(kind, 8, Seq("id"),
      if (sorted) Seq(SortColumn("payload", "DESC")) else Nil))
    OdpsTable(catalog, ident, OdpsTableType.MANAGED_TABLE,
      dataSchema, partitionSchema, null, bucket)
  }

  private def relation(table: OdpsTable, spec: String): DataSourceV2Relation = {
    DataSourceV2Relation(table, table.schema.toAttributes, None, Some(ident),
      new CaseInsensitiveStringMap(Map(staticKey -> spec).asJava))
  }

  private def query(dynamicColumns: Seq[String]): LocalRelation = {
    LocalRelation((dataSchema.fieldNames.toSeq ++ dynamicColumns).map { name =>
      AttributeReference(name, if (name == "id") IntegerType else StringType)()
    })
  }

  private def writeRequirements(
      table: OdpsTable,
      query: LogicalPlan,
      writeOptions: Map[String, String],
      overwrite: Boolean): RequiresDistributionAndOrdering = {
    val info = new LogicalWriteInfo {
      override def queryId(): String = "offline-write"
      override def schema(): StructType = StructType(query.output.map { attr =>
        StructField(attr.name, attr.dataType, attr.nullable)
      })
      override def options(): CaseInsensitiveStringMap =
        new CaseInsensitiveStringMap(writeOptions.asJava)
    }
    val builder = table.newWriteBuilder(info)
    if (overwrite) builder.asInstanceOf[OdpsWriteBuilder].overwriteDynamicPartitions()
    builder.build().asInstanceOf[RequiresDistributionAndOrdering]
  }

  private val partitionCases = Seq(
    ("static", "p2='b',p1=\"a\"", "p1=a,p2=b", Seq.empty[String]),
    ("mixed", "p2='',p1='a'", "p1=a", Seq("p2")),
    ("dynamic", "", "", Seq("p1", "p2")),
    // Once a dynamic field is encountered, all remaining fields are dynamic.
    ("dynamic suffix", "p1='',p2='b'", "", Seq("p1", "p2")))

  for {
    overwrite <- Seq(false, true)
    (caseName, spec, expectedStatic, dynamicColumns) <- partitionCases
    bucketType <- Seq(None, Some("hash"), Some("range"))
  } {
    test(s"${if (overwrite) "overwrite" else "append"}: $caseName, bucket=$bucketType") {
      val target = table(bucketType)
      val input = query(dynamicColumns)
      val r = relation(target, spec)
      val initialOptions = Map("sentinel" -> "retained")
      val plan = if (overwrite) {
        OverwritePartitionsDynamic(r, input, initialOptions, isByName = false)
      } else {
        AppendData(r, input, initialOptions, isByName = false)
      }
      val extensions = new OdpsExtensions
      val rule = new extensions.OptimizeWriteOdpsTable(spark)
      val optimized = rule(plan)
      val (newQuery, options) = optimized match {
        case append: AppendData => (append.query, append.writeOptions)
        case replace: OverwritePartitionsDynamic => (replace.query, replace.writeOptions)
        case other => fail(s"Unexpected write plan: $other")
      }
      assert(options(staticKey) == expectedStatic)
      assert(options(dynamicKey) == dynamicColumns.mkString(","))
      assert(options("sentinel") == "retained")
      assert(options("writeOdpsTableResolved") == "true")
      assert(rule(optimized) == optimized)

      bucketType match {
        case Some("hash") =>
          val sort = newQuery.asInstanceOf[Sort]
          assert(!sort.global)
          assert(sort.order.map(_.child) ==
            dynamicColumns.map(name => input.output.find(_.name == name).get) :+
              input.output.find(_.name == "payload").get)
          assert(sort.order.last.direction == Descending)
          val shuffle = sort.child.asInstanceOf[OdpsHashRepartition]
          assert(shuffle.numBuckets == 8)
          assert(shuffle.bucketAttributes == Seq(input.output.head))
          assert(shuffle.child == input)
        case _ =>
          assert(newQuery == input)
          assert(newQuery.collect { case hash: OdpsHashRepartition => hash }.isEmpty)
      }

      val requirements = writeRequirements(target, input, options, overwrite)
      val ordering = requirements.requiredOrdering()
      val orderedNames = ordering.toSeq.map(_.expression().asInstanceOf[NamedReference]
        .fieldNames().mkString("."))
      bucketType match {
        case Some("hash") =>
          assert(ordering.isEmpty)
          assert(requirements.requiredDistribution() == Distributions.unspecified())
          assert(requirements.requiredNumPartitions() == 0)
        case Some("range") =>
          assert(orderedNames == Seq("payload"))
          assert(ordering.head.direction() == SortDirection.DESCENDING)
          assert(requirements.requiredDistribution() != Distributions.unspecified())
          assert(requirements.requiredNumPartitions() == 8)
        case None =>
          assert(orderedNames == dynamicColumns)
          assert(ordering.forall(_.direction() == SortDirection.ASCENDING))
          assert(requirements.requiredDistribution() == Distributions.unspecified())
          assert(requirements.requiredNumPartitions() == 0)
      }
    }
  }

  test("hash table without sort columns only sorts the dynamic suffix") {
    val extensions = new OdpsExtensions
    val rule = new extensions.OptimizeWriteOdpsTable(spark)
    Seq(Seq.empty[String], Seq("p2"), Seq("p1", "p2")).foreach { dynamicColumns =>
      val spec = if (dynamicColumns.isEmpty) "p1=a,p2=b"
        else if (dynamicColumns.size == 1) "p1=a" else ""
      val input = query(dynamicColumns)
      val append = AppendData(relation(table(Some("hash"), sorted = false), spec),
        input, Map.empty[String, String], isByName = false)
      val optimized = rule(append).asInstanceOf[AppendData]
      if (dynamicColumns.isEmpty) {
        assert(optimized.query.isInstanceOf[OdpsHashRepartition])
      } else {
        val sort = optimized.query.asInstanceOf[Sort]
        assert(sort.order.map(_.child) == input.output.takeRight(dynamicColumns.size))
        assert(sort.child.isInstanceOf[OdpsHashRepartition])
      }
    }
  }

  test("unpartitioned writes do not add partition options or ordering") {
    val target = table(None).copy(partitionSchema = new StructType)
    val input = query(Nil)
    val extensions = new OdpsExtensions
    val rule = new extensions.OptimizeWriteOdpsTable(spark)
    val append = AppendData(relation(target, ""), input,
      Map.empty[String, String], isByName = false)
    val optimized = rule(append).asInstanceOf[AppendData]
    assert(!optimized.writeOptions.contains(staticKey))
    assert(!optimized.writeOptions.contains(dynamicKey))
    assert(optimized.query == input)
    assert(writeRequirements(target, input, optimized.writeOptions,
      overwrite = false).requiredOrdering().isEmpty)
  }

  test("resolution retains Spark 3.2 insert signature and forwards normalized partition spec") {
    val target = table(None)
    val input = query(Seq("p2"))
    val r: DataSourceV2Relation =
      relation(target, "").copy(options = CaseInsensitiveStringMap.empty())
    val insert = InsertIntoStatement(r, Map("P1" -> Some("a"), "p2" -> None),
      Nil, input, overwrite = true, ifPartitionNotExists = false)
    val extensions = new OdpsExtensions
    val rule = new extensions.ResolveOdpsTable(spark)
    val resolved = rule(insert).asInstanceOf[InsertIntoStatement]
    assert(resolved.overwrite)
    assert(resolved.query == input)
    val options = resolved.table.asInstanceOf[DataSourceV2Relation].options
    assert(options.get(staticKey).split(",").toSet == Set("p1=a", "p2=''"))
    assert(rule(resolved) == resolved)
  }
}
