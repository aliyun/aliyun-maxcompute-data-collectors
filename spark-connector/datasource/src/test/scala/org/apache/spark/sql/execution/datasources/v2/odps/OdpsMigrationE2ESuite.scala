package org.apache.spark.sql.execution.datasources.v2.odps

import java.io.FileInputStream
import java.util.{Properties, UUID}

import scala.collection.JavaConverters._

import com.aliyun.odps.Odps
import com.aliyun.odps.account.AliyunAccount
import com.aliyun.odps.task.SQLTask
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.execution.QueryExecution
import org.apache.spark.sql.util.QueryExecutionListener
import org.apache.spark.sql.odps.execution.exchange.OdpsShuffleExchangeExec
import org.apache.spark.sql.types._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

class OdpsMigrationE2ESuite extends AnyFunSuite with BeforeAndAfterAll {
  private var spark: SparkSession = _
  private var odps: Odps = _
  private val prefix = "migration_e2e_" + UUID.randomUUID().toString.replace("-", "").take(12)

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    val properties = new Properties
    val in = new FileInputStream(sys.env("ODPS_TEST_CONFIG"))
    try properties.load(in) finally in.close()
    def required(key: String): String = Option(properties.getProperty(key)).map(_.trim)
      .filter(_.nonEmpty).getOrElse(throw new IllegalArgumentException(s"Missing config key: $key"))
    odps = new Odps(new AliyunAccount(required("access_id"), required("access_key")))
    odps.setDefaultProject(required("project_name"))
    odps.setEndpoint(required("end_point"))
    spark = SparkSession.builder().master("local[2]").appName(getClass.getSimpleName)
      .config("spark.ui.enabled", "false")
      .config("spark.hadoop.odps.access.id", required("access_id"))
      .config("spark.hadoop.odps.access.key", required("access_key"))
      .config("spark.hadoop.odps.end.point", required("end_point"))
      .config("spark.hadoop.odps.project.name", required("project_name"))
      .config("spark.sql.catalog.odps", classOf[OdpsTableCatalog].getName)
      .config("spark.sql.extensions", "org.apache.spark.sql.execution.datasources.v2.odps.extension.OdpsExtensions")
      .config("spark.sql.defaultCatalog", "odps")
      .config("spark.sql.catalog.odps.enhanceWriteCheck", "true")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
      .config("spark.sql.shuffle.partitions", "4")
      .config("spark.sql.adaptive.enabled", "false").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
  }

  override protected def afterAll(): Unit = {
    try {
      if (spark != null) spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
    } finally super.afterAll()
  }

  private def ddl(sql: String): Unit = {
    val hints = Map("odps.sql.type.system.odps2" -> "true", "odps.sql.decimal.odps2" -> "true").asJava
    SQLTask.run(odps, odps.getDefaultProject, sql + ";", "MigrationE2E", hints, null).waitForSuccess()
  }

  private def withTable(suffix: String, definition: String)(body: String => Unit): Unit = {
    val name = prefix + "_" + suffix
    ddl(s"CREATE TABLE $name $definition LIFECYCLE 1")
    try body(name) finally odps.tables().delete(name)
  }

  private def bucketWrite(sql: String): Unit = {
    val seen = new java.util.concurrent.atomic.AtomicBoolean(false)
    val latch = new java.util.concurrent.CountDownLatch(1)
    val listener = new QueryExecutionListener {
      override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit = {
        if (qe.executedPlan.collect { case e: OdpsShuffleExchangeExec => e }.nonEmpty) seen.set(true)
        latch.countDown()
      }
      override def onFailure(funcName: String, qe: QueryExecution, error: Exception): Unit = latch.countDown()
    }
    spark.listenerManager.register(listener)
    try {
      spark.sql(sql).collect()
      assert(latch.await(30, java.util.concurrent.TimeUnit.SECONDS), "No query execution callback")
      assert(seen.get(), "Write did not execute OdpsShuffleExchangeExec")
    } finally spark.listenerManager.unregister(listener)
  }

  test("nested decimal struct map and array schema and Spark write round trip") {
    withTable("nested", "(id BIGINT, s STRUCT<price:DECIMAL(18,2),tags:ARRAY<DECIMAL(10,3)>>, m MAP<STRING,DECIMAL(38,18)>)") { name =>
      val expected = StructType(Seq(StructField("price", DecimalType(18, 2)),
        StructField("tags", ArrayType(DecimalType(10, 3)))))
      assert(spark.table(name).schema("s").dataType == expected)
      assert(spark.table(name).schema("m").dataType == MapType(StringType, DecimalType(38, 18)))
      spark.sql(s"INSERT INTO $name SELECT 1L, named_struct('price', CAST(12.34 AS DECIMAL(18,2)), 'tags', array(CAST(1.234 AS DECIMAL(10,3)), CAST(-2.500 AS DECIMAL(10,3)))), map('k', CAST('0.500000000000000001' AS DECIMAL(38,18)))").collect()
      val rows = spark.table(name).collect()
      assert(rows.length == 1)
      assert(rows(0).getLong(0) == 1L)
      assert(rows(0).getStruct(1).getDecimal(0) == new java.math.BigDecimal("12.34"))
      assert(rows(0).getStruct(1).getSeq[java.math.BigDecimal](1) == Seq(new java.math.BigDecimal("1.234"), new java.math.BigDecimal("-2.500")))
      assert(rows(0).getMap[String, java.math.BigDecimal](2) == Map("k" -> new java.math.BigDecimal("0.500000000000000001")))
    }
  }

  private val hashTypes = Seq(
    ("tiny", "TINYINT", "CAST(-7 AS TINYINT)"),
    ("small", "SMALLINT", "CAST(-1234 AS SMALLINT)"),
    ("string", "STRING", "'中文é'"),
    ("binary", "BINARY", "unhex('00ff80')"),
    ("date", "DATE", "DATE '2024-02-29'"),
    ("timestamp", "TIMESTAMP", "TIMESTAMP '2024-02-29 12:34:56.789001'"),
    ("decimal18", "DECIMAL(18,2)", "CAST('-12.34' AS DECIMAL(18,2))"),
    ("decimal38", "DECIMAL(38,18)", "CAST('12345678901234567890.123456789012345678' AS DECIMAL(38,18))"),
    ("negative_epoch", "TIMESTAMP", "TIMESTAMP '1969-12-31 23:59:59.999999'"))

  for ((label, dataType, literal) <- hashTypes; codegen <- Seq(true, false)) {
    test(s"hash bucket $label codegen=$codegen real writeCheck and readback") {
      spark.conf.set("spark.sql.codegen.wholeStage", codegen)
      spark.conf.set("spark.sql.codegen.factoryMode", if (codegen) "CODEGEN_ONLY" else "NO_CODEGEN")
      try {
        withTable(s"${label}_${if (codegen) "cg" else "nc"}",
          s"(id BIGINT, k $dataType) CLUSTERED BY (k) INTO 4 BUCKETS") { name =>
          val source = s"SELECT 1L AS id, $literal AS k UNION ALL SELECT 2L, CAST(NULL AS $dataType)"
          bucketWrite(s"INSERT OVERWRITE TABLE $name $source")
          val actual = spark.table(name).orderBy("id").collect()
          val expected = spark.sql(source).orderBy("id").collect()
          assert(actual.length == 2)
          actual.zip(expected).foreach { case (a, e) =>
            assert(a.getLong(0) == e.getLong(0))
            if (dataType == "BINARY") {
              assert(a.isNullAt(1) == e.isNullAt(1))
              if (!e.isNullAt(1)) assert(a.getAs[Array[Byte]](1).sameElements(e.getAs[Array[Byte]](1)))
            } else assert(a.get(1) == e.get(1))
          }
        }
      } finally {
        spark.conf.unset("spark.sql.codegen.wholeStage")
        spark.conf.unset("spark.sql.codegen.factoryMode")
      }
    }
  }

  test("static mixed dynamic append and overwrite preserve unrelated partitions") {
    withTable("partition_plain", "(id BIGINT) PARTITIONED BY (p1 STRING,p2 STRING)") { name =>
        def write(statement: String): Unit = { spark.sql(statement).collect() }
        def check(expected: Set[(Long, String, String)]): Unit = {
          val rows = spark.table(name).collect().map(r => (r.getLong(0), r.getString(1), r.getString(2)))
          assert(rows.length == expected.size)
          assert(rows.toSet == expected)
          val table = odps.tables().get(name)
          table.reload()
          val actualPartitions = table.getPartitionSpecs.asScala.map(p => (p.get("p1"), p.get("p2"))).toSet
          assert(actualPartitions == expected.map { case (_, p1, p2) => (p1, p2) })
        }
        write(s"INSERT INTO $name PARTITION(p1='a',p2='x') SELECT 1L")
        write(s"INSERT INTO $name PARTITION(p1='a',p2) SELECT 2L,'y'")
        write(s"INSERT INTO $name SELECT 3L,'b','z'")
        check(Set((1L,"a","x"), (2L,"a","y"), (3L,"b","z")))
        write(s"INSERT OVERWRITE TABLE $name PARTITION(p1='a',p2='x') SELECT 10L")
        check(Set((10L,"a","x"), (2L,"a","y"), (3L,"b","z")))
        write(s"INSERT OVERWRITE TABLE $name PARTITION(p1='a',p2) SELECT 20L,'y'")
        check(Set((10L,"a","x"), (20L,"a","y"), (3L,"b","z")))
        write(s"INSERT OVERWRITE TABLE $name SELECT 30L,'b','z'")
        check(Set((10L,"a","x"), (20L,"a","y"), (30L,"b","z")))
    }
  }

  test("hash clustered partitioned table writes dynamic partitions and stays overwrite-only") {
    withTable("partition_hash_dynamic", "(id BIGINT) PARTITIONED BY (p1 STRING,p2 STRING) CLUSTERED BY(id) INTO 4 BUCKETS") { name =>
      bucketWrite(s"INSERT OVERWRITE TABLE $name SELECT 1L,'a','x' UNION ALL SELECT 2L,'a','y' UNION ALL SELECT 3L,'b','z'")
      val rows = spark.table(name).collect().map(r => (r.getLong(0), r.getString(1), r.getString(2))).toSet
      assert(rows == Set((1L, "a", "x"), (2L, "a", "y"), (3L, "b", "z")))
      val table = odps.tables().get(name)
      table.reload()
      assert(table.getPartitionSpecs.asScala.map(p => (p.get("p1"), p.get("p2"))).toSet ==
        Set(("a", "x"), ("a", "y"), ("b", "z")))
      // Even a Spark append fails: the write session of a cluster table is overwrite-only.
      val error = intercept[Exception](spark.sql(s"INSERT INTO $name SELECT 4L,'c','w'").collect())
      assert(error.getMessage.contains("overwrite mode"), error.getMessage)
    }
  }

  /** Runs a write statement and returns the physical write plan Spark actually executed. */
  private def writeAndCapturePlan(sql: String): org.apache.spark.sql.execution.SparkPlan = {
    val captured = new java.util.concurrent.atomic.AtomicReference[org.apache.spark.sql.execution.SparkPlan]()
    val latch = new java.util.concurrent.CountDownLatch(1)
    val listener = new QueryExecutionListener {
      override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit = {
        val plan = qe.executedPlan
        if (plan.collect {
          case w: org.apache.spark.sql.execution.datasources.v2.V2ExistingTableWriteExec => w
        }.nonEmpty) {
          captured.compareAndSet(null, plan)
          latch.countDown()
        }
      }
      override def onFailure(funcName: String, qe: QueryExecution, error: Exception): Unit = latch.countDown()
    }
    spark.listenerManager.register(listener)
    try {
      spark.sql(sql).collect()
      assert(latch.await(30, java.util.concurrent.TimeUnit.SECONDS), "No query execution callback")
      val plan = captured.get()
      assert(plan != null, "Write failed, see the reported exception")
      plan
    } finally spark.listenerManager.unregister(listener)
  }

  private def sortKeys(plan: org.apache.spark.sql.execution.SparkPlan): Seq[Seq[String]] =
    plan.collect {
      case s: org.apache.spark.sql.execution.SortExec =>
        s.sortOrder.map(_.child.asInstanceOf[org.apache.spark.sql.catalyst.expressions.Attribute].name)
    }

  private def hasSort(plan: org.apache.spark.sql.execution.SparkPlan): Boolean =
    plan.collect { case _: org.apache.spark.sql.execution.SortExec => () }.nonEmpty

  test("fully static partition write adds no Sort to the physical plan") {
    withTable("static_only_plan", "(id BIGINT) PARTITIONED BY (p1 STRING,p2 STRING)") { name =>
      // Guard: the whole-stage codegen wrapper must not hide SortExec from the tree walk,
      // so first prove the collector can see a Sort when one is really required.
      val control = writeAndCapturePlan(
        s"INSERT INTO $name PARTITION(p1='a',p2='x') SELECT id FROM range(1, 3) ORDER BY id DESC")
      assert(hasSort(control), s"collector is blind, control plan:\n${control.treeString}")

      val plan = writeAndCapturePlan(
        s"INSERT INTO $name PARTITION(p1='a',p2='x') SELECT 3L")
      assert(!hasSort(plan),
        s"fully static partition write must not sort, got:\n${plan.treeString}")
      assert(plan.collect { case w: org.apache.spark.sql.execution.datasources.v2.V2ExistingTableWriteExec =>
        w }.nonEmpty, s"write operator not executed:\n${plan.treeString}")
      assert(spark.table(name).collect().map(_.getLong(0)).toSet == Set(1L, 2L, 3L))
    }
  }

  test("mixed static and dynamic partition write only sorts the dynamic column") {
    withTable("mixed_plan", "(id BIGINT) PARTITIONED BY (p1 STRING,p2 STRING)") { name =>
      val plan = writeAndCapturePlan(
        s"INSERT INTO $name PARTITION(p1='a',p2) SELECT 1L, p2 FROM VALUES ('y'), ('z') AS t(p2)")
      val keys = sortKeys(plan)
      assert(keys.nonEmpty, s"dynamic partition column must be sorted, got:\n${plan.treeString}")
      keys.foreach { k =>
        assert(k == Seq("p2"), s"mixed write must sort only the dynamic column p2, got $k")
      }
      assert(!plan.treeString.contains("p1 ASC"), s"static column must not be a sort key:\n${plan.treeString}")
      val rows = spark.table(name).collect()
      assert(rows.length == 2)
      // Read schema is (id, p1, p2): partition columns come after the data columns.
      assert(rows.map(r => (r.getLong(0), r.getString(1), r.getString(2))).toSet ==
        Set((1L, "a", "y"), (1L, "a", "z")))
    }
  }

  test("hash clustered table without sort columns uses bucket shuffle only") {
    withTable("hash_plan", "(id BIGINT, v BIGINT) PARTITIONED BY(p1 STRING) CLUSTERED BY(id) INTO 4 BUCKETS") { name =>
      val plan = writeAndCapturePlan(s"INSERT OVERWRITE TABLE $name PARTITION(p1='a') SELECT id, 10L FROM range(1, 3)")
      assert(plan.collect { case e: OdpsShuffleExchangeExec => e }.nonEmpty,
        s"bucket shuffle missing:\n${plan.treeString}")
      assert(!hasSort(plan), s"cluster table without SORTED BY must not sort:\n${plan.treeString}")
      assert(spark.table(name).collect().map(r => (r.getLong(0), r.getLong(1))).toSet == Set((1L, 10L), (2L, 10L)))
    }
  }

  test("hash clustered table with SORTED BY sorts by the table sort column, not the partition column") {
    withTable("hash_sorted_plan",
      "(id BIGINT, v BIGINT) PARTITIONED BY (p1 STRING) CLUSTERED BY(id) SORTED BY(v) INTO 4 BUCKETS") { name =>
      val plan = writeAndCapturePlan(
        s"INSERT OVERWRITE TABLE $name PARTITION(p1='a') SELECT id, 30L-id FROM range(1, 3)")
      val keys = sortKeys(plan)
      assert(keys.nonEmpty, s"declared sort column must be honoured:\n${plan.treeString}")
      keys.foreach { k =>
        assert(k == Seq("v"), s"expected sort key v, got $k")
      }
      assert(spark.table(name).collect().map(r => (r.getLong(0), r.getLong(1), r.getString(2))).toSet ==
        Set((1L, 29L, "a"), (2L, 28L, "a")))
    }
  }

  test("Spark decimal scale reduction before hash clustered write") {
    withTable("scale", "(id BIGINT, k DECIMAL(18,2)) CLUSTERED BY(k) INTO 4 BUCKETS") { name =>
      bucketWrite(s"INSERT OVERWRITE TABLE $name SELECT 1L,CAST(1.235 AS DECIMAL(18,2)) UNION ALL SELECT 2L,CAST(-1.235 AS DECIMAL(18,2)) UNION ALL SELECT 3L,CAST(0.000001 AS DECIMAL(18,2))")
      assert(spark.table(name).orderBy("id").collect().toSeq == Seq(
        Row(1L, new java.math.BigDecimal("1.24")), Row(2L, new java.math.BigDecimal("-1.24")), Row(3L, new java.math.BigDecimal("0.00"))))
    }
  }
}
