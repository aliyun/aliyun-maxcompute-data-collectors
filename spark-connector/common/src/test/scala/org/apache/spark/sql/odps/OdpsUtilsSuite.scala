package org.apache.spark.sql.odps

import org.apache.spark.sql.types._
import org.scalatest.funsuite.AnyFunSuite

import java.io.IOException

class OdpsUtilsSuite extends AnyFunSuite {

  test("typeStr2Type preserves commas inside nested decimal types") {
    assert(OdpsUtils.typeStr2Type("struct<amount:decimal(18,2),id:bigint>") ==
      StructType(Seq(StructField("amount", DecimalType(18, 2)), StructField("id", LongType))))
    assert(OdpsUtils.typeStr2Type("map<decimal(18,2),decimal(38,18)>") ==
      MapType(DecimalType(18, 2), DecimalType(38, 18)))
    assert(OdpsUtils.typeStr2Type(
      "struct<items:array<struct<amount:decimal(38,18),name:string>>,attrs:map<string,decimal(10,3)>>") ==
      StructType(Seq(
        StructField("items", ArrayType(StructType(Seq(
          StructField("amount", DecimalType(38, 18)), StructField("name", StringType))))),
        StructField("attrs", MapType(StringType, DecimalType(10, 3))))))
  }

  test("retryOnSpecificError") {
    val result = OdpsUtils.retryOnSpecificError(2, OdpsUtils.SESSION_ERROR_MESSAGE) {
      () => true
    }
    assert(result)

    intercept[UnsupportedOperationException] {
      OdpsUtils.retryOnSpecificError(2, OdpsUtils.SESSION_ERROR_MESSAGE) {
        () =>
          throw new UnsupportedOperationException("UnsupportedOperationException")
      }
    }

    intercept[UnsupportedOperationException] {
      OdpsUtils.retryOnSpecificError(2, OdpsUtils.SESSION_ERROR_MESSAGE) {
        () =>
          throw new UnsupportedOperationException()
      }
    }

    intercept[IOException] {
      OdpsUtils.retryOnSpecificError(2, OdpsUtils.SESSION_ERROR_MESSAGE) {
        () =>
          throw new IOException("OTSTimeout")
      }
    }
  }

}

