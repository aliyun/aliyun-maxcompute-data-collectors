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

package org.apache.spark.sql.odps.catalyst.expressions

import java.math.{BigDecimal => JBigDecimal, BigInteger}

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.BoundReference
import org.apache.spark.sql.catalyst.expressions.codegen.GenerateUnsafeProjection
import org.apache.spark.sql.odps.bucket.OdpsDefaultHasher
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.Platform
import org.apache.spark.unsafe.types.UTF8String
import org.scalatest.funsuite.AnyFunSuite

class OdpsHashSuite extends AnyFunSuite {
  private def checkHash(dataType: DataType, value: Any, expected: Int): Unit = {
    assert(OdpsHashFunction.hash(value, dataType, 0L) === expected.toLong)
    val expression = OdpsHash(Seq(BoundReference(0, dataType, nullable = true)))
    val row = InternalRow(value)
    val combined = OdpsDefaultHasher.CombineHashVal(Array(expected))
    assert(expression.eval(row) === combined)
    // Generate directly: do not allow a projection factory to fall back to interpretation.
    val projection = GenerateUnsafeProjection.generate(Seq(expression))
    assert(projection(row).getInt(0) === combined)
    assert(expression.eval(InternalRow(null)) === 0)
    assert(projection(InternalRow(null)).getInt(0) === 0)
  }

  test("primitive values and typed nulls have matching interpreted and generated hashes") {
    val cases = Seq[(DataType, Any, Int)](
      (BooleanType, true, OdpsDefaultHasher.hashBoolean(true)),
      (BooleanType, false, OdpsDefaultHasher.hashBoolean(false)),
      (ByteType, (-7).toByte, OdpsDefaultHasher.hashLong(-7L)),
      (ShortType, (-1234).toShort, OdpsDefaultHasher.hashLong(-1234L)),
      (IntegerType, -123456, OdpsDefaultHasher.hashInt(-123456)),
      (LongType, Long.MaxValue, OdpsDefaultHasher.hashLong(Long.MaxValue)),
      (FloatType, 1.25f, OdpsDefaultHasher.hashFloat(1.25f)),
      (DoubleType, -3.5d, OdpsDefaultHasher.hashDouble(-3.5d)),
      (NullType, null, 0))
    cases.foreach { case (dataType, value, expected) => checkHash(dataType, value, expected) }
    assert(OdpsDefaultHasher.hashTinyInt(null) === 0)
    assert(OdpsDefaultHasher.hashSmallInt(null) === 0)
  }

  test("date hashes UTC epoch seconds and timestamp hashes seconds plus nanoseconds") {
    Seq(-1, 0, 1, 20000).foreach { days =>
      checkHash(DateType, days, OdpsDefaultHasher.hashLong(days.toLong * 86400L))
    }
    checkHash(TimestampType, 0L, OdpsDefaultHasher.hashLong(0L))
    checkHash(TimestampType, 1000001L, OdpsDefaultHasher.hashLong((1L << 30) | 1000L))
    checkHash(TimestampType, 123456789L,
      OdpsDefaultHasher.hashLong((123L << 30) | 456789000L))
  }

  test("binary and UTF8 strings hash their bytes, including empty and non-ASCII values") {
    Seq(Array.emptyByteArray, Array[Byte](0, 1, -1, -128, 127)).foreach { bytes =>
      val expected = OdpsDefaultHasher.hashUnsafeBytes(bytes, Platform.BYTE_ARRAY_OFFSET, bytes.length)
      checkHash(BinaryType, bytes, expected)
    }
    Seq("", "ascii", "中文é").foreach { text =>
      val value = UTF8String.fromString(text)
      val bytes = value.getBytes
      val expected = OdpsDefaultHasher.hashUnsafeBytes(bytes, Platform.BYTE_ARRAY_OFFSET, bytes.length)
      checkHash(StringType, value, expected)
    }
  }

  test("decimal hashes use the declared scale and both halves above precision 18") {
    val cases = Seq(
      ("12.34", 18, 2, new BigInteger("1234")),
      ("-12.34", 18, 2, new BigInteger("-1234")),
      ("0.00", 18, 2, BigInteger.ZERO),
      ("1E+3", 18, 0, new BigInteger("1000")),
      ("123456789012345678901234567890.12", 38, 2,
        new BigInteger("12345678901234567890123456789012")),
      ("-123456789012345678901234567890.12", 38, 2,
        new BigInteger("-12345678901234567890123456789012")),
      ("0.00", 38, 2, BigInteger.ZERO))
    cases.foreach { case (text, precision, scale, unscaled) =>
      val expected = OdpsDefaultHasher.hashLong(unscaled.longValue) +
        (if (precision > 18) OdpsDefaultHasher.hashLong(unscaled.shiftRight(64).longValue) else 0)
      val decimal = new JBigDecimal(text)
      assert(OdpsDefaultHasher.hashDecimal(decimal, precision, scale) === expected)
      checkHash(DecimalType(precision, scale), Decimal(decimal, precision, scale), expected)
    }
    assert(OdpsDefaultHasher.hashDecimal(null, 18, 2) === 0)
    assert(OdpsDefaultHasher.hashDecimal(new JBigDecimal("1.235"), 18, 2) ===
      OdpsDefaultHasher.hashLong(124L))
    assert(OdpsDefaultHasher.hashDecimal(new JBigDecimal("-1.235"), 18, 2) ===
      OdpsDefaultHasher.hashLong(-124L))
  }

  test("multiple children combine non-null hashes and reset the hash for null children") {
    val types = Seq(ByteType, DateType, StringType, TimestampType, DecimalType(18, 2), BinaryType)
    val values = Seq[Any]((-7).toByte, 1, null, 1000001L,
      Decimal(new JBigDecimal("12.34"), 18, 2), Array[Byte](0, -1))
    val expression = OdpsHash(types.zipWithIndex.map { case (dataType, index) =>
      BoundReference(index, dataType, nullable = true)
    })
    val expected = OdpsDefaultHasher.CombineHashVal(Array(
      OdpsDefaultHasher.hashLong(-7L), OdpsDefaultHasher.hashLong(86400L), 0,
      OdpsDefaultHasher.hashLong((1L << 30) | 1000L), OdpsDefaultHasher.hashLong(1234L),
      OdpsDefaultHasher.hashUnsafeBytes(Array[Byte](0, -1), Platform.BYTE_ARRAY_OFFSET, 2)))
    val row = InternalRow.fromSeq(values)
    val projection = GenerateUnsafeProjection.generate(Seq(expression))
    assert(expression.eval(row) === expected)
    assert(projection(row).getInt(0) === expected)
    val nullRow = InternalRow.fromSeq(types.map(_ => null))
    assert(expression.eval(nullRow) === 0)
    assert(projection(nullRow).getInt(0) === 0)
  }
}
