package com.esri.spark

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{CreateArray, Expression, Literal, UnsafeProjection}
import org.apache.spark.sql.types._
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/**
 * Bad text, empty geometries, NaN coordinates and null elements, in interpreted and generated
 * evaluation alike. Each of these used to crash a later function or return a wrong value.
 * Run with: mvn -DskipTests=false -Dsuites=com.esri.spark.EdgeCaseSpec test
 */
class EdgeCaseSpec extends AnyFlatSpec with Matchers {

  /** The value from both evaluation paths, checked to agree. */
  private def run(e: Expression): Any = {
    val interpreted = e.eval(InternalRow.empty)
    val row = UnsafeProjection.create(Seq(e))(InternalRow.empty)
    val generated = if (row.isNullAt(0)) null else row.get(0, e.dataType)
    withClue(s"$e: ")(generated shouldBe interpreted)
    interpreted
  }

  private def wkt(s: String): Expression = STFromText(Seq(Literal(s)))

  private def text(e: Expression): String = String.valueOf(run(STAsText(Seq(e))))

  private def num(d: Double): Expression = Literal(d)

  private val nan = num(Double.NaN)

  "ST_FROMTEXT" should "return null for text that is no geometry" in {
    Seq("", "junk", "POLYGN((0 0").foreach(s => Option(run(wkt(s))) shouldBe None)
    Option(run(STArea(Seq(wkt("junk"))))) shouldBe None
  }

  "ST_CENTROID" should "return an empty point for an empty geometry" in {
    text(STCentroid(Seq(wkt("POLYGON EMPTY")))) shouldBe "POINT EMPTY"
    text(STCentroid(Seq(wkt("POLYGON ((0 0, 0 2, 2 2, 2 0, 0 0))")))) shouldBe "POINT (1 1)"
  }

  "QR_FROMXY" should "give null for NaN and reject what has no cell" in {
    run(QRFromXY(Seq(num(-1), num(250), num(100)))) shouldBe ((-1L << 32) | 2L)
    Option(run(QRFromXY(Seq(nan, num(1), num(100))))) shouldBe None
    Option(run(QRFromXY(Seq(num(1), nan, num(100))))) shouldBe None
    an[IllegalArgumentException] should be thrownBy run(QRFromXY(Seq(num(1), num(1), num(0))))
    an[IllegalArgumentException] should be thrownBy run(QRFromXY(Seq(num(4294967296.5), num(0.5), num(1))))
  }

  "QR_FROMGEOM" should "give null for an empty geometry and reject a bad cell" in {
    run(QRFromGeom(Seq(wkt("POINT (-1 250)"), num(100)))) shouldBe ((-1L << 32) | 2L)
    Option(run(QRFromGeom(Seq(wkt("POINT EMPTY"), num(100))))) shouldBe None
    an[IllegalArgumentException] should be thrownBy run(QRFromGeom(Seq(wkt("POINT (1 1)"), num(0))))
  }

  "QR_CONTAINSGEOM" should "be false for an empty geometry and for an index past Int" in {
    def in(qr: Long, geom: String, cell: Double): Any = run(QRContainsGeom(Seq(Literal(qr), num(cell), wkt(geom))))

    in((-1L << 32) | 2L, "LINESTRING (-90 210, -10 290)", 100) shouldBe true
    in((-1L << 32) | 2L, "LINESTRING (-90 210, 10 290)", 100) shouldBe false
    in(0L, "POINT EMPTY", 100) shouldBe false
    in(0L, "POINT (4294967296.5 0.5)", 1) shouldBe false
    an[IllegalArgumentException] should be thrownBy in(0L, "POINT (1 1)", 0)
  }

  "ST_HAVERSINE" should "be a number for antipodal points" in {
    (0 until 13000).foreach { i =>
      val (lon, lat) = (i * 0.0271 - 180, i * 0.0137 - 90)
      STHaversineObj.eval(lon, lat, lon + 180, -lat) shouldBe 6378137.0 * math.Pi +- 1.0
    }
  }

  "Geometries built from an array" should "be null when an element is null" in {
    val points = CreateArray(Seq(wkt("POINT (0 0)"), Literal.create(null, BinaryType), wkt("POINT (1 1)")))
    val doubles = CreateArray(Seq(num(0), num(0), num(10), Literal.create(null, DoubleType), num(5), num(5)))
    Seq(STPolygon(Seq(points)), STPolyline(Seq(points)), STMultipoint(Seq(points)),
      STPolygon2(Seq(doubles)), STPolyline2(Seq(doubles)))
      .foreach(e => withClue(s"$e: ")(Option(run(e)) shouldBe None))
  }

  "ST_UNIONCOL" should "clean a lone geometry as it cleans several" in {
    val bowtie = wkt("POLYGON ((0 0, 10 10, 10 0, 0 10, 0 0))")

    def area(geoms: Expression*): Any = run(STArea(Seq(STUnionCol(Seq(CreateArray(geoms), Literal("-1"))))))

    area(bowtie) shouldBe 50.0
    area(bowtie, bowtie) shouldBe 50.0
  }
}
