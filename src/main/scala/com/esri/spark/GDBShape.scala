package com.esri.spark

import com.esri.core.geometry.{MultiPath, MultiPoint, MultiVertexGeometry, Point, Polygon}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.codegen.Block.BlockHelper
import org.apache.spark.sql.catalyst.expressions.codegen.{CodeGenerator, CodegenContext, ExprCode}
import org.apache.spark.sql.catalyst.expressions.{Expression, ImplicitCastInputTypes}
import org.apache.spark.sql.types._

/**
 * Decodes the `Shape` struct of the gdb reader (`struct<xmin, ymin, xmax, ymax, parts, coords>`)
 * into an Esri multipath or multipoint. `parts` holds the vertex count of each ring/path (one
 * entry, the point count, for a multipoint); `coords` holds the
 * vertices back to back, with as many values per vertex as the layer has dimensions:
 * 2 = (x, y), 3 = (x, y, z) on a Z layer or (x, y, m) on an M layer, 4 = (x, y, z, m).
 * The count is derived from the data, never assumed, so every GDB_* function reads every layer
 * type. Only a 3-value layer is ambiguous; `thirdIsM` (the function's own Z or M flavour)
 * decides it.
 */
private[spark] object GDBShapeObj {

  final def fill(geom: MultiVertexGeometry, row: InternalRow, wantZ: Boolean, wantM: Boolean, thirdIsM: Boolean): Array[Byte] = {
    val parts = row.getArray(4).toIntArray()
    val coords = row.getArray(5).toDoubleArray()
    val vertices = parts.sum
    val stride = if (vertices == 0) 2 else coords.length / vertices
    require(stride >= 2 && stride <= 4 && stride * vertices == coords.length,
      s"Shape coords (${coords.length} values) do not match parts ${parts.mkString("[", ",", "]")}")
    val zAt = if (wantZ && (stride == 4 || (stride == 3 && !thirdIsM))) 2 else -1
    val mAt = if (!wantM) -1 else if (stride == 4) 3 else if (stride == 3 && thirdIsM) 2 else -1
    // Esri rings close implicitly; the stored closing vertex would become a zero-length segment.
    val dropClosing = geom.isInstanceOf[Polygon]
    // Resolved once: this loop runs per vertex.
    val multiPoint = geom match { case m: MultiPoint => m; case _ => null }
    val path = geom match { case m: MultiPath => m; case _ => null }
    require(multiPoint != null || path != null, s"Unsupported target ${geom.getClass.getName}")
    var base = 0
    var p = 0
    while (p < parts.length) {
      val first = base
      var count = parts(p)
      if (dropClosing && count > 1 &&
        coords(base + (count - 1) * stride) == coords(first) &&
        coords(base + (count - 1) * stride + 1) == coords(first + 1)) count -= 1
      var n = 0
      while (n < count) {
        val i = base + n * stride
        val point = new Point(coords(i), coords(i + 1))
        if (zAt >= 0) point.setZ(coords(i + zAt))
        if (mAt >= 0) point.setM(coords(i + mAt))
        if (multiPoint != null) multiPoint.add(point)
        else if (n == 0) path.startPath(point)
        else path.lineTo(point)
        n += 1
      }
      base += parts(p) * stride
      p += 1
    }
    geom.bytes
  }
}

/** `(Shape: struct) => WKB` for one geometry type and one choice of Z and M. */
abstract class GDBShape extends Expression with ImplicitCastInputTypes {

  protected def newShape: MultiVertexGeometry

  protected def wantZ: Boolean

  /** Also decides that the third value of a 3-value layer is M. */
  protected def wantM: Boolean

  override def foldable: Boolean = children.forall(_.foldable)

  override def nullable: Boolean = children.exists(_.nullable)

  override def inputTypes: Seq[StructType.type] = Seq(StructType)

  override def dataType: DataType = BinaryType

  private[spark] final def decode(row: InternalRow): Array[Byte] =
    GDBShapeObj.fill(newShape, row, wantZ, wantM, thirdIsM = wantM)

  override def eval(inputRow: InternalRow): Any = {
    val v1 = children.head.eval(inputRow)
    if (v1 == null) null else decode(v1.asInstanceOf[InternalRow])
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val c1 = children.head.genCode(ctx)
    val obj = GDBShapeObj.getClass.getName.stripSuffix("$")
    val objEval = s"$obj.fill(new ${newShape.getClass.getName}(), ${c1.value}, $wantZ, $wantM, $wantM)"
    ev.copy(code =
      code"""
        ${c1.code}
        boolean ${ev.isNull} = ${c1.isNull};
        ${CodeGenerator.javaType(dataType)} ${ev.value} = ${CodeGenerator.defaultValue(dataType)};
        if (!${ev.isNull}) {
          ${ev.value} = $objEval;
        }
        """)
  }
}
