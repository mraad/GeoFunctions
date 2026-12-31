package com.esri.spark

import com.esri.core.geometry.Polyline
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.codegen.Block.BlockHelper
import org.apache.spark.sql.catalyst.expressions.codegen.{CodeGenerator, CodegenContext, ExprCode}
import org.apache.spark.sql.catalyst.expressions.{Expression, ImplicitCastInputTypes}
import org.apache.spark.sql.catalyst.util.ArrayData
import org.apache.spark.sql.types._


object STPolyline2Obj extends Serializable {
  final def eval(arrData: ArrayData): Array[Byte] = {
    if (arrData.hasNull) return null
    val polyline = new Polyline()
    val doubles = arrData.toDoubleArray()
    var i = 0
    var j = 1
    val n = doubles.length
    while (i < n) {
      val x = doubles(i)
      val y = doubles(j)
      i match {
        case 0 => polyline.startPath(x, y)
        case _ => polyline.lineTo(x, y)
      }
      i += 2
      j += 2
    }
    polyline.bytes
  }
}

final case class STPolyline2(children: Seq[Expression])
  extends Expression with ImplicitCastInputTypes {

  override def foldable: Boolean = children.forall(_.foldable)

  // A null element gives null.
  override def nullable: Boolean = true

  override def inputTypes: Seq[DataType] = Seq(
    ArrayType(DoubleType, containsNull = false),
  )

  override def dataType: DataType = BinaryType

  override def eval(inputRow: InternalRow): Any = {
    children match {
      case Seq(e1: Expression) =>
        val v1 = e1.eval(inputRow)
        if (v1 == null) null
        else {
          STPolyline2Obj.eval(
            v1.asInstanceOf[ArrayData],
          )
        }
      case _ => null
    }
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val c1 = children.head.genCode(ctx)

    val a1 = c1.value

    val obj = STPolyline2Obj.getClass.getName.stripSuffix("$")
    val objEval = s"$obj.eval($a1)"
    ev.copy(code =
      code"""
        ${c1.code}
        boolean ${ev.isNull} = ${c1.isNull};
        ${CodeGenerator.javaType(dataType)} ${ev.value} = ${CodeGenerator.defaultValue(dataType)};
        if (!${ev.isNull}) {
          ${ev.value} = $objEval;
          ${ev.isNull} = ${ev.value} == null;
        }
        """)
  }

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): Expression =
    copy(newChildren)
}
