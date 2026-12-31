package com.esri.spark

import com.esri.core.geometry.Envelope2D
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.codegen.Block.BlockHelper
import org.apache.spark.sql.catalyst.expressions.codegen.{CodeGenerator, CodegenContext, ExprCode}
import org.apache.spark.sql.catalyst.expressions.{Expression, ImplicitCastInputTypes}
import org.apache.spark.sql.types._

object QRFromGeomObj extends Serializable {
  /** The cell of the envelope's lower-left corner; null for an empty geometry, which is in no cell. */
  final def eval(bytes: Array[Byte],
                 cell: Double
                ): java.lang.Long = {
    val envp = new Envelope2D()
    bytes.geom.queryEnvelope2D(envp)
    if (envp.isEmpty) null else QRIntersectObj.eval(envp.xmin, envp.ymin, cell)
  }
}

final case class QRFromGeom(children: Seq[Expression])
  extends Expression with ImplicitCastInputTypes {

  override def foldable: Boolean = children.forall(_.foldable)

  override def nullable: Boolean = true

  override def inputTypes: Seq[DataType] = Seq(
    BinaryType,
    DoubleType,
  )

  override def dataType: DataType = LongType

  override def eval(inputRow: InternalRow): Any = {
    children match {
      case Seq(
      exprH: Expression,
      exprL: Expression
      ) =>
        val vH = exprH.eval(inputRow)
        val vL = exprL.eval(inputRow)
        if (vH == null || vL == null) null
        else {
          QRFromGeomObj.eval(
            vH.asInstanceOf[Array[Byte]],
            vL.asInstanceOf[Double],
          )
        }
      case _ => null
    }
  }

  override protected def doGenCode(ctx: CodegenContext,
                                   ev: ExprCode
                                  ): ExprCode = {
    val codeH = children.head.genCode(ctx)
    val codeL = children.last.genCode(ctx)

    val valueH = codeH.value
    val valueL = codeL.value

    val obj = QRFromGeomObj.getClass.getName.stripSuffix("$")
    val objEval = s"$obj.eval($valueH,$valueL)"
    val boxed = ctx.freshName("qr")
    ev.copy(code =
      code"""
        ${codeH.code}
        ${codeL.code}
        boolean ${ev.isNull} = ${codeH.isNull} || ${codeL.isNull};
        ${CodeGenerator.javaType(dataType)} ${ev.value} = ${CodeGenerator.defaultValue(dataType)};
        if (!${ev.isNull}) {
          Long $boxed = $objEval;
          ${ev.isNull} = $boxed == null;
          if (!${ev.isNull}) ${ev.value} = $boxed;
        }
        """)
  }

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): Expression =
    copy(newChildren)
}
