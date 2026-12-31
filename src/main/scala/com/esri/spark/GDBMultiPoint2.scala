package com.esri.spark

import com.esri.core.geometry.MultiPoint
import org.apache.spark.sql.catalyst.expressions.Expression

final case class GDBMultiPoint2(children: Seq[Expression]) extends GDBShape {

  override protected def newShape: MultiPoint = new MultiPoint()

  override protected def wantZ: Boolean = false

  override protected def wantM: Boolean = false

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): Expression =
    copy(newChildren)
}
