package com.esri.spark

import com.esri.core.geometry.Polyline
import org.apache.spark.sql.catalyst.expressions.Expression

final case class GDBPolyline2(children: Seq[Expression]) extends GDBShape {

  override protected def newShape: Polyline = new Polyline()

  override protected def wantZ: Boolean = false

  override protected def wantM: Boolean = false

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): Expression =
    copy(newChildren)
}
