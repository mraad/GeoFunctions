package com.esri.spark

import com.esri.core.geometry.Polygon
import org.apache.spark.sql.catalyst.expressions.Expression

final case class GDBPolygonM(children: Seq[Expression]) extends GDBShape {

  override protected def newShape: Polygon = new Polygon()

  override protected def wantZ: Boolean = true

  override protected def wantM: Boolean = true

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): Expression =
    copy(newChildren)
}
