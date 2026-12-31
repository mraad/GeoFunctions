"""pairwise_dissolve on a real local Spark session with the built jar.

Skipped when no shaded jar is found: set GF_JAR, or build one into target/ (./pw.sh).
Each case checks the row count and the total area, so a duplicate, a lost piece or a filled
hole all fail.
"""
import glob
import os
import shlex
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(os.path.dirname(os.path.dirname(HERE)))


def _jar():
    if os.environ.get("GF_JAR"):
        return os.environ["GF_JAR"]
    jars = [j for j in glob.glob(os.path.join(REPO, "target", "geofunctions-*.jar"))
            if not os.path.basename(j).startswith("original-") and "-2.1" not in os.path.basename(j)]
    return jars[0] if jars else None


JAR = _jar()


@unittest.skipIf(JAR is None, "no shaded geofunctions jar; set GF_JAR or run ./pw.sh")
class DissolveSparkTest(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.saved_env = dict(os.environ)
        os.environ.pop("SPARK_HOME", None)
        os.environ["PYSPARK_PYTHON"] = sys.executable
        # shlex.quote: pyspark splits this like a shell, and this repo's mount name can hold a space.
        jar = shlex.quote(JAR)
        os.environ["PYSPARK_SUBMIT_ARGS"] = f"--driver-class-path {jar} --jars {jar} pyspark-shell"
        from pyspark.sql import SparkSession
        cls.spark = (SparkSession.builder.master("local[2]").appName("DissolveSparkTest")
                     .config("spark.ui.showConsoleProgress", "false")
                     .config("spark.driver.bindAddress", "127.0.0.1")
                     .config("spark.driver.host", "127.0.0.1").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        os.environ.clear()
        os.environ.update(cls.saved_env)

    def dissolve(self, *wkts, **kwargs):
        import geofunctions as gf
        df = self.spark.createDataFrame([(w,) for w in wkts], "wkt string").select(gf.st_fromtext("wkt").alias("geom"))
        args = {"cell": 100_000.0, "dist": 100.0, "wkid": 3857, **kwargs}
        rows = (df.pairwise_dissolve(**args)
                .select(gf.st_area("geom").alias("a")).collect())
        return sorted(round(r.a, 6) for r in rows)

    def test_a_polygon_near_a_cell_edge_comes_out_once(self):
        # Wholly in cell q=0 but within dist of x=100000, and within dist of y=0 at every scale.
        self.assertEqual([7200.0], self.dissolve("POLYGON ((99900 10, 99990 10, 99990 90, 99900 90, 99900 10))"))

    def test_a_hole_survives(self):
        self.assertEqual([6000.0], self.dissolve(
            "POLYGON ((10 10, 90 10, 90 90, 10 90, 10 10), (40 40, 40 60, 60 60, 60 40, 40 40))"))

    def test_overlapping_polygons_across_a_cell_edge_merge_into_one(self):
        # Two 100x100 squares overlapping by 50x50 across x = 100000: 2 * 10000 - 2500.
        self.assertEqual([17500.0], self.dissolve(
            "POLYGON ((99950 1000, 100050 1000, 100050 1100, 99950 1100, 99950 1000))",
            "POLYGON ((100000 1050, 100100 1050, 100100 1150, 100000 1150, 100000 1050))"))

    def test_a_polygon_crossing_an_axis_comes_out_once(self):
        # x=0 is a cell edge at every cell size, so this never fits one cell.
        square = "POLYGON ((-50 1000, 50 1000, 50 1100, -50 1100, -50 1000))"
        self.assertEqual([10000.0], self.dissolve(square, breaker=3))
        around_origin = "POLYGON ((-50 -50, 50 -50, 50 50, -50 50, -50 -50))"
        self.assertEqual([10000.0], self.dissolve(around_origin, breaker=3))

    def test_no_margin_does_not_split_a_polygon_on_a_cell_edge(self):
        self.assertEqual([10000.0], self.dissolve(
            "POLYGON ((99950 1000, 100050 1000, 100050 1100, 99950 1100, 99950 1000))", dist=0.0))

    def test_the_breaker_merges_what_is_left(self):
        # One round cannot finish this; the remainder must not come back as overlapping pieces.
        self.assertEqual([10000.0], self.dissolve(
            "POLYGON ((99950 1000, 100050 1000, 100050 1100, 99950 1100, 99950 1000))", breaker=1))

    def test_a_clip_edge_across_a_tiny_gap_does_not_duplicate_a_polygon(self):
        # The first polygon is inside cell q=0 and touches the second at (4910, 1100). At x=4900,
        # where cell q=1 clips both, the gap is 0.4 mm: the union there joins them, cell q=0 does not.
        areas = self.dissolve(
            "POLYGON ((4600 1000, 4910 1000, 4910 1100, 4600 1099.9876, 4600 1000))",
            "POLYGON ((4500 1100, 5100 1100, 5100 1200, 4500 1200, 4500 1100))",
            cell=5000.0)
        self.assertAlmostEqual(90998.078, sum(areas), delta=1.0)

    def test_join_qr_rejects_a_qr_column_built_with_another_cell(self):
        import geofunctions as gf
        gf.st_register_functions()
        lhs = self.spark.sql("select id a, st_point(id * 250D - 1995D, 5D) geom from range(20)")
        rhs = self.spark.sql("select id b, st_rect(id * 250D - 2000D, 0D, id * 250D - 1800D, 100D) geom from range(20)")

        def prepared(dist):
            return (lhs.withColumn("qr", gf.qr_envp_explode("geom", 100.0, dist)),
                    rhs.withColumn("qr", gf.qr_envp_explode("geom", 100.0, dist)))
        for broadcast in (None, "rhs"):
            for dist in (0.0, 30.0):
                a, b = prepared(dist)
                self.assertEqual(20, gf.join_qr(a, b, 100.0, dist, oper="intersects", broadcast=broadcast).count())
            with self.assertRaisesRegex(Exception, "was not built with cell=1000.0"):
                gf.join_qr(*prepared(0.0), 1000.0, oper="intersects", broadcast=broadcast).count()

    def test_separate_polygons_stay_separate(self):
        self.assertEqual([100.0, 100.0], self.dissolve(
            "POLYGON ((1000 1000, 1010 1000, 1010 1010, 1000 1010, 1000 1000))",
            "POLYGON ((5000 5000, 5010 5000, 5010 5010, 5000 5010, 5000 5000))"))


if __name__ == "__main__":
    unittest.main()
