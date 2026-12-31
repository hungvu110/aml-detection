// Takes the place of the Scala shell inside the engine of Kyuubi. A client can ask for Scala instead of SQL, for one statement and without any setting of the
// session, and that code would run with the key of the engine. The class must exist, because the engine loads it at its start; it only refuses.
package org.apache.kyuubi.engine.spark.repl

import java.io.PrintWriter
import org.apache.spark.repl.SparkILoop
import org.apache.spark.sql.SparkSession

private[spark] class KyuubiSparkILoop private extends SparkILoop(None, new PrintWriter(System.out))

private[spark] object KyuubiSparkILoop {
  def apply(spark: SparkSession): KyuubiSparkILoop = throw new SecurityException("the SQL engine only reads tables of Unity Catalog: Scala is not allowed")
}
