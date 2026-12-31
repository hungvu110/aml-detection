// Takes the place of the start of Python inside the engine of Kyuubi, as NoScala.scala does for Scala. Taking Python out of the image is not enough: before it
// tries to start it, Kyuubi writes the whole environment to the log of the engine, with the key of MinIO (found by the trial of e2e/).
package org.apache.kyuubi.engine.spark.operation

object ExecutePython {
  def init(): Unit = throw new SecurityException("the SQL engine only reads tables of Unity Catalog: Python is not allowed")
}
