// Takes the place of deploy/images/spark/AmlUcToken.scala in the image of the SQL engine: there a job signs in as its own machine identity, here every session
// reads as the person who opened it (doc 15 s5).
//
// The connector asks for the token when a session uses a catalog for the first time. Kyuubi writes the user of the session in the local property below for
// each statement; a session cannot change it. No user or no token means no answer from Unity Catalog, never the token of somebody else.
package io.unitycatalog.spark

import io.github.aml.sql.TokenStore
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import org.apache.spark.sql.SparkSession

object AmlUcToken {
  private val User = "kyuubi.session.user"

  def fromEnvironment(ucUri: String, env: collection.Map[String, String] = sys.env): Option[String] = {
    val user = SparkSession.getActiveSession.flatMap(s => Option(s.sparkContext.getLocalProperty(User)))
      .getOrElse(throw new IllegalStateException("no person is signed in to this session"))
    val file = TokenStore.file(user)
    if (!Files.isRegularFile(file)) throw new IllegalStateException(s"no token of Unity Catalog for $user: connect again")
    Some(new String(Files.readAllBytes(file), UTF_8))
  }
}
