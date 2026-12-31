// Takes the place of deploy/images/spark/AmlUcToken.scala in the image of the SQL engine: there a job signs in as its own machine identity, here every session
// reads as the person who opened it (doc 15 s5).
//
// The connector asks for the token when a session opens a catalog. That happens once for each session, while the connection opens (SessionGate), with the user
// and the sealed token that SessionGate wrote. A statement has the user of its session in the local property of Kyuubi, which goes first and which a session cannot change.
// No user or no token means no answer from Unity Catalog, never the token of somebody else.
package io.unitycatalog.spark

import io.github.aml.sql.Seal
import org.apache.spark.sql.SparkSession

object AmlUcToken {
  private val User = "kyuubi.session.user"

  def fromEnvironment(ucUri: String, env: collection.Map[String, String] = sys.env): Option[String] = {
    val session = SparkSession.getActiveSession.getOrElse(throw new IllegalStateException("no session asks for a catalog"))
    val user = Option(session.sparkContext.getLocalProperty(User)).orElse(session.conf.getOption("aml.sql.user"))
      .getOrElse(throw new IllegalStateException("no person is signed in to this session"))
    val token = session.conf.getOption("aml.sql.token").getOrElse(throw new IllegalStateException(s"no token of Unity Catalog for $user: connect again"))
    Some(Seal.open(user, token))
  }
}
