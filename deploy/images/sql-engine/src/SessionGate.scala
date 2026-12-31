// What a client may write in its connection (doc 15 s5). Runs in the Kyuubi server.
//
// The settings of the first connection start the engine, so a client could turn the lock on reads off, add a jar or ask for Scala. Only the names below pass;
// any other setting ends the connection.
package io.github.aml.sql

import java.util.{Collections, Map => JMap}
import org.apache.kyuubi.plugin.SessionConfAdvisor
import scala.collection.JavaConverters._

object SessionGate {
  /** Written by the drivers and by the server itself. */
  private val Allowed = Set("use:catalog", "use:database", "kyuubi.client.ipAddress", "kyuubi.client.version", "kyuubi.server.ipAddress", "kyuubi.session.connection.url",
    "kyuubi.session.real.user", "kyuubi.session.name", "kyuubi.session.handle", "hive.server2.thrift.resultset.default.fetch.size")

  def refused(settings: Iterable[String]): Seq[String] = settings.filterNot(Allowed).toSeq.sorted
}

class SessionGate extends SessionConfAdvisor {
  override def getConfOverlay(user: String, sessionConf: JMap[String, String]): JMap[String, String] = {
    val refused = SessionGate.refused(sessionConf.asScala.keys)
    if (refused.nonEmpty) throw new SecurityException(s"these settings are not allowed in a connection: ${refused.mkString(", ")}")
    // Tools ask for the list of tables before any statement, and Kyuubi then does not say who asks. So the new session opens every catalog at once, as this
    // person; the first catalog is the one the session starts in. The name goes into SQL: TokenStore accepts only letters, digits, dot, dash and underscore.
    TokenStore.file(user)
    val catalogs = sys.env("AML_SQL_CATALOGS").split(',').map(_.trim).filter(_.nonEmpty)
    val opening = s"SET aml.sql.user=$user" +: (catalogs.tail :+ catalogs.head).map(c => s"USE $c")
    Collections.singletonMap("kyuubi.session.engine.spark.initialize.sql", opening.mkString(";"))
  }
}
