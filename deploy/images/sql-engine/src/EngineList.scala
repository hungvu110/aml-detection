// The list of the engines, in the ZooKeeper that Kyuubi runs inside its server. Other pods can reach that port, because the driver has to. Whoever can write there
// can offer itself as the engine and be given the sessions of people, or hold the lock that a new engine waits for.
//
// Kyuubi asks for no password in its own ZooKeeper: it puts `kyuubi.ha.zookeeper.auth.type` back to NONE when it starts, and what it makes is open to everybody. So
//   - before the server opens its door, the root of the list becomes ours, and what others put there before is removed (`close`)
//   - every session makes its nodes with the password again (SessionGate)
package io.github.aml.sql

import java.util.{ArrayList => JList}
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.ha.client.zookeeper.ZookeeperClientProvider
import org.apache.kyuubi.shaded.zookeeper.ZooDefs.Ids
import org.apache.kyuubi.shaded.zookeeper.data.ACL
import scala.collection.JavaConverters._

object EngineList {
  /** Kyuubi calls it once, when it starts (EnvSecret). An error here stops the server. */
  def close(conf: KyuubiConf): Unit = {
    val client = ZookeeperClientProvider.buildZookeeperClient(conf)
    client.start()
    try {
      val ours = new JList[ACL](Ids.READ_ACL_UNSAFE)
      ours.addAll(Ids.CREATOR_ALL_ACL)
      Seq("/", "/zookeeper", "/zookeeper/quota").foreach(client.setACL().withACL(ours).forPath(_))
      // The driver of a server that died may be among them: it stops, and the next person gets a new one
      client.getChildren.forPath("/").asScala.filter(_ != "zookeeper").foreach(name => client.delete().deletingChildrenIfNeeded().forPath(s"/$name"))
    } finally client.close()
  }
}
