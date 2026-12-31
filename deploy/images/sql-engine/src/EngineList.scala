// The list of the engines, in the ZooKeeper that Kyuubi runs inside its server. Other pods can reach that port, because the driver has to. Whoever can write there
// can offer itself as the engine and be given the sessions of people, or hold the lock that a new engine waits for.
//
// Kyuubi asks for no password in its own ZooKeeper: it puts `kyuubi.ha.zookeeper.auth.type` back to NONE when it starts, and what it makes is open to everybody. So
//   - before the server opens its door, the root of the list becomes ours: others can read it, and make nothing in it (`close`)
//   - every session makes its nodes with the password again (SessionGate)
package io.github.aml.sql

import java.util.{ArrayList => JList}
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.ha.client.zookeeper.ZookeeperClientProvider
import org.apache.kyuubi.shaded.zookeeper.ZooDefs.{Ids, Perms}
import org.apache.kyuubi.shaded.zookeeper.data.ACL
import scala.collection.JavaConverters._

object EngineList {
  def close(conf: KyuubiConf): Unit = {
    val client = ZookeeperClientProvider.buildZookeeperClient(conf)
    client.start()
    try {
      val ours = new JList[ACL](Ids.READ_ACL_UNSAFE)
      ours.addAll(Ids.CREATOR_ALL_ACL)
      client.setACL().withACL(ours).forPath("/")
      // the driver of a server that died can be back before this line, with the password. A node that anybody can write is of somebody else
      val open = client.getChildren.forPath("/").asScala.filter(_ != "zookeeper").filter(name =>
        client.getACL.forPath(s"/$name").asScala.exists(acl => acl.getId == Ids.ANYONE_ID_UNSAFE && acl.getPerms != Perms.READ))
      if (open.nonEmpty) throw new IllegalStateException(s"somebody else wrote in the list of the engines: ${open.mkString(", ")}")
    } finally client.close()
  }
}
