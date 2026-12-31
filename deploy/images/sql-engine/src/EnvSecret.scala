// The key with which the server of Kyuubi and the engine know each other (kyuubi.engine.security). Kyuubi's own ways put it in a setting, and the settings of the
// engine are in a ConfigMap that others can read; here both pods take it from an environment variable that Kubernetes fills from a Secret.
package io.github.aml.sql

import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.ha.HighAvailabilityConf.HA_ENGINE_REF_ID
import org.apache.kyuubi.service.authentication.EngineSecuritySecretProvider

class EnvSecret extends EngineSecuritySecretProvider {
  /** Kyuubi calls this when it starts. In the server (no engine id) its ZooKeeper runs by then and its door is still shut: the moment to close the list. */
  override def initialize(conf: KyuubiConf): Unit = if (conf.get(HA_ENGINE_REF_ID).isEmpty) EngineList.close(conf)

  override def getSecret(): String = {
    val secret = sys.env.getOrElse("AML_INTERNAL_KEY", "")
    if (secret.length < 16) throw new IllegalStateException("AML_INTERNAL_KEY is not set or too short")
    secret
  }
}
