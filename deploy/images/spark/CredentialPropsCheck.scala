// Run by the Dockerfile against the connector jar: the original must fail it, the patched one must pass it.
import io.unitycatalog.client.model.{AwsCredentials, TemporaryCredentials}
import io.unitycatalog.spark.UCSingleCatalog

object CredentialPropsCheck {
  def main(args: Array[String]): Unit = {
    // UC gives the endpoint only, no key: nothing may be set, so that the job keeps using its own MinIO key.
    val none = UCSingleCatalog.generateCredentialProps("s3", new TemporaryCredentials())
    assert(none.isEmpty, s"expected no properties without a key, got ${none.keys}")

    // UC gives a temporary key: the connector must still use it, as before.
    val vended = new TemporaryCredentials()
    vended.setAwsTempCredentials(new AwsCredentials().accessKeyId("a").secretAccessKey("s").sessionToken("t"))
    val props = UCSingleCatalog.generateCredentialProps("s3", vended)
    assert(props.get("fs.s3a.access.key").contains("a") && props.get("fs.s3a.session.token").contains("t"), s"got ${props.keys}")
    println("credential properties: ok")
  }
}
