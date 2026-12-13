// Run by the Dockerfile: AmlUcToken against a stub of Keycloak and of the UC token exchange on localhost.
import com.sun.net.httpserver.HttpServer
import io.unitycatalog.spark.AmlUcToken
import java.net.InetSocketAddress
import scala.collection.mutable

object AmlUcTokenCheck {
  def main(args: Array[String]): Unit = {
    val forms = mutable.Map.empty[String, String]
    var keycloakStatus = 200
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    def serve(path: String, status: () => Int, answer: String): Unit = server.createContext(path, exchange => {
      forms(path) = new String(exchange.getRequestBody.readAllBytes(), "UTF-8")
      val body = answer.getBytes("UTF-8")
      exchange.sendResponseHeaders(status(), body.length)
      exchange.getResponseBody.write(body)
      exchange.close()
    })
    serve("/token", () => keycloakStatus, """{"access_token":"idp-token"}""")
    serve("/api/1.0/unity-control/auth/tokens", () => 200, """{"access_token":"uc-token"}""")
    server.start()
    val base = s"http://127.0.0.1:${server.getAddress.getPort}"
    val env = Map("UC_OAUTH_TOKEN_URL" -> s"$base/token", "UC_OAUTH_CLIENT_ID" -> "svc-detect", "UC_OAUTH_CLIENT_SECRET" -> "s3cr&t")
    try {
      assert(AmlUcToken.fromEnvironment(base, env) == Some("uc-token"))
      assert(forms("/token").contains("grant_type=client_credentials") && forms("/token").contains("client_secret=s3cr%26t"), forms("/token"))
      assert(forms("/api/1.0/unity-control/auth/tokens").contains("subject_token=idp-token"))

      // a job that was given nothing is left alone
      assert(AmlUcToken.fromEnvironment(base, Map.empty[String, String]) == None)

      // half a configuration is a mistake that must be seen, not a silent anonymous client
      val partial = scala.util.Try(AmlUcToken.fromEnvironment(base, env - "UC_OAUTH_CLIENT_SECRET"))
      assert(partial.failed.get.getMessage.contains("UC_OAUTH_CLIENT_SECRET"), partial.toString)

      keycloakStatus = 401
      val refused = scala.util.Try(AmlUcToken.fromEnvironment(base, env)).failed.get.getMessage
      assert(refused.contains("401") && refused.contains("svc-detect") && !refused.contains("s3cr"), refused)
      println("token from the environment: ok")
    } finally server.stop(0)
  }
}
