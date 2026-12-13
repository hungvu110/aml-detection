// AML addition to the connector: a job of a machine identity gets its own Unity Catalog token (doc 06 s6.3).
//
// The connector 0.2.0 only takes a fixed token. A job cannot be given one in advance (it expires, and a token in sparkConf shows in the
// History Server), so the driver signs in itself: client credentials of its identity at Keycloak, then the token exchange of UC.
// Everything comes from environment variables, which Spark does not record; the client secret comes from a Secret key that only a pod
// of that identity may use (admission policy minio-secrets).
package io.unitycatalog.spark

import com.fasterxml.jackson.databind.ObjectMapper
import java.net.{URI, URLEncoder}
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.time.Duration

object AmlUcToken {
  private val TokenUrl = "UC_OAUTH_TOKEN_URL"
  private val ClientId = "UC_OAUTH_CLIENT_ID"
  private val ClientSecret = "UC_OAUTH_CLIENT_SECRET"

  /** None when the job was given none of the three variables; an error when it was given only some of them. */
  def fromEnvironment(ucUri: String, env: collection.Map[String, String] = sys.env): Option[String] = {
    val missing = Seq(TokenUrl, ClientId, ClientSecret).filterNot(name => env.get(name).exists(_.nonEmpty))
    if (missing.size == 3) None
    else if (missing.nonEmpty) throw new IllegalStateException(s"cannot sign in to Unity Catalog, not set: ${missing.mkString(", ")}")
    else {
      val client = env(ClientId)
      val identity = post(env(TokenUrl), client, "the identity provider",
        Seq("grant_type" -> "client_credentials", "client_id" -> client, "client_secret" -> env(ClientSecret)))
      Some(post(ucUri.stripSuffix("/") + "/api/1.0/unity-control/auth/tokens", client, "Unity Catalog", Seq(
        "grant_type" -> "urn:ietf:params:oauth:grant-type:token-exchange",
        "subject_token" -> identity,
        "subject_token_type" -> "urn:ietf:params:oauth:token-type:access_token",
        "requested_token_type" -> "urn:ietf:params:oauth:token-type:access_token")))
    }
  }

  // The answer and the form are never put in a message: they hold the secret and the tokens.
  private def post(url: String, client: String, who: String, form: Seq[(String, String)]): String = {
    val body = form.map { case (k, v) => s"$k=${URLEncoder.encode(v, "UTF-8")}" }.mkString("&")
    val request = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(30))
      .header("Content-Type", "application/x-www-form-urlencoded").POST(HttpRequest.BodyPublishers.ofString(body)).build()
    val response = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(15)).build().send(request, HttpResponse.BodyHandlers.ofString())
    if (response.statusCode() != 200)
      throw new IllegalStateException(s"$who answered ${response.statusCode()} to the token request of the client $client")
    val token = new ObjectMapper().readTree(response.body()).path("access_token").asText("")
    if (token.isEmpty) throw new IllegalStateException(s"$who returned no access_token for the client $client")
    token
  }
}
