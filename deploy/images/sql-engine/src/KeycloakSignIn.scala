// The sign-in of the SQL engine (doc 15 s5). Runs in the Kyuubi server.
//
// The person gives the user name and the password of Keycloak. Keycloak checks them, and Unity Catalog exchanges the token of Keycloak for its own. SessionGate
// hands that token to the engine, sealed for this person (Seal).
package io.github.aml.sql

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import java.net.{URI, URLEncoder}
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.time.Duration
import java.util.Base64
import java.util.concurrent.ConcurrentHashMap
import javax.security.sasl.AuthenticationException
import org.apache.kyuubi.service.authentication.PasswdAuthenticationProvider
import scala.util.control.NonFatal

/** The token of Unity Catalog of each person who signed in, in the memory of the server only. */
object SignedIn {
  private val tokens = new ConcurrentHashMap[String, String]()
  def put(user: String, token: String): Unit = tokens.put(Seal.checked(user), token)
  def token(user: String): String = Option(tokens.get(Seal.checked(user))).getOrElse(throw new SecurityException("sign in again"))
}

class KeycloakSignIn extends PasswdAuthenticationProvider {
  private val json = new ObjectMapper()
  private val http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build()
  private def env(name: String): String = sys.env.get(name).filter(_.nonEmpty).getOrElse(throw new IllegalStateException(s"$name is not set"))

  override def authenticate(user: String, password: String): Unit =
    try {
      if (password == null || password.isEmpty) throw new SecurityException("no password")
      Seal.checked(user)
      val identity = post(env("AML_TOKEN_URL"), "Keycloak", Seq("grant_type" -> "password", "scope" -> "openid", "client_id" -> env("AML_CLIENT_ID"),
        "client_secret" -> env("AML_CLIENT_SECRET"), "username" -> user, "password" -> password))
      // Keycloak also takes an e-mail as the user name: the rights must be those of the account that signed in, so both must be the same
      if (claims(identity).path("preferred_username").asText("") != user) throw new SecurityException("the account has another user name")
      SignedIn.put(user, post(env("AML_UC_URI").stripSuffix("/") + "/api/1.0/unity-control/auth/tokens", "Unity Catalog", Seq(
        "grant_type" -> "urn:ietf:params:oauth:grant-type:token-exchange", "subject_token" -> identity,
        "subject_token_type" -> "urn:ietf:params:oauth:token-type:access_token", "requested_token_type" -> "urn:ietf:params:oauth:token-type:access_token")))
    } catch {
      case NonFatal(error) => throw new AuthenticationException(s"sign-in refused: ${error.getMessage}")      // never holds the password or a token
    }

  private def claims(token: String): JsonNode = json.readTree(Base64.getUrlDecoder.decode(token.split('.')(1)))

  private def post(url: String, who: String, form: Seq[(String, String)]): String = {
    val body = form.map { case (k, v) => s"$k=${URLEncoder.encode(v, "UTF-8")}" }.mkString("&")
    val request = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(20)).header("Content-Type", "application/x-www-form-urlencoded")
      .POST(HttpRequest.BodyPublishers.ofString(body)).build()
    val response = http.send(request, HttpResponse.BodyHandlers.ofString())
    if (response.statusCode() != 200) throw new SecurityException(s"$who answered ${response.statusCode()}")
    val token = json.readTree(response.body()).path("access_token").asText("")
    if (token.isEmpty) throw new SecurityException(s"$who gave no token")
    token
  }
}
