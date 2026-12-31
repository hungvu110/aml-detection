// The token of a person on its way from the server of Kyuubi to the engine, which are two pods (doc 15 s5). The server seals it, only the engine can open it, and
// only for the same user name: a sealed token that is copied into the session of somebody else does not open. Both pods get the key from a Secret.
package io.github.aml.sql

import java.nio.charset.StandardCharsets.UTF_8
import java.security.{MessageDigest, SecureRandom}
import java.util.Base64
import javax.crypto.Cipher
import javax.crypto.spec.{GCMParameterSpec, SecretKeySpec}

object Seal {
  /** Part of a SQL statement (SessionGate), so nothing else is accepted. Keycloak keeps user names in lower case. */
  private val UserName = "[a-z0-9][a-z0-9._-]{0,62}".r.pattern
  private val NonceBytes = 12
  private val TagBits = 128
  private val random = new SecureRandom()

  private lazy val key: SecretKeySpec = {
    val secret = sys.env.getOrElse("AML_SEAL_KEY", "")
    if (secret.length < 32) throw new IllegalStateException("AML_SEAL_KEY is not set or too short")
    new SecretKeySpec(MessageDigest.getInstance("SHA-256").digest(secret.getBytes(UTF_8)), "AES")
  }

  def checked(user: String): String = if (user != null && UserName.matcher(user).matches) user else throw new SecurityException("not a user name of Keycloak")

  private def cipher(mode: Int, user: String, nonce: Array[Byte]): Cipher = {
    val cipher = Cipher.getInstance("AES/GCM/NoPadding")
    cipher.init(mode, key, new GCMParameterSpec(TagBits, nonce))
    cipher.updateAAD(s"aml-sql-engine|${checked(user)}".getBytes(UTF_8))
    cipher
  }

  def close(user: String, token: String): String = {
    val nonce = new Array[Byte](NonceBytes)
    random.nextBytes(nonce)
    Base64.getUrlEncoder.withoutPadding.encodeToString(nonce ++ cipher(Cipher.ENCRYPT_MODE, user, nonce).doFinal(token.getBytes(UTF_8)))
  }

  def open(user: String, text: String): String =
    try {
      val (nonce, body) = Base64.getUrlDecoder.decode(text).splitAt(NonceBytes)
      new String(cipher(Cipher.DECRYPT_MODE, user, nonce).doFinal(body), UTF_8)
    } catch {
      case _: java.security.GeneralSecurityException | _: IllegalArgumentException => throw new SecurityException(s"the token of this session is not one of $user")
    }
}
