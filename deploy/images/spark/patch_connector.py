"""The two changes to the connector (unitycatalog-spark 0.2.0).

1. An answer without a temporary S3 key sets no key property.

The UC server is told to hand out the endpoint only (static-key-vending=endpoint-only), so that every job keeps its own MinIO key and
MinIO stays the hard boundary (doc 06). The connector used the key without a check and died with a NullPointerException.

2. Without a `token` option, the connector asks AmlUcToken for one (the job signs in as its machine identity).
"""
import pathlib
import sys

OLD = """      val awsCredentials = temporaryCredentials.getAwsTempCredentials
"""
NEW = """      val awsCredentials = temporaryCredentials.getAwsTempCredentials
      // AML patch: no key in the answer (the server vends the endpoint only) means the job uses its own key.
      if (awsCredentials == null) return Map.empty
"""

TOKEN_OLD = """    val token = options.get("token")
"""
TOKEN_NEW = """    // AML patch: without a token option, a job of a machine identity signs in itself (AmlUcToken).
    val token = Option(options.get("token")).filter(_.nonEmpty).getOrElse(AmlUcToken.fromEnvironment(urlStr).orNull)
"""

source = pathlib.Path(sys.argv[1])
text = source.read_text()
for old, new in ((OLD, NEW), (TOKEN_OLD, TOKEN_NEW)):
    if text.count(old) != 1:
        sys.exit(f"the line to patch is not there exactly once ({text.count(old)}): check the new upstream source\n{old}")
    text = text.replace(old, new)
source.write_text(text)
