"""The one change to the connector (unitycatalog-spark 0.2.0): an answer without a temporary S3 key sets no key property.

The UC server is told to hand out the endpoint only (static-key-vending=endpoint-only), so that every job keeps its own MinIO key and
MinIO stays the hard boundary (doc 06). The connector used the key without a check and died with a NullPointerException.
"""
import pathlib
import sys

OLD = """      val awsCredentials = temporaryCredentials.getAwsTempCredentials
"""
NEW = """      val awsCredentials = temporaryCredentials.getAwsTempCredentials
      // AML patch: no key in the answer (the server vends the endpoint only) means the job uses its own key.
      if (awsCredentials == null) return Map.empty
"""

source = pathlib.Path(sys.argv[1])
text = source.read_text()
if text.count(OLD) != 1:
    sys.exit(f"the line to patch is not there exactly once ({text.count(OLD)}): check the new upstream source")
source.write_text(text.replace(OLD, NEW))
