"""Entry point of the scoring of the ACH transfers (the code is in processing/src/aml_processing, copied into the image)."""
import sys

from aml_processing.transfer_scoring import main

sys.exit(main())
