"""Entry point of the bronze to silver job of the transactions (the code is in processing/src/aml_processing, copied into the image)."""
import sys

from aml_processing.transaction_job import main

sys.exit(main())
