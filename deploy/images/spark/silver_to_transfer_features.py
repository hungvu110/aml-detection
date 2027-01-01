"""Entry point of the job that makes the features of each ACH transfer (the code is in processing/src/aml_processing, copied into the image)."""
import sys

from aml_processing.transfer_features_job import main

sys.exit(main())
