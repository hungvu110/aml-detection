"""Entry point of the silver to daily features job (the code is in processing/src/aml_processing, copied into the image)."""
import sys

from aml_processing.features_job import main

sys.exit(main())
