"""Entry point of the silver to daily tables job (the code is in processing/src/aml_processing, copied into the image)."""
import sys

from aml_processing.daily_job import main

sys.exit(main())
