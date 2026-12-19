"""Entry point of the bronze to silver job of the static sets (the code is in processing/src/aml_processing, copied into the image)."""
import sys

from aml_processing.static_job import main

sys.exit(main())
