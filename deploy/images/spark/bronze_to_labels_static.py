"""Entry point of the bronze to labels job of the static sets (the code is in processing/src/aml_processing, copied into the image)."""
import sys

from aml_processing.labels_job import main

sys.exit(main())
