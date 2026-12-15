"""Entry point of the landing to bronze job (the code is in ingestion/src/aml_ingestion, copied into the image)."""
import sys

from aml_ingestion.job import main

sys.exit(main())
