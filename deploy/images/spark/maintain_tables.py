"""Entry point of the weekly table maintenance (the code is in ingestion/src/aml_ingestion, copied into the image)."""
import sys

from aml_ingestion.maintain import main

sys.exit(main())
