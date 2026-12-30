"""Entry point of the load of the sanctions and PEP list (the code is in processing/src/aml_processing, copied into the image)."""
import sys

from aml_processing.watchlist_job import main

sys.exit(main())
