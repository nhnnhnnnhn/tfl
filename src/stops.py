"""
stops.py — Stop points polled for arrivals by the tfl_ingest DAG.

The names are checked against tfl_staging/seeds/stations.csv in the test suite, so
an ID that points at a different station fails CI.
"""

ARRIVAL_STOPS: dict[str, str] = {
    "940GZZLUOXC": "Oxford Circus",
    "940GZZLUKSX": "King's Cross St. Pancras",
    "940GZZLUVIC": "Victoria",
    "940GZZLUWLO": "Waterloo",
    "940GZZLULNB": "London Bridge",
    "940GZZLUPAC": "Paddington",
    "940GZZLULVT": "Liverpool Street",
    "940GZZLUCYF": "Canary Wharf",
    "940GZZLUGPK": "Green Park",
}

# Bus stops are not in the stations seed, so they are listed separately.
ARRIVAL_BUS_STOPS: list[str] = ["490000173RA"]
