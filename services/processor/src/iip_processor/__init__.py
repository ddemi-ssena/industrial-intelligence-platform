"""Consumes sensor.raw; validates and cleans it into sensor.processed, routes rejects to
sensor.dlq and records them in MongoDB."""

__version__ = "0.1.0"
