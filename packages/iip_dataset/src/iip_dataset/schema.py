"""Column contract of `MetroPT3(AirCompressor).csv`, verified against the pinned file."""

from typing import Final

# The CSV header's first column has an empty name; it is the UCI "index" (role: ID).
SOURCE_INDEX_HEADER: Final = ""
INDEX_COLUMN: Final = "index"
TIMESTAMP_COLUMN: Final = "timestamp"
TIMESTAMP_PARSED_COLUMN: Final = "timestamp_parsed"
TIMESTAMP_FORMAT: Final = "%Y-%m-%d %H:%M:%S"

ANALOG_SENSORS: Final = (
    "TP2",
    "TP3",
    "H1",
    "DV_pressure",
    "Reservoirs",
    "Oil_temperature",
    "Motor_current",
)

# Stored as 0.0/1.0 floats in the source file; kept as float64 rather than coerced.
DIGITAL_SENSORS: Final = (
    "COMP",
    "DV_eletric",
    "Towers",
    "MPG",
    "LPS",
    "Pressure_switch",
    "Oil_level",
    "Caudal_impulses",
)

SENSOR_COLUMNS: Final = ANALOG_SENSORS + DIGITAL_SENSORS

CSV_HEADER: Final = (SOURCE_INDEX_HEADER, TIMESTAMP_COLUMN, *SENSOR_COLUMNS)

CSV_DTYPES: Final[dict[str, str]] = {
    INDEX_COLUMN: "int64",
    TIMESTAMP_COLUMN: "str",
    **dict.fromkeys(SENSOR_COLUMNS, "float64"),
}
