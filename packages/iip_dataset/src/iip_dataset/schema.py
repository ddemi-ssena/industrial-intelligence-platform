"""Column contract of `MetroPT3(AirCompressor).csv`, verified against the pinned file."""

from dataclasses import dataclass
from typing import Final, Literal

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


@dataclass(frozen=True)
class SensorInfo:
    description: str
    unit: str | None
    kind: Literal["analog", "digital"]


# Wording and units from "Data Description_Metro.pdf" in the UCI archive. The PDF gives
# units for the analog sensors only; digital signals carry none, so unit is None.
SENSOR_INFO: Final[dict[str, SensorInfo]] = {
    "TP2": SensorInfo("Pressure on the compressor", "bar", "analog"),
    "TP3": SensorInfo("Pressure generated at the pneumatic panel", "bar", "analog"),
    "H1": SensorInfo(
        "Pressure drop generated when the cyclonic separator filter discharges", "bar", "analog"
    ),
    "DV_pressure": SensorInfo(
        "Pressure drop when the towers discharge the air dryers; zero means the compressor "
        "is operating under load",
        "bar",
        "analog",
    ),
    "Reservoirs": SensorInfo(
        "Downstream pressure of the reservoirs; should be close to TP3", "bar", "analog"
    ),
    "Oil_temperature": SensorInfo("Oil temperature on the compressor", "\u00b0C", "analog"),
    "Motor_current": SensorInfo(
        "Current of one phase of the three-phase motor; about 0 A off, 4 A offloaded, "
        "7 A under load, 9 A starting",
        "A",
        "analog",
    ),
    "COMP": SensorInfo(
        "Air intake valve signal; active when there is no air intake (compressor off or offloaded)",
        None,
        "digital",
    ),
    "DV_eletric": SensorInfo(
        "Signal controlling the compressor outlet valve; active when running under load",
        None,
        "digital",
    ),
    "Towers": SensorInfo(
        "Selects the drying tower; inactive means tower one is working, active means tower two",
        None,
        "digital",
    ),
    "MPG": SensorInfo(
        "Starts the compressor under load via the intake valve when APU pressure falls "
        "below 8.2 bar",
        None,
        "digital",
    ),
    "LPS": SensorInfo("Activates when pressure drops below 7 bar", None, "digital"),
    "Pressure_switch": SensorInfo(
        "Detects the discharge in the air-drying towers", None, "digital"
    ),
    "Oil_level": SensorInfo(
        "Active when the oil level is below the expected value", None, "digital"
    ),
    "Caudal_impulses": SensorInfo(
        "Pulse count of the absolute amount of air flowing from the APU to the reservoirs",
        None,
        "digital",
    ),
}
