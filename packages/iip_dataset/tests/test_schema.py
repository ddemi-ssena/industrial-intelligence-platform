from iip_dataset import schema


def test_csv_header_matches_pinned_file() -> None:
    assert schema.CSV_HEADER == (
        "",
        "timestamp",
        "TP2",
        "TP3",
        "H1",
        "DV_pressure",
        "Reservoirs",
        "Oil_temperature",
        "Motor_current",
        "COMP",
        "DV_eletric",
        "Towers",
        "MPG",
        "LPS",
        "Pressure_switch",
        "Oil_level",
        "Caudal_impulses",
    )


def test_every_loaded_column_has_a_dtype() -> None:
    loaded = (schema.INDEX_COLUMN, schema.TIMESTAMP_COLUMN, *schema.SENSOR_COLUMNS)
    assert tuple(schema.CSV_DTYPES) == loaded
    assert schema.CSV_DTYPES["index"] == "int64"
    assert schema.CSV_DTYPES["timestamp"] == "str"
    assert {schema.CSV_DTYPES[c] for c in schema.SENSOR_COLUMNS} == {"float64"}


def test_analog_and_digital_sensors_do_not_overlap() -> None:
    assert not set(schema.ANALOG_SENSORS) & set(schema.DIGITAL_SENSORS)
    assert len(schema.SENSOR_COLUMNS) == 15


def test_sensor_info_covers_every_sensor_with_matching_kind() -> None:
    assert set(schema.SENSOR_INFO) == set(schema.SENSOR_COLUMNS)
    analog = {c for c, i in schema.SENSOR_INFO.items() if i.kind == "analog"}
    assert analog == set(schema.ANALOG_SENSORS)


def test_units_exist_for_analog_sensors_only() -> None:
    for column, info in schema.SENSOR_INFO.items():
        assert (info.unit is not None) == (info.kind == "analog"), column
    assert schema.SENSOR_INFO["Oil_temperature"].unit == "\u00b0C"
    assert schema.SENSOR_INFO["Motor_current"].unit == "A"
