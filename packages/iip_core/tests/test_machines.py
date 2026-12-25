from iip_core import machines
from iip_core.events import DEFAULT_MACHINE_ID, SOURCE


def test_the_registry_holds_the_replayed_compressor() -> None:
    [compressor] = machines.MACHINES
    assert compressor.machine_id == DEFAULT_MACHINE_ID
    assert (compressor.source, compressor.simulated) == (SOURCE, False)
    assert machines.machine(DEFAULT_MACHINE_ID) is compressor


def test_an_unknown_id_is_not_registered() -> None:
    assert machines.machine("OTHER") is None
    assert machines.machine("") is None
