"""The machine registry: every machine the platform knows (docs/api.md).

The dataset has one machine, the MetroPT-3 air compressor, and the producer only emits its id, so
the registry is a constant. A simulated machine would be added here with `simulated=True`.
"""

from dataclasses import dataclass
from typing import Final

from iip_core.events import DEFAULT_MACHINE_ID, SOURCE


@dataclass(frozen=True)
class Machine:
    machine_id: str
    name: str
    source: str
    simulated: bool


MACHINES: Final = (
    Machine(DEFAULT_MACHINE_ID, "MetroPT-3 air compressor", SOURCE, simulated=False),
)

_BY_ID: Final = {m.machine_id: m for m in MACHINES}


def machine(machine_id: str) -> Machine | None:
    """The registered machine with this id, or `None`."""
    return _BY_ID.get(machine_id)
