# Copyright 2025 Entalpic
from unittest.mock import patch

import pytest

from lematerial_fetcher.fetcher.oqmd.transform import (
    OQMDTrajectoryTransformer,
    OQMDTransformer,
)

SPIN_POLARIZED = "{'ispin': 2}"


@pytest.fixture
def transformer():
    # The base constructor connects to the databases
    return OQMDTransformer.__new__(OQMDTransformer)


@pytest.mark.parametrize(
    "elements, settings, expected",
    [
        (["Fe", "O"], SPIN_POLARIZED, False),
        (["Li", "Ni", "O"], SPIN_POLARIZED, False),
        (["Co", "F"], SPIN_POLARIZED, False),
        (["Co", "O"], SPIN_POLARIZED, True),  # same U as MP
        (["Cu", "F"], SPIN_POLARIZED, True),  # no U in either database
        (["Fe", "Ni"], SPIN_POLARIZED, True),  # U only applies to oxides and fluorides
        (["Al", "O"], SPIN_POLARIZED, True),
        (["Ti", "Al"], SPIN_POLARIZED, False),  # different pseudopotential
        (["Al", "O"], "{'ispin': 1}", False),
        (["Al", "O"], "{}", False),
    ],
)
def test_cross_compatibility(transformer, elements, settings, expected):
    assert transformer._get_cross_compatibility(elements, settings) is expected


@pytest.mark.parametrize(
    "symbols, expected",
    [(["Fe", "O"], False), (["Ti", "Al"], False), (["Al", "O"], True)],
)
def test_trajectory_cross_compatibility(symbols, expected):
    """The spin check used to overwrite the exclusion of incompatible elements."""
    transformer = OQMDTrajectoryTransformer.__new__(OQMDTrajectoryTransformer)
    cell = {
        f"{axis}{i}": 4.0 * (axis == "xyz"[i - 1]) for axis in "xyz" for i in (1, 2, 3)
    }
    stress = {key: 0.0 for key in ("sxx", "syy", "szz", "sxy", "syz", "szx")}
    structures = {
        structure_id: {
            "id": structure_id,
            "composition_id": "".join(symbols),
            "nsites": 2,
            "ntypes": 2,
            "magmom": 0.0,
            "energy": -10.0,
            **cell,
            **stress,
        }
        for structure_id in (1, 2)
    }
    atoms = [
        {
            "element_id": symbol,
            "x": x,
            "y": x,
            "z": x,
            "fx": 0.0,
            "fy": 0.0,
            "fz": 0.0,
            "charge": 0.0,
        }
        for symbol, x in zip(symbols, (0.0, 0.5))
    ]
    calculation = {
        "input_id": 1,
        "output_id": 2,
        "label": "relaxation",
        "settings": SPIN_POLARIZED,
        "energy": -10.0,
        "nsteps": 1,
        "converged": True,
    }

    with (
        patch.object(transformer, "_get_calculations", return_value={7: [calculation]}),
        patch.object(
            transformer, "_get_structures_from_structure_ids", return_value=structures
        ),
        patch.object(
            transformer,
            "_get_atoms_from_structure_id",
            return_value={1: atoms, 2: atoms},
        ),
    ):
        trajectories = transformer.transform_row([{"id": 7}])

    assert trajectories
    assert {t.cross_compatibility for t in trajectories} == {expected}
