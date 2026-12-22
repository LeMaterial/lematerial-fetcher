# Copyright 2025 Entalpic
import pytest

from lematerial_fetcher.fetcher.alexandria.fetch import read_scan_entry
from lematerial_fetcher.fetcher.alexandria.transform import AlexandriaTransformer
from lematerial_fetcher.models.optimade import Functional


@pytest.fixture
def scan_structure():
    lattice = {"matrix": [[4.0, 0.0, 0.0], [0.0, 4.0, 0.0], [0.0, 0.0, 4.0]]}
    entry = {
        "structure": {
            "@module": "pymatgen.core.structure",
            "@class": "Structure",
            "lattice": lattice,
            "sites": [
                {
                    "species": [{"element": element, "occu": 1}],
                    "abc": [x, x, x],
                    "properties": {
                        "magmom": 0.1,
                        "charge": charge,
                        "forces": [0.0, 0.0, force],
                    },
                }
                for element, x, charge, force in [
                    ("Na", 0.0, 6.5, 0.01),
                    ("Cl", 0.5, 7.5, -0.01),
                ]
            ],
        },
        "data": {
            "mat_id": "agm000000001",
            "stress": [[1.0, 0.0, 0.0], [0.0, 1.0, 0.0], [0.0, 0.0, 1.0]],
            "energy_total": -10.0,
            "energy_corrected": -10.5,
            "total_mag": 0.2,
            "band_gap_ind": 5.0,
            "dos_ef": 1.5,
        },
    }
    return read_scan_entry(entry, "2023-04-16T10:10:00")


@pytest.fixture
def transformer():
    # The transformation of a row does not need the databases of the transformer
    return AlexandriaTransformer.__new__(AlexandriaTransformer)


def test_scan_entry_is_transformed(scan_structure, transformer):
    (structure,) = transformer.transform_row(scan_structure)

    assert structure.id == "agm000000001-scan"
    assert structure.immutable_id == "agm000000001"
    assert structure.functional == Functional.SCAN
    assert structure.species_at_sites == ["Na", "Cl"]
    assert structure.energy == -10.0
    assert structure.energy_corrected == -10.5
    assert structure.forces == [[0.0, 0.0, 0.01], [0.0, 0.0, -0.01]]
    assert structure.charges == [6.5, 7.5]
    assert structure.magnetic_moments == [0.1, 0.1]
    assert structure.total_magnetization == 0.2
    assert structure.band_gap_indirect == 5.0


@pytest.mark.parametrize(
    "scan_energy, functionals",
    [(None, [Functional.PBESOL]), (-12.0, [Functional.PBESOL, Functional.SCAN])],
)
def test_empty_scan_fields_are_skipped(
    scan_structure, transformer, scan_energy, functionals
):
    attributes = scan_structure.attributes
    attributes |= {
        key.replace("_alexandria_", "_alexandria_scan_"): None
        for key in attributes
        if key.startswith("_alexandria_")
    }
    attributes["_alexandria_scan_energy"] = scan_energy
    attributes["_alexandria_xc_functional"] = "gga_x_pbesol + gga_c_pbesol"

    structures = transformer.transform_row(scan_structure)

    assert [structure.functional for structure in structures] == functionals
