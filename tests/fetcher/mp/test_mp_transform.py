# Copyright 2025 Entalpic
from unittest.mock import MagicMock

import pytest

from lematerial_fetcher.fetcher.mp.transform import (
    MPTrajectoryTransformer,
    MPTransformer,
)
from lematerial_fetcher.models.models import RawStructure


@pytest.mark.parametrize("transformer_class", [MPTransformer, MPTrajectoryTransformer])
@pytest.mark.parametrize("license, is_kept", [("BY-C", True), ("BY-NC", False)])
def test_only_open_license_materials_are_transformed(
    transformer_class, license, is_kept
):
    # The base constructor connects to the databases
    transformer = transformer_class.__new__(transformer_class)
    source_db = MagicMock()
    source_db.fetch_items_with_ids.return_value = []
    material = RawStructure(
        id="mp-1",
        type="mp-material",
        attributes={
            "builder_meta": {"license": license},
            "task_types": {"mp-1": "Structure Optimization"},
            "calc_types": {"mp-1": "GGA Structure Optimization"},
            "deprecated_tasks": [],
        },
        last_modified=None,
    )

    transformer.transform_row(material, source_db, "tasks")

    # Tasks are only looked up for the materials that we keep
    assert source_db.fetch_items_with_ids.called is is_kept
