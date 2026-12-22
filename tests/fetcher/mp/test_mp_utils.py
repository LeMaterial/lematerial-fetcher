# Copyright 2025 Entalpic
import pytest

from lematerial_fetcher.fetcher.mp.utils import map_tasks_to_functionals
from lematerial_fetcher.models.models import RawStructure
from lematerial_fetcher.models.optimade import Functional


def make_task(task_id: str, energy: float, task_type: str = "Static") -> RawStructure:
    return RawStructure(
        id=task_id,
        type="mp-task",
        attributes={
            "input": {"parameters": {"LASPH": True, "ISPIN": 2}},
            "output": {"energy": energy},
            "nsites": 1,
            "task_type": task_type,
        },
        last_modified=None,
    )


@pytest.fixture
def tasks():
    # GGA has a lower energy and is a static calculation, but GGA+U must still win
    return {
        "gga": make_task("gga", -10.0),
        "gga-u": make_task("gga-u", -5.0, "Structure Optimization"),
    }


CALC_TYPES = {"gga": "GGA Static", "gga-u": "GGA+U Structure Optimization"}


def test_gga_u_is_preferred_over_gga(tasks):
    selected = map_tasks_to_functionals(tasks, CALC_TYPES)
    assert {functional: task.id for functional, task in selected.items()} == {
        Functional.PBE: "gga-u"
    }


def test_trajectories_keep_both_gga_and_gga_u(tasks):
    selected = map_tasks_to_functionals(tasks, CALC_TYPES, keep_all_calculations=True)
    assert list(selected) == [Functional.PBE]
    assert {task.id for task in selected[Functional.PBE]} == {"gga", "gga-u"}


@pytest.mark.parametrize("keep_all_calculations", [False, True])
def test_no_pbe_entry_without_pbe_tasks(keep_all_calculations):
    selected = map_tasks_to_functionals(
        {"r2scan": make_task("r2scan", -10.0)},
        {"r2scan": "r2SCAN Structure Optimization"},
        keep_all_calculations,
    )
    assert list(selected) == [Functional.r2SCAN]
