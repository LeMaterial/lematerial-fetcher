# Copyright 2025 Entalpic
"""The export tests need a PostgreSQL server, since they check the SQL itself.

They are skipped if no server is reachable. Set ``LEMATERIALFETCHER_TEST_DB_CONN_STR``
to choose the server.
"""

import json
import os
import random
import uuid
from unittest.mock import patch

import psycopg2
import pytest

from lematerial_fetcher.database.postgres import OptimadeDatabase, TrajectoriesDatabase
from lematerial_fetcher.models.optimade import Functional
from lematerial_fetcher.push import Push
from lematerial_fetcher.utils.config import PushConfig

CONN_STR = os.environ.get(
    "LEMATERIALFETCHER_TEST_DB_CONN_STR",
    "host=localhost user=root password=root dbname=lematerial sslmode=disable",
)


def make_push(data_dir, table_name="table", data_type="optimade", debug=True, **kwargs):
    config = PushConfig(
        log_dir=str(data_dir),
        max_retries=1,
        num_workers=2,
        retry_delay=1,
        log_every=10,
        page_offset=0,
        page_limit=10,
        source_db_conn_str=CONN_STR,
        source_table_name=table_name,
        hf_repo_id="test/test",
        data_dir=str(data_dir),
        **kwargs,
    )
    return Push(config, data_type=data_type, debug=debug)


def test_every_functional_is_exported(tmp_path):
    push = make_push(tmp_path)
    with patch.object(push, "download_db_as_csv", return_value=None) as download:
        push.push()

    exported = [call.kwargs["data_dir"].name for call in download.call_args_list]
    assert exported == [f"compatible_{f.value}" for f in Functional] + [
        "non_compatible"
    ]


@pytest.mark.parametrize(
    "data_type, database_class",
    [("optimade", OptimadeDatabase), ("trajectories", TrajectoriesDatabase)],
)
def test_exported_columns_exist_in_database(tmp_path, data_type, database_class):
    push = make_push(tmp_path, data_type=data_type)
    assert set(push.columns) <= set(database_class.columns())


@pytest.fixture
def make_table():
    try:
        conn = psycopg2.connect(CONN_STR)
    except psycopg2.OperationalError:
        pytest.skip("No PostgreSQL server available")

    tables = []

    def _make_table(num_rows):
        table_name = f"test_push_{uuid.uuid4().hex[:12]}"
        tables.append(table_name)
        ids = [f"{table_name}-{i}" for i in range(num_rows)]
        # Postgres returns rows in insertion order here, unless asked to sort them
        rows = random.Random(0).sample(ids, num_rows)
        with conn.cursor() as cur:
            cur.execute(f"CREATE TABLE {table_name} (id TEXT PRIMARY KEY)")
            cur.executemany(
                f"INSERT INTO {table_name} VALUES (%s)", [(id_,) for id_ in rows]
            )
        conn.commit()
        return table_name, ids

    yield _make_table

    with conn.cursor() as cur:
        for table_name in tables:
            cur.execute(f"DROP TABLE {table_name}")
    conn.commit()
    conn.close()


def export_ids(push, data_dir, limit_query=""):
    with patch.object(push, "load_dataset"):
        push.download_db_as_csv(limit_query, data_dir)
    return [
        json.loads(line)["id"]
        for chunk_file in data_dir.glob("*.jsonl")
        for line in chunk_file.read_text().splitlines()
    ]


@pytest.mark.parametrize("debug", [True, False])
@pytest.mark.parametrize("limit_query", ["", "WHERE id != 'x'"])
def test_export_has_every_row_exactly_once(tmp_path, make_table, debug, limit_query):
    table_name, ids = make_table(25)
    push = make_push(tmp_path, table_name, "any", debug, chunk_size=10)
    assert sorted(export_ids(push, tmp_path / "out", limit_query)) == sorted(ids)


def test_export_respects_max_rows(tmp_path, make_table):
    table_name, ids = make_table(40)
    push = make_push(tmp_path, table_name, "any", chunk_size=10, max_rows=25)
    assert sorted(export_ids(push, tmp_path / "out")) == sorted(ids)[:25]


def test_empty_table_does_not_hide_the_next_ones(tmp_path, make_table):
    (empty, _), (table_name, ids) = make_table(0), make_table(5)
    push = make_push(tmp_path, [empty, table_name], "any")
    assert sorted(export_ids(push, tmp_path / "out")) == sorted(ids)


@pytest.mark.parametrize("debug", [True, False])
def test_failed_chunk_raises_and_is_not_cached(tmp_path, make_table, debug):
    table_name, _ = make_table(5)
    push = make_push(tmp_path, table_name, debug=debug)  # its columns do not exist
    with pytest.raises(psycopg2.Error):
        export_ids(push, tmp_path / "out")
    assert not list((tmp_path / "out").glob("*.jsonl"))
