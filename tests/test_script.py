# This file is part of rucio_register
#
# Developed for the LSST Data Management System.
# This product includes software developed by the LSST Project
# (https://www.lsst.org).
# See the COPYRIGHT file at the top-level directory of this distribution
# for details of code ownership.
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program.  If not, see <https://www.gnu.org/licenses/>.


import json
import logging
import os
import tempfile
import unittest
import uuid
from concurrent.futures import Future
from unittest.mock import MagicMock, patch

from click.testing import CliRunner

import lsst.utils.tests
from lsst.daf.butler import _exceptions
from lsst.rucio.register import script


class LimitDatasetTypesTestCase(unittest.TestCase):
    def test_limit_dataset_types(self):
        dataset_types = ["a", "b", "c", "d"]

        self.assertEqual(script._limit_dataset_types(dataset_types, None), dataset_types)
        self.assertEqual(script._limit_dataset_types(dataset_types, 2), ["a", "b"])
        self.assertEqual(script._limit_dataset_types(dataset_types, 0), [])


class SetLogLevelTestCase(unittest.TestCase):
    def test_set_log_level(self):
        # String input
        script._set_log_level("DEBUG")
        log = logging.getLogger()
        self.assertEqual(log.level, logging.DEBUG)
        self.assertTrue(len(log.handlers) > 0)

        # Dict input from daf_butler cli log_level_option
        script._set_log_level({None: "INFO"})
        self.assertEqual(log.level, logging.INFO)


class LimitTestCase(unittest.TestCase):
    @patch("lsst.rucio.register.script._get_rucio_interface", return_value=(MagicMock(), MagicMock()))
    @patch("lsst.rucio.register.script.QueryDatasets")
    def test_no_limit_by_default(self, mock_query, mock_get_ri):
        """All datasets are registered unless a limit is given."""
        mock_query.return_value.getDatasets.return_value = []
        options = ["--repo", "repo", "--rucio-dataset", "Dataset/a", "--collections", "run"]
        for command in (["data-products", "--dataset-type", "raw"], ["raws", "raw"]):
            for limit, expected in ([], 0), (["--limit", "5"], 5):
                with self.subTest(command=command[0], limit=limit):
                    result = CliRunner().invoke(script.main, [*command, *options, *limit])
                    self.assertEqual(result.exit_code, 0, msg=result.output)
                    self.assertEqual(mock_query.call_args.kwargs["limit"], expected)


class ChunksTestCase(unittest.TestCase):
    def test_chunks_materialized_list(self):
        dataset_refs = list(range(10))
        ref_chunks = list(script.chunks(dataset_refs, 3))
        self.assertEqual(ref_chunks, [[0, 1, 2], [3, 4, 5], [6, 7, 8], [9]])

    def test_chunks_exact_multiple(self):
        dataset_refs = list(range(9))
        ref_chunks = list(script.chunks(dataset_refs, 3))
        self.assertEqual(ref_chunks, [[0, 1, 2], [3, 4, 5], [6, 7, 8]])

    def test_chunks_empty(self):
        ref_chunks = list(script.chunks([], 3))
        self.assertEqual(ref_chunks, [])

    def test_chunks_chunk_size_larger_than_input(self):
        dataset_refs = [1, 2, 3]
        ref_chunks = list(script.chunks(dataset_refs, 10))
        self.assertEqual(ref_chunks, [[1, 2, 3]])


class DummyExecutor:
    last_instances = []

    def __init__(self, max_workers=None, mp_context=None, initializer=None, initargs=()):
        self.mp_context = mp_context
        self.initializer = initializer
        self.initargs = initargs
        DummyExecutor.last_instances.append(self)
        if initializer is not None:
            initializer(*initargs)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        pass

    def submit(self, fn, *args, **kwargs):
        fut = Future()
        try:
            res = fn(*args, **kwargs)
            fut.set_result(res)
        except Exception as e:
            fut.set_exception(e)
        return fut


class AutoRegisterTestCase(lsst.utils.tests.TestCase):
    def setUp(self):
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.out_dir = os.path.join(self.tmp_dir.name, "uuids")
        self.repo = "/tmp/test_repo"

    def tearDown(self):
        script._thread_local.__dict__.pop("butlers", None)
        self.tmp_dir.cleanup()

    @patch("lsst.rucio.register.script.ProcessPoolExecutor", DummyExecutor)
    @patch("lsst.rucio.register.script.Butler")
    def test_auto_register_dry_run_no_raw(self, mock_butler_class):
        mock_butler = MagicMock()
        mock_butler_class.return_value = mock_butler
        mock_butler.collections.query.return_value = ["HSC/runs/RC2/w_2023_32"]

        mock_info = MagicMock()
        mock_info.dataset_types = ["visitSummary", "deepCoadd"]
        mock_butler.collections.get_info.return_value = mock_info

        ref1 = MagicMock()
        ref1.id = "11111111-1111-1111-1111-111111111111"
        ref2 = MagicMock()
        ref2.id = "22222222-2222-2222-2222-222222222222"
        mock_butler.query_datasets.return_value = [ref1, ref2]

        runner = CliRunner()
        result = runner.invoke(
            script.main,
            [
                "auto-register",
                "--repo",
                self.repo,
                "--root-chain",
                "HSC/runs/*",
                "--start-date",
                "2023-01-01",
                "--cutoff-date",
                "2023-04-01",
                "--dry-run",
                "--out-dir",
                self.out_dir,
            ],
        )

        self.assertEqual(result.exit_code, 0, msg=result.output)

        sanitized_repo = self.repo.strip("/").replace("/", "_")
        expected_dir = os.path.join(self.out_dir, sanitized_repo, "auto_register")
        self.assertTrue(os.path.exists(expected_dir))

        files = os.listdir(expected_dir)
        self.assertGreater(len(files), 0)

        with open(os.path.join(expected_dir, files[0])) as f:
            content = f.read()

        self.assertIn("11111111-1111-1111-1111-111111111111", content)
        self.assertIn("22222222-2222-2222-2222-222222222222", content)

    @patch("lsst.rucio.register.script.ProcessPoolExecutor", DummyExecutor)
    @patch("lsst.rucio.register.script._get_rucio_interface")
    @patch("lsst.rucio.register.script.Butler")
    def test_auto_register_dry_run_with_raw(self, mock_butler_class, mock_get_ri):
        mock_butler = MagicMock()
        mock_butler_class.return_value = mock_butler
        mock_butler.collections.query.return_value = ["HSC/runs/RC2/w_2023_32"]

        mock_info = MagicMock()
        mock_info.dataset_types = ["raw", "visitSummary"]
        mock_butler.collections.get_info.return_value = mock_info

        mock_ri = MagicMock()
        mock_inner_butler = MagicMock()
        mock_get_ri.return_value = (mock_ri, mock_inner_butler)

        ref1 = MagicMock()
        ref1.id = "33333333-3333-3333-3333-333333333333"
        mock_butler.query_datasets.return_value = [ref1]

        runner = CliRunner()
        result = runner.invoke(
            script.main,
            [
                "auto-register",
                "--repo",
                self.repo,
                "--root-chain",
                "HSC/runs/*",
                "--start-date",
                "2023-01-01",
                "--cutoff-date",
                "2023-04-01",
                "--dry-run",
                "--out-dir",
                self.out_dir,
            ],
        )

        self.assertEqual(result.exit_code, 0, msg=result.output)
        sanitized_repo = self.repo.strip("/").replace("/", "_")
        expected_dir = os.path.join(self.out_dir, sanitized_repo, "auto_register")
        self.assertTrue(os.path.exists(expected_dir))
        files = os.listdir(expected_dir)
        self.assertGreater(len(files), 0)

    @patch("lsst.rucio.register.script.ProcessPoolExecutor", DummyExecutor)
    @patch("lsst.rucio.register.script._register", return_value=2)
    @patch("lsst.rucio.register.script.Butler")
    def test_auto_register_registration_mode(self, mock_butler_class, mock_register):
        mock_butler = MagicMock()
        mock_butler_class.return_value = mock_butler
        mock_butler.collections.query.return_value = ["HSC/runs/RC2/w_2023_32"]

        mock_info = MagicMock()
        mock_info.dataset_types = ["visitSummary"]
        mock_butler.collections.get_info.return_value = mock_info

        ref1 = MagicMock()
        ref1.id = "44444444-4444-4444-4444-444444444444"
        mock_butler.query_datasets.return_value = [ref1]

        runner = CliRunner()
        result = runner.invoke(
            script.main,
            [
                "auto-register",
                "--repo",
                self.repo,
                "--root-chain",
                "HSC/runs/*",
                "--start-date",
                "2023-01-01",
                "--cutoff-date",
                "2023-04-01",
                "--out-dir",
                self.out_dir,
            ],
        )

        self.assertEqual(result.exit_code, 0, msg=result.output)
        self.assertTrue(mock_register.called)

    @patch("lsst.rucio.register.script.ProcessPoolExecutor", DummyExecutor)
    @patch("lsst.rucio.register.script.Butler")
    def test_auto_register_empty_collections_and_exceptions(self, mock_butler_class):
        mock_butler = MagicMock()
        mock_butler_class.return_value = mock_butler

        # Empty collections
        mock_butler.collections.query.return_value = []
        runner = CliRunner()
        result = runner.invoke(
            script.main,
            [
                "auto-register",
                "--repo",
                self.repo,
                "--root-chain",
                "HSC/runs/*",
                "--start-date",
                "2023-01-01",
                "--cutoff-date",
                "2023-04-01",
                "--dry-run",
                "--out-dir",
                self.out_dir,
            ],
        )
        self.assertEqual(result.exit_code, 0, msg=result.output)

        # None info or empty dataset_types
        mock_butler.collections.query.return_value = ["HSC/runs/empty"]
        mock_butler.collections.get_info.return_value = None
        result = runner.invoke(
            script.main,
            [
                "auto-register",
                "--repo",
                self.repo,
                "--root-chain",
                "HSC/runs/*",
                "--start-date",
                "2023-01-01",
                "--cutoff-date",
                "2023-04-01",
                "--dry-run",
                "--out-dir",
                self.out_dir,
            ],
        )
        self.assertEqual(result.exit_code, 0, msg=result.output)

        # mock_info with dataset_types = None
        mock_info = MagicMock()
        mock_info.dataset_types = None
        mock_butler.collections.get_info.return_value = mock_info
        result = runner.invoke(
            script.main,
            [
                "auto-register",
                "--repo",
                self.repo,
                "--root-chain",
                "HSC/runs/*",
                "--start-date",
                "2023-01-01",
                "--cutoff-date",
                "2023-04-01",
                "--dry-run",
                "--out-dir",
                self.out_dir,
            ],
        )
        self.assertEqual(result.exit_code, 0, msg=result.output)

        # EmptyQueryResultError
        mock_info = MagicMock()
        mock_info.dataset_types = ["visitSummary"]
        mock_butler.collections.get_info.return_value = mock_info
        mock_butler.query_datasets.side_effect = _exceptions.EmptyQueryResultError(
            reasons=["No datasets found"]
        )
        result = runner.invoke(
            script.main,
            [
                "auto-register",
                "--repo",
                self.repo,
                "--root-chain",
                "HSC/runs/*",
                "--start-date",
                "2023-01-01",
                "--cutoff-date",
                "2023-04-01",
                "--dry-run",
                "--out-dir",
                self.out_dir,
            ],
        )
        self.assertEqual(result.exit_code, 0, msg=result.output)

        # Generic Exception
        mock_butler.query_datasets.side_effect = Exception("Query error")
        result = runner.invoke(
            script.main,
            [
                "auto-register",
                "--repo",
                self.repo,
                "--root-chain",
                "HSC/runs/*",
                "--start-date",
                "2023-01-01",
                "--cutoff-date",
                "2023-04-01",
                "--dry-run",
                "--out-dir",
                self.out_dir,
            ],
        )
        self.assertEqual(result.exit_code, 1, msg=result.output)
        self.assertIn("could not look for datasets in 1 Butler query(s)", result.output)

        # The summary of the collection cannot be read.
        mock_butler.query_datasets.side_effect = None
        mock_butler.collections.get_info.side_effect = Exception("Connection error")
        result = runner.invoke(
            script.main,
            [
                "auto-register",
                "--repo",
                self.repo,
                "--root-chain",
                "HSC/runs/*",
                "--start-date",
                "2023-01-01",
                "--cutoff-date",
                "2023-04-01",
                "--dry-run",
                "--out-dir",
                self.out_dir,
            ],
        )
        self.assertEqual(result.exit_code, 1, msg=result.output)

    @patch("lsst.rucio.register.script.ProcessPoolExecutor", DummyExecutor)
    @patch("lsst.rucio.register.script._get_rucio_interface")
    @patch("lsst.rucio.register.script.Butler")
    def test_auto_register_max_dataset_types(self, mock_butler_class, mock_get_ri):
        mock_butler = MagicMock()
        mock_butler_class.return_value = mock_butler
        mock_butler.collections.query.return_value = ["HSC/runs/RC2/w_2023_32"]

        mock_info = MagicMock()
        mock_info.dataset_types = ["typeA", "typeB", "typeC"]
        mock_butler.collections.get_info.return_value = mock_info

        mock_ri = MagicMock()
        mock_inner_butler = MagicMock()
        mock_get_ri.return_value = (mock_ri, mock_inner_butler)
        mock_butler.query_datasets.return_value = []

        runner = CliRunner()
        result = runner.invoke(
            script.main,
            [
                "auto-register",
                "--repo",
                self.repo,
                "--root-chain",
                "HSC/runs/*",
                "--start-date",
                "2023-01-01",
                "--cutoff-date",
                "2023-04-01",
                "--max-dataset-types",
                "1",
                "--dry-run",
                "--out-dir",
                self.out_dir,
            ],
        )

        self.assertEqual(result.exit_code, 0, msg=result.output)
        called_dataset_types = [
            call.kwargs.get("dataset_type") for call in mock_butler.query_datasets.call_args_list
        ]
        self.assertIn("typeA", called_dataset_types)
        self.assertNotIn("typeB", called_dataset_types)
        self.assertNotIn("typeC", called_dataset_types)

    @patch("lsst.rucio.register.script.ProcessPoolExecutor", DummyExecutor)
    @patch("lsst.rucio.register.script.Butler")
    def test_auto_register_direct_call(self, mock_butler_class):
        mock_butler = MagicMock()
        mock_butler_class.return_value = mock_butler
        mock_butler.collections.query.return_value = []

        script.auto_register.callback(
            repo=self.repo,
            root_chain="HSC/runs/*",
            start_date="2023-01-01",
            cutoff_date="2023-04-01",
            df_name="USDF",
            max_did_per_dataset=50000,
            dry_run=True,
            out_dir=self.out_dir,
            log_level={},
        )
        mock_butler.collections.query.assert_called_once()

    @patch("lsst.rucio.register.script.ProcessPoolExecutor", DummyExecutor)
    @patch("lsst.rucio.register.script._get_rucio_interface")
    @patch("lsst.rucio.register.script.Butler")
    def test_auto_register_with_transfer_list_file(self, mock_butler_class, mock_get_ri):
        yaml_content = """
        stage1:
          step1a:
            - typeA
            - typeC
        """
        temp_yaml_path = os.path.join(self.tmp_dir.name, "test_transfer_list.yaml")
        with open(temp_yaml_path, "w") as f:
            f.write(yaml_content)

        mock_butler = MagicMock()
        mock_butler_class.return_value = mock_butler
        mock_butler.collections.query.return_value = ["HSC/runs/RC2/w_2023_32"]

        mock_info = MagicMock()
        mock_info.dataset_types = ["raw", "typeA", "typeB", "typeC"]
        mock_butler.collections.get_info.return_value = mock_info

        mock_ri = MagicMock()
        mock_inner_butler = MagicMock()
        mock_get_ri.return_value = (mock_ri, mock_inner_butler)
        mock_butler.query_datasets.return_value = []

        runner = CliRunner()
        result = runner.invoke(
            script.main,
            [
                "auto-register",
                "--repo",
                self.repo,
                "--root-chain",
                "HSC/runs/*",
                "--start-date",
                "2023-01-01",
                "--cutoff-date",
                "2023-04-01",
                "--transfer-list",
                temp_yaml_path,
                "--dry-run",
                "--out-dir",
                self.out_dir,
            ],
        )

        self.assertEqual(result.exit_code, 0, msg=result.output)
        called_dataset_types = [
            call.kwargs.get("dataset_type") for call in mock_butler.query_datasets.call_args_list
        ]
        self.assertIn("typeA", called_dataset_types)
        self.assertIn("typeC", called_dataset_types)
        self.assertNotIn("typeB", called_dataset_types)
        self.assertNotIn("raw", called_dataset_types)

    @patch("lsst.rucio.register.script.ProcessPoolExecutor", DummyExecutor)
    @patch("lsst.rucio.register.script.urllib.request.urlopen")
    @patch("lsst.rucio.register.script._get_rucio_interface")
    @patch("lsst.rucio.register.script.Butler")
    def test_auto_register_with_transfer_list_url(self, mock_butler_class, mock_get_ri, mock_urlopen):
        mock_response = MagicMock()
        mock_response.read.return_value = b"""
        stage1:
          step1b:
            - typeB
        """
        mock_urlopen.return_value.__enter__.return_value = mock_response

        mock_butler = MagicMock()
        mock_butler_class.return_value = mock_butler
        mock_butler.collections.query.return_value = ["HSC/runs/RC2/w_2023_32"]

        mock_info = MagicMock()
        mock_info.dataset_types = ["typeA", "typeB", "typeC"]
        mock_butler.collections.get_info.return_value = mock_info

        mock_ri = MagicMock()
        mock_inner_butler = MagicMock()
        mock_get_ri.return_value = (mock_ri, mock_inner_butler)

        refA = MagicMock()
        refA.id = "11111111-1111-1111-1111-111111111111"
        refA.dataset_type.name = "typeA"
        refB = MagicMock()
        refB.id = "22222222-2222-2222-2222-222222222222"
        refB.dataset_type.name = "typeB"
        refC = MagicMock()
        refC.id = "33333333-3333-3333-3333-333333333333"
        refC.dataset_type.name = "typeC"

        mock_butler.query_datasets.side_effect = lambda **kw: [
            r for r in (refA, refB, refC) if r.dataset_type.name == kw.get("dataset_type")
        ]

        runner = CliRunner()
        result = runner.invoke(
            script.main,
            [
                "auto-register",
                "--repo",
                self.repo,
                "--root-chain",
                "HSC/runs/*",
                "--start-date",
                "2023-01-01",
                "--cutoff-date",
                "2023-04-01",
                "--transfer-list",
                "https://raw.githubusercontent.com/test/cm_transfer_list.yaml",
                "--dry-run",
                "--out-dir",
                self.out_dir,
            ],
        )

        self.assertEqual(result.exit_code, 0, msg=result.output)
        sanitized_repo = self.repo.strip("/").replace("/", "_")
        expected_dir = os.path.join(self.out_dir, sanitized_repo, "auto_register")
        self.assertTrue(os.path.exists(expected_dir))
        files = os.listdir(expected_dir)
        self.assertGreater(len(files), 0)

        with open(os.path.join(expected_dir, files[0])) as f:
            content = f.read()

        self.assertIn("22222222-2222-2222-2222-222222222222", content)
        self.assertNotIn("11111111-1111-1111-1111-111111111111", content)
        self.assertNotIn("33333333-3333-3333-3333-333333333333", content)

    @patch("lsst.rucio.register.script.ProcessPoolExecutor", DummyExecutor)
    @patch("lsst.rucio.register.script._get_rucio_interface")
    @patch("lsst.rucio.register.script.Butler")
    def test_auto_register_with_dataset_name_prefix(self, mock_butler_class, mock_get_ri):
        mock_butler = MagicMock()
        mock_butler_class.return_value = mock_butler
        mock_butler.collections.query.return_value = ["HSC/runs/RC2/w_2023_32"]

        mock_info = MagicMock()
        mock_info.dataset_types = ["typeA"]
        mock_butler.collections.get_info.return_value = mock_info

        mock_ri = MagicMock()
        mock_inner_butler = MagicMock()
        mock_get_ri.return_value = (mock_ri, mock_inner_butler)

        refA = MagicMock()
        refA.id = "11111111-1111-1111-1111-111111111111"
        refA.dataset_type.name = "typeA"

        mock_butler.query_datasets.return_value = [refA]

        runner = CliRunner()
        result = runner.invoke(
            script.main,
            [
                "auto-register",
                "--repo",
                self.repo,
                "--root-chain",
                "HSC/runs/*",
                "--start-date",
                "2023-01-01",
                "--cutoff-date",
                "2023-04-01",
                "--dataset-name-prefix",
                "Dataset/HSC/runs/RC2/w_2026_23/DM-55175/LANCS/outputs",
                "--dry-run",
                "--out-dir",
                self.out_dir,
            ],
        )

        self.assertEqual(result.exit_code, 0, msg=result.output)
        sanitized_repo = self.repo.strip("/").replace("/", "_")
        expected_dir = os.path.join(self.out_dir, sanitized_repo, "auto_register")
        self.assertTrue(os.path.exists(expected_dir))
        files = os.listdir(expected_dir)
        self.assertTrue(
            any("Dataset-HSC-runs-RC2-w_2026_23-DM-55175-LANCS-outputs-typeA-USDF" in f for f in files)
        )

    @patch("lsst.rucio.register.script.ProcessPoolExecutor", DummyExecutor)
    @patch("lsst.rucio.register.script._process_auto_register_batch")
    @patch("lsst.rucio.register.script.Butler")
    def test_auto_register_with_clear_is_new(self, mock_butler_class, mock_process_batch):
        mock_butler = MagicMock()
        mock_butler_class.return_value = mock_butler
        mock_process_batch.return_value = {"registered": 1, "failed": 0}

        mock_butler.collections.query.return_value = ["HSC/runs/RC2/w_2023_32"]
        mock_info = MagicMock()
        mock_info.dataset_types = ["typeA"]
        mock_butler.collections.get_info.return_value = mock_info

        refA = MagicMock()
        refA.id = "11111111-1111-1111-1111-111111111111"
        refA.dataset_type.name = "typeA"
        mock_butler.query_datasets.return_value = [refA]

        runner = CliRunner()
        result = runner.invoke(
            script.main,
            [
                "auto-register",
                "--repo",
                self.repo,
                "--root-chain",
                "HSC/runs/*",
                "--start-date",
                "2023-01-01",
                "--cutoff-date",
                "2023-04-01",
                "--clear-is-new",
            ],
        )

        self.assertEqual(result.exit_code, 0, msg=result.output)
        self.assertTrue(mock_process_batch.called)
        _, kwargs = mock_process_batch.call_args
        self.assertTrue(kwargs.get("clear_is_new"))

    @patch("lsst.rucio.register.script.ProcessPoolExecutor", DummyExecutor)
    @patch("lsst.rucio.register.script.Butler")
    def test_auto_register_mid_quarter_dates(self, mock_butler_class):
        mock_butler = MagicMock()
        mock_butler_class.return_value = mock_butler
        mock_butler.collections.query.return_value = ["HSC/runs/RC2/w_2023_32"]

        mock_info = MagicMock()
        mock_info.dataset_types = ["typeA"]
        mock_butler.collections.get_info.return_value = mock_info
        mock_butler.query_datasets.return_value = []

        runner = CliRunner()
        result = runner.invoke(
            script.main,
            [
                "auto-register",
                "--repo",
                self.repo,
                "--root-chain",
                "HSC/runs/*",
                "--start-date",
                "2026-05-15",
                "--cutoff-date",
                "2026-08-15",
                "--dry-run",
                "--out-dir",
                self.out_dir,
            ],
        )

        self.assertEqual(result.exit_code, 0, msg=result.output)
        where_clauses = [call.kwargs.get("where") for call in mock_butler.query_datasets.call_args_list]
        self.assertEqual(
            where_clauses,
            [
                "ingest_date >= T'2026-05-15T00:00:00' AND ingest_date < T'2026-07-01T00:00:00'",
                "ingest_date >= T'2026-07-01T00:00:00' AND ingest_date < T'2026-08-15T00:00:00'",
            ],
        )

    @patch("lsst.rucio.register.script.ProcessPoolExecutor", DummyExecutor)
    @patch("lsst.rucio.register.script._process_auto_register_batch")
    @patch("lsst.rucio.register.script.Butler")
    def test_auto_register_passes_backoff_parameters(self, mock_butler_class, mock_process_batch):
        mock_butler = MagicMock()
        mock_butler_class.return_value = mock_butler
        mock_process_batch.return_value = {"registered": 1, "failed": 0}

        mock_butler.collections.query.return_value = ["HSC/runs/RC2/w_2023_32"]
        mock_info = MagicMock()
        mock_info.dataset_types = ["typeA"]
        mock_butler.collections.get_info.return_value = mock_info

        refA = MagicMock()
        refA.id = "11111111-1111-1111-1111-111111111111"
        refA.dataset_type.name = "typeA"
        mock_butler.query_datasets.return_value = [refA]

        runner = CliRunner()
        result = runner.invoke(
            script.main,
            [
                "auto-register",
                "--repo",
                self.repo,
                "--root-chain",
                "HSC/runs/*",
                "--start-date",
                "2023-01-01",
                "--cutoff-date",
                "2023-04-01",
                "--backoff-factor",
                "2.5",
                "--backoff-max-value",
                "45",
                "--backoff-max-tries",
                "12",
            ],
        )

        self.assertEqual(result.exit_code, 0, msg=result.output)
        self.assertTrue(mock_process_batch.called)
        _, kwargs = mock_process_batch.call_args
        self.assertEqual(kwargs.get("backoff_factor"), 2.5)
        self.assertEqual(kwargs.get("backoff_max_value"), 45)
        self.assertEqual(kwargs.get("max_retries"), 12)

    @patch("lsst.rucio.register.script._get_rucio_interface")
    def test_dataset_list_with_json_uuidlist(self, mock_get_ri):
        mock_ri = MagicMock()
        mock_butler = MagicMock()
        mock_get_ri.return_value = (mock_ri, mock_butler)

        json_file = os.path.join(self.tmp_dir.name, "auto-register-failures.json")
        with open(json_file, "w") as f:
            json.dump(["019ee079-b7e4-700d-a0bf-03412ae4fe0a"], f)

        mock_ref = MagicMock()
        mock_ref.id = "019ee079-b7e4-700d-a0bf-03412ae4fe0a"
        mock_butler.get_many_datasets.return_value = [mock_ref]

        runner = CliRunner()
        result = runner.invoke(
            script.main,
            [
                "dataset-list",
                "--repo",
                self.repo,
                "--rucio-dataset",
                "Dataset/Test/Failed",
                "--uuidlist",
                json_file,
            ],
        )

        self.assertEqual(result.exit_code, 0, msg=result.output)
        mock_butler.get_many_datasets.assert_called_once_with(["019ee079-b7e4-700d-a0bf-03412ae4fe0a"])

    @patch("lsst.rucio.register.script._get_rucio_interface")
    def test_dataset_list_missing_uuid(self, mock_get_ri):
        """The command fails if a UUID in the list is not in the repository."""
        mock_ri = MagicMock()
        mock_ri.register_as_replicas.return_value = 1
        mock_butler = MagicMock()
        mock_get_ri.return_value = (mock_ri, mock_butler)
        ids = ["019ee079-b7e4-700d-a0bf-03412ae4fe0a", "019ee079-b7e4-700d-a0bf-03412ae4fe0b"]
        uuid_file = os.path.join(self.tmp_dir.name, "uuids.txt")
        with open(uuid_file, "w") as f:
            f.write("# Dataset/a 2\n" + "\n".join(ids) + "\n")
        ref = MagicMock()
        ref.id = uuid.UUID(ids[0])
        mock_butler.get_many_datasets.return_value = [ref]

        arguments = ["dataset-list", "--repo", self.repo, "--uuidlist", uuid_file]
        result = CliRunner().invoke(script.main, arguments)

        self.assertEqual(result.exit_code, 1, msg=result.output)
        self.assertIn("1 of 2 dataset(s)", result.output)
        # The dataset that exists is registered nevertheless.
        mock_ri.register_as_replicas.assert_called_once_with("Dataset/a", [ref])

    @patch("lsst.rucio.register.script.RucioInterface")
    @patch("lsst.rucio.register.script.Butler")
    @patch("lsst.rucio.register.script.RucioRegisterConfig")
    def test_get_rucio_interface_timeout(self, mock_config_class, mock_butler_class, mock_ri_class):
        script._rucio_interface_cache.clear()
        mock_ri_class.DEFAULT_BACKOFF_FACTOR = 5.0
        mock_ri_class.DEFAULT_BACKOFF_MAX_VALUE = 30
        mock_ri_class.DEFAULT_RETRIES = 8
        mock_ri_class.DEFAULT_TIMEOUT = 300.0

        mock_config = MagicMock()
        mock_config.rucio_rse = "RSE"
        mock_config.scope = "test"
        mock_config.rse_root = "/tmp"
        mock_config.dtn_url = "root://localhost"
        mock_config_class.return_value = mock_config

        script._get_rucio_interface(self.repo, "dummy.yaml", "DATA_PRODUCT", kwargs={"timeout": 450.0})
        self.assertEqual(mock_ri_class.call_args.kwargs.get("timeout"), 450.0)
        script._rucio_interface_cache.clear()

    @patch("lsst.rucio.register.script.RucioInterface")
    @patch("lsst.rucio.register.script.Butler")
    @patch("lsst.rucio.register.script.RucioRegisterConfig")
    def test_get_rucio_interface_cache_isolated_by_pid(
        self, mock_config_class, mock_butler_class, mock_ri_class
    ):
        script._rucio_interface_cache.clear()
        mock_config = MagicMock()
        mock_config.rucio_rse = "RSE"
        mock_config.scope = "test"
        mock_config.rse_root = "/tmp"
        mock_config.dtn_url = "root://localhost"
        mock_config_class.return_value = mock_config

        mock_butler_class.side_effect = lambda repo: MagicMock(name=f"Butler-{repo}")
        mock_ri_class.side_effect = lambda **kw: MagicMock(name="RucioInterface")

        with patch("os.getpid", return_value=1000):
            ri1, b1 = script._get_rucio_interface(self.repo, "dummy.yaml", "DATA_PRODUCT")
            ri1_again, b1_again = script._get_rucio_interface(self.repo, "dummy.yaml", "DATA_PRODUCT")
            self.assertIs(ri1, ri1_again)
            self.assertIs(b1, b1_again)

        with patch("os.getpid", return_value=1001):
            ri2, b2 = script._get_rucio_interface(self.repo, "dummy.yaml", "DATA_PRODUCT")
            self.assertIsNot(ri1, ri2)
            self.assertIsNot(b1, b2)

        script._rucio_interface_cache.clear()

    @patch("lsst.rucio.register.script.ProcessPoolExecutor", DummyExecutor)
    @patch("lsst.rucio.register.script.Butler")
    def test_process_pool_executor_sets_log_level_initializer(self, mock_butler_class):
        DummyExecutor.last_instances.clear()
        mock_butler = MagicMock()
        mock_butler_class.return_value = mock_butler
        mock_butler.collections.query.return_value = ["HSC/runs/RC2/w_2023_32"]

        mock_info = MagicMock()
        mock_info.dataset_types = ["typeA"]
        mock_butler.collections.get_info.return_value = mock_info
        mock_butler.query_datasets.return_value = []

        runner = CliRunner()
        result = runner.invoke(
            script.main,
            [
                "auto-register",
                "--repo",
                self.repo,
                "--root-chain",
                "HSC/runs/*",
                "--start-date",
                "2023-01-01",
                "--cutoff-date",
                "2023-04-01",
                "--log-level",
                "DEBUG",
                "--dry-run",
                "--out-dir",
                self.out_dir,
            ],
        )

        self.assertEqual(result.exit_code, 0, msg=result.output)
        self.assertGreater(len(DummyExecutor.last_instances), 0)
        for inst in DummyExecutor.last_instances:
            self.assertIs(inst.initializer, script._init_worker)
            self.assertEqual(inst.initargs, ({None: "DEBUG"}, self.repo))
        self.assertIn(self.repo, script._thread_local.butlers)
        self.assertIs(script._thread_local.butlers[self.repo], mock_butler)

    def test_partition_quarter_datasets_amalgamation_and_splitting(self):
        query_results = [
            ("highVol", [f"hv_{i}" for i in range(12)]),
            ("lowA", ["a1", "a2", "a3"]),
            ("lowB", ["b1", "b2", "b3", "b4"]),
            ("lowC", ["c1", "c2", "c3"]),
            ("lowD", ["d1", "d2", "d3", "d4"]),
            ("lowE", ["e1", "e2"]),
        ]
        # max_did_per_dataset=10, low_volume_threshold=5:
        # - highVol (12 items > 5): split into 2 datasets of size 10 and 2
        # - lowA (3) + lowB (4) + lowC (3) = 10 <= 10 -> combined3-00000001
        # - lowD (4) + lowE (2) = 6 <= 10 -> combined2-00000002
        batches = script._partition_quarter_datasets(
            query_results=query_results,
            prefix="Dataset/HSC/runs/RC2",
            df_name="USDF",
            year_val="2023",
            q_num=1,
            max_did_per_dataset=10,
            low_volume_threshold=5,
        )
        self.assertEqual(
            batches,
            [
                ("Dataset/HSC/runs/RC2-highVol-USDF-2023Q1-00000001", [f"hv_{i}" for i in range(10)]),
                ("Dataset/HSC/runs/RC2-highVol-USDF-2023Q1-00000002", ["hv_10", "hv_11"]),
                (
                    "Dataset/HSC/runs/RC2-combined3-USDF-2023Q1-00000001",
                    ["a1", "a2", "a3", "b1", "b2", "b3", "b4", "c1", "c2", "c3"],
                ),
                (
                    "Dataset/HSC/runs/RC2-combined2-USDF-2023Q1-00000002",
                    ["d1", "d2", "d3", "d4", "e1", "e2"],
                ),
            ],
        )

    def test_partition_quarter_datasets_single_low_volume_uses_original_name(self):
        query_results = [
            ("lowA", ["a1", "a2", "a3", "a4"]),
            ("lowB", ["b1", "b2", "b3", "b4"]),
            ("lowC", ["c1", "c2", "c3"]),
        ]
        # max_did_per_dataset=10, low_volume_threshold=5:
        # - lowA (4) + lowB (4) = 8 <= 10 -> combined2-00000001
        # - lowC (3) alone in final bin -> lowC-00000001
        batches = script._partition_quarter_datasets(
            query_results=query_results,
            prefix="Dataset/HSC/runs/RC2",
            df_name="USDF",
            year_val="2023",
            q_num=2,
            max_did_per_dataset=10,
            low_volume_threshold=5,
        )
        self.assertEqual(
            batches,
            [
                (
                    "Dataset/HSC/runs/RC2-combined2-USDF-2023Q2-00000001",
                    ["a1", "a2", "a3", "a4", "b1", "b2", "b3", "b4"],
                ),
                ("Dataset/HSC/runs/RC2-lowC-USDF-2023Q2-00000001", ["c1", "c2", "c3"]),
            ],
        )

    @patch("lsst.rucio.register.script.ProcessPoolExecutor", DummyExecutor)
    @patch("lsst.rucio.register.script.Butler")
    def test_auto_register_amalgamates_low_volume_dataset_types(self, mock_butler_class):
        mock_butler = MagicMock()
        mock_butler_class.return_value = mock_butler
        mock_butler.collections.query.return_value = ["HSC/runs/RC2/w_2023_32"]

        mock_info = MagicMock()
        mock_info.dataset_types = ["type1", "type2", "type3", "type4", "type5", "highType"]
        mock_butler.collections.get_info.return_value = mock_info

        def make_refs(prefix, count):
            refs = []
            for i in range(count):
                r = MagicMock()
                r.id = f"{prefix}-{i:04d}"
                refs.append(r)
            return refs

        refs_by_type = {
            "type1": make_refs("t1", 2),
            "type2": make_refs("t2", 2),
            "type3": make_refs("t3", 2),
            "type4": make_refs("t4", 2),
            "type5": make_refs("t5", 2),
            "highType": make_refs("ht", 12),
        }
        mock_butler.query_datasets.side_effect = lambda **kw: refs_by_type[kw["dataset_type"]]

        runner = CliRunner()
        result = runner.invoke(
            script.main,
            [
                "auto-register",
                "--repo",
                self.repo,
                "--root-chain",
                "HSC/runs/*",
                "--start-date",
                "2023-01-01",
                "--cutoff-date",
                "2023-04-01",
                "--low-volume-threshold",
                "5",
                "--max-did-per-dataset",
                "10",
                "--dry-run",
                "--out-dir",
                self.out_dir,
            ],
        )

        self.assertEqual(result.exit_code, 0, msg=result.output)

        sanitized_repo = self.repo.strip("/").replace("/", "_")
        expected_dir = os.path.join(self.out_dir, sanitized_repo, "auto_register")
        files = sorted(os.listdir(expected_dir))
        self.assertEqual(
            files,
            [
                "Dataset-HSC-runs-RC2-w_2023_32-combined5-USDF-2023Q1-00000001.txt",
                "Dataset-HSC-runs-RC2-w_2023_32-highType-USDF-2023Q1-00000001.txt",
                "Dataset-HSC-runs-RC2-w_2023_32-highType-USDF-2023Q1-00000002.txt",
            ],
        )

        with open(os.path.join(expected_dir, files[0])) as f:
            combined_lines = f.read().splitlines()
        self.assertEqual(
            combined_lines[0],
            "# Dataset/HSC/runs/RC2/w_2023_32-combined5-USDF-2023Q1-00000001 10",
        )
        self.assertEqual(len(combined_lines) - 1, 10)

    @patch("lsst.rucio.register.script.ProcessPoolExecutor", DummyExecutor)
    @patch("lsst.rucio.register.script._process_auto_register_batch")
    @patch("lsst.rucio.register.script.Butler")
    def test_auto_register_batch_worker_failure_exits_nonzero(self, mock_butler_class, mock_process_batch):
        mock_butler = MagicMock()
        mock_butler_class.return_value = mock_butler
        mock_process_batch.side_effect = RuntimeError("Worker process crashed")

        mock_butler.collections.query.return_value = ["HSC/runs/RC2/w_2023_32"]
        mock_info = MagicMock()
        mock_info.dataset_types = ["typeA"]
        mock_butler.collections.get_info.return_value = mock_info

        refA = MagicMock()
        refA.id = "11111111-1111-1111-1111-111111111111"
        refA.dataset_type.name = "typeA"
        mock_butler.query_datasets.return_value = [refA]

        runner = CliRunner()
        result = runner.invoke(
            script.main,
            [
                "auto-register",
                "--repo",
                self.repo,
                "--root-chain",
                "HSC/runs/*",
                "--start-date",
                "2023-01-01",
                "--cutoff-date",
                "2023-04-01",
            ],
        )

        self.assertNotEqual(result.exit_code, 0)
        self.assertIn("Auto-register failed to register 1 dataset(s).", result.output)

    def test_resolve_dataset_prefix_multi_collection(self):
        # Single collection uses dataset_name_prefix verbatim
        self.assertEqual(
            script._resolve_dataset_prefix(
                "Dataset/custom/prefix",
                "LSSTCam/runs/DRP/w_2026_41/DM-56517/20261009T202623Z",
                "LSSTCam/runs/DRP/w_2026_41/DM-56517/*",
                num_matched_collections=1,
            ),
            "Dataset/custom/prefix",
        )
        # Multiple collections append the RUN suffix relative to root_chain
        self.assertEqual(
            script._resolve_dataset_prefix(
                "Dataset/custom/prefix",
                "LSSTCam/runs/DRP/w_2026_41/DM-56517/20261009T202623Z",
                "LSSTCam/runs/DRP/w_2026_41/DM-56517/*",
                num_matched_collections=2,
            ),
            "Dataset/custom/prefix/20261009T202623Z",
        )
        # No dataset_name_prefix falls back to Dataset/{collection}
        self.assertEqual(
            script._resolve_dataset_prefix(
                None,
                "LSSTCam/runs/DRP/w_2026_41/DM-56517/20261009T202623Z",
                "LSSTCam/runs/DRP/w_2026_41/DM-56517/*",
                num_matched_collections=2,
            ),
            "Dataset/LSSTCam/runs/DRP/w_2026_41/DM-56517/20261009T202623Z",
        )

    def test_set_log_level_suppresses_urllib3_redirects_at_info(self):
        script._set_log_level("INFO")
        self.assertEqual(logging.getLogger("urllib3.poolmanager").level, logging.WARNING)
        script._set_log_level("DEBUG")
        self.assertEqual(logging.getLogger("urllib3.poolmanager").level, logging.NOTSET)


class MemoryTester(lsst.utils.tests.MemoryTestCase):
    pass


def setup_module(module):
    lsst.utils.tests.init()
