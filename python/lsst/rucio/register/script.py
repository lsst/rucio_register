# This file is part of rucio_register
#
# Developed for the LSST Data Management System.
# This product includes software developed by the LSST Project
# (http://www.lsst.org).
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
# along with this program.  If not, see <http://www.gnu.org/licenses/>.


import datetime
import itertools
import json
import logging
import multiprocessing
import os
import sys
import threading
import time
import urllib.request
import uuid
from concurrent.futures import ProcessPoolExecutor, as_completed
from typing import Any

import click
import yaml

from lsst.daf.butler import Butler, CollectionType, _exceptions
from lsst.daf.butler.cli.opt import log_level_option, options_file_option, query_datasets_options
from lsst.daf.butler.script.queryDatasets import QueryDatasets
from lsst.resources import ResourcePath
from lsst.rucio.register.data_type import DataType
from lsst.rucio.register.rucio_interface import RucioInterface
from lsst.rucio.register.rucio_register_config import RucioRegisterConfig

_thread_local = threading.local()

logger = logging.getLogger(__name__)
_FORMAT = (
    "%(levelname) -10s %(asctime)s.%(msecs)03dZ %(name) -30s %(funcName) -35s %(lineno) -5d: %(message)s"
)

RUCIO_REGISTER_CONFIG = "RUCIO_REGISTER_CONFIG"
_MSG = "environment variable not set, and no configuration was specified on the command line"


def register_options(func):
    """Decorator for CLI options that are common across commands."""
    func = click.option(
        "--backoff-max-tries",
        "--max-retries",
        "max_retries",
        required=False,
        type=int,
        default=RucioInterface.DEFAULT_RETRIES,
        show_default=True,
        help="maximum number of times to retry failed registration",
    )(func)
    func = click.option(
        "--backoff-max-value",
        required=False,
        type=int,
        default=RucioInterface.DEFAULT_BACKOFF_MAX_VALUE,
        show_default=True,
        help="maximum backoff value in seconds",
    )(func)
    func = click.option(
        "--backoff-factor",
        required=False,
        type=float,
        default=RucioInterface.DEFAULT_BACKOFF_FACTOR,
        show_default=True,
        help="multiplicative factor to backoff by",
    )(func)
    func = click.option(
        "--timeout",
        required=False,
        type=float,
        default=RucioInterface.DEFAULT_TIMEOUT,
        show_default=True,
        help=(
            "HTTP request timeout in seconds for Rucio client operations "
            "(ReplicaClient and DIDClient bulk replica registration and dataset attachment)"
        ),
    )(func)
    func = click.option(
        "--chunk-size",
        required=False,
        type=int,
        default=500,
        help="number of replica requests to make at once",
    )(func)
    func = click.option(
        "--rucio-register-config", required=False, type=str, help="registration configuration file"
    )(func)
    func = click.option(
        "--rucio-dataset", required=False, type=str, help="rucio dataset to register files to"
    )(func)
    return func


def chunks(refs, chunk_size):
    it = iter(refs)
    while True:
        chunk = list(itertools.islice(it, chunk_size))
        if not chunk:
            return
        yield chunk


_rucio_interface_cache = {}


def _get_rucio_interface(
    repo,
    rucio_register_config,
    rubin_butler_type,
    clear_is_new=False,
    retries=RucioInterface.DEFAULT_RETRIES,
    kwargs=None,
):
    if kwargs:
        backoff_factor = kwargs.get("backoff_factor", RucioInterface.DEFAULT_BACKOFF_FACTOR)
        backoff_max_value = kwargs.get("backoff_max_value", RucioInterface.DEFAULT_BACKOFF_MAX_VALUE)
        backoff_max_tries = kwargs.get("backoff_max_tries", kwargs.get("max_retries", retries))
        timeout = kwargs.get("timeout", RucioInterface.DEFAULT_TIMEOUT)
        if backoff_max_tries is not None:
            retries = backoff_max_tries
    else:
        backoff_factor = RucioInterface.DEFAULT_BACKOFF_FACTOR
        backoff_max_value = RucioInterface.DEFAULT_BACKOFF_MAX_VALUE
        backoff_max_tries = retries
        timeout = RucioInterface.DEFAULT_TIMEOUT

    config_file = os.environ.get(RUCIO_REGISTER_CONFIG, rucio_register_config)
    cache_key = (
        os.getpid(),
        repo,
        config_file,
        rubin_butler_type,
        clear_is_new,
        retries,
        backoff_factor,
        backoff_max_value,
        timeout,
    )
    if cache_key in _rucio_interface_cache:
        logger.debug("Reusing cached RucioInterface/Butler for key: %s", cache_key)
        return _rucio_interface_cache[cache_key]

    if config_file is None:
        raise RuntimeError(f"{RUCIO_REGISTER_CONFIG} {_MSG}")

    config = RucioRegisterConfig(config_file)

    rucio_rse = config.rucio_rse
    scope = config.scope
    rse_root = config.rse_root
    dtn_url = config.dtn_url

    butler = None
    if repo:
        if hasattr(_thread_local, "butlers") and repo in _thread_local.butlers:
            butler = _thread_local.butlers[repo]
        else:
            butler = Butler(repo)

    # create RucioInterface object used to register replicas into datasets
    ri = RucioInterface(
        butler=butler,
        rucio_rse=rucio_rse,
        scope=scope,
        rse_root=rse_root,
        dtn_url=dtn_url,
        rubin_butler_type=rubin_butler_type,
        clear_is_new=clear_is_new,
        retries=retries,
        timeout=timeout,
    )
    ri.set_backoff(factor=backoff_factor, max_value=backoff_max_value, max_tries=retries)

    _rucio_interface_cache[cache_key] = (ri, butler)
    return ri, butler


def worker_register_replicas(
    repo, rucio_config, butler_type, rucio_dataset, refs_list, retries, clear_is_new=False, kwargs=None
):
    ri, _ = _get_rucio_interface(
        repo, rucio_config, butler_type, clear_is_new=clear_is_new, retries=retries, kwargs=kwargs
    )
    return ri.register_as_replicas(rucio_dataset, refs_list)


def worker_register_zips(
    repo, rucio_config, butler_type, rucio_dataset, zip_files, retries, clear_is_new=False, kwargs=None
):
    ri, _ = _get_rucio_interface(
        repo, rucio_config, butler_type, clear_is_new=clear_is_new, retries=retries, kwargs=kwargs
    )
    return ri.register_zips(rucio_dataset, zip_files)


def worker_register_dims(
    repo, rucio_config, butler_type, rucio_dataset, dim_files, retries, clear_is_new=False, kwargs=None
):
    ri, _ = _get_rucio_interface(
        repo, rucio_config, butler_type, clear_is_new=clear_is_new, retries=retries, kwargs=kwargs
    )
    return ri.register_dims(rucio_dataset, dim_files)


def _register(
    repo,
    rucio_register_config,
    rubin_butler_type,
    dataset_refs,
    chunk_size,
    rucio_dataset,
    max_workers=1,
    retries=RucioInterface.DEFAULT_RETRIES,
    stats=None,
    clear_is_new=False,
    kwargs=None,
):
    failed_uuids = []
    registered_count = 0

    total_refs = None
    try:
        total_refs = len(dataset_refs)
    except TypeError:
        pass

    if total_refs is not None:
        logger.info(
            f"Starting registration of {total_refs} datasets to {rucio_dataset} "
            f"(chunk_size={chunk_size}, max_workers={max_workers})"
        )
    else:
        logger.info(
            f"Starting registration of datasets to {rucio_dataset} "
            f"(chunk_size={chunk_size}, max_workers={max_workers})"
        )

    ref_chunks = list(chunks(dataset_refs, chunk_size))
    total_chunks = len(ref_chunks)

    if max_workers > 1 and total_chunks > 1:
        mp_context = multiprocessing.get_context("spawn")
        log_level = kwargs.get("log_level", None) if kwargs else None
        with ProcessPoolExecutor(
            max_workers=max_workers,
            mp_context=mp_context,
            initializer=_init_worker,
            initargs=(log_level, repo),
        ) as executor:
            future_to_chunk = {
                executor.submit(
                    worker_register_replicas,
                    repo,
                    rucio_register_config,
                    rubin_butler_type,
                    rucio_dataset,
                    refs,
                    retries,
                    clear_is_new,
                    kwargs,
                ): (i, refs)
                for i, refs in enumerate(ref_chunks, 1)
            }

            for future in as_completed(future_to_chunk):
                chunk_idx, refs = future_to_chunk[future]
                try:
                    count = future.result()
                    registered_count += count
                    logger.info(f"Chunk {chunk_idx}/{total_chunks} completed: {count} datasets registered")
                except Exception as e:
                    logger.error(f"Chunk {chunk_idx}/{total_chunks} failed permanently: {e}")
                    chunk_uuids = [str(r.id) for r in refs]
                    failed_uuids.extend(chunk_uuids)
    else:
        for chunk_idx, refs in enumerate(ref_chunks, 1):
            refs_list = list(refs)
            try:
                count = worker_register_replicas(
                    repo,
                    rucio_register_config,
                    rubin_butler_type,
                    rucio_dataset,
                    refs_list,
                    retries,
                    clear_is_new,
                    kwargs,
                )
                registered_count += count
                logger.info(f"Chunk {chunk_idx}/{total_chunks} completed: {count} datasets registered")
            except Exception as e:
                logger.error(f"Chunk {chunk_idx}/{total_chunks} failed permanently: {e}")
                chunk_uuids = [str(r.id) for r in refs_list]
                failed_uuids.extend(chunk_uuids)

    if stats is not None:
        stats["registered"] = registered_count
        stats["failed"] = len(failed_uuids)
        stats["failures"] = failed_uuids

    if failed_uuids:
        logger.error(
            f"Registration summary for {rucio_dataset} - "
            f"registered: {registered_count}, failed: {len(failed_uuids)}"
        )
        logger.error(f"Failed dataset UUIDs: {failed_uuids}")
    else:
        logger.info(f"Registration summary for {rucio_dataset} - registered: {registered_count}, failed: 0")


def _set_log_level(log_level: Any) -> None:
    if isinstance(log_level, dict):
        log_level = log_level.get(None) or (next(iter(log_level.values()), None) if log_level else None)
    if isinstance(log_level, str):
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(logging.Formatter(_FORMAT))
        log = logging.getLogger()
        log.handlers.clear()
        log.addHandler(handler)
        level = log_level.upper()
        log.setLevel(level)
        if level != "DEBUG":
            logging.getLogger("urllib3.poolmanager").setLevel(logging.WARNING)
        else:
            logging.getLogger("urllib3.poolmanager").setLevel(logging.NOTSET)


def _init_worker(log_level: Any, repo: str | None = None) -> None:
    """Initialize logging and Butler (including its DimensionUniverse) in a
    spawned worker process before unpickling DatasetRef task arguments.
    """
    _set_log_level(log_level)
    if repo:
        if not hasattr(_thread_local, "butlers"):
            _thread_local.butlers = {}
        if repo not in _thread_local.butlers:
            butler = Butler(repo)
            _ = butler.dimensions
            _thread_local.butlers[repo] = butler


def _init_worker(log_level: Any, repo: str | None = None) -> None:
    """Initialize logging and Butler (including its DimensionUniverse) in a
    spawned worker process before unpickling DatasetRef task arguments.
    """
    _set_log_level(log_level)
    if repo:
        if not hasattr(_thread_local, "butlers"):
            _thread_local.butlers = {}
        if repo not in _thread_local.butlers:
            butler = Butler(repo)
            _ = butler.dimensions
            _thread_local.butlers[repo] = butler


def _limit_dataset_types(dataset_types: list[str], max_dataset_types: int | None) -> list[str]:
    """Limit the list of dataset types to max_dataset_types if provided."""
    if max_dataset_types is None:
        return dataset_types
    return list(dataset_types[:max_dataset_types])


@click.group(context_settings={"help_option_names": ["-h", "--help"]})
def main():
    pass


@main.command()
@click.option("--repo", required=True, type=str, help="butler repository")
@register_options
@click.option(
    "--max-workers",
    required=False,
    type=int,
    default=5,
    help="number of concurrent workers for registration",
)
@click.option(
    "--clear-is-new",
    is_flag=True,
    default=False,
    help="Set is_new metadata to None on Rucio dataset DIDs post-registration",
)
@log_level_option()
@options_file_option()
@query_datasets_options(repo=False, showUri=True, useArguments=False, default_limit=0)
def data_products(**kwargs: Any) -> None:
    log_level = kwargs.get("log_level", None)
    _set_log_level(log_level)

    rucio_dataset = kwargs.get("rucio_dataset", None)
    if not rucio_dataset:
        raise click.UsageError("--rucio-dataset must be provided for data_products.")

    rucio_register_config = kwargs.get("rucio_register_config", None)
    chunk_size = kwargs.get("chunk_size", 500)
    max_workers = kwargs.get("max_workers", 5)
    max_retries = kwargs.get("max_retries", kwargs.get("backoff_max_tries", RucioInterface.DEFAULT_RETRIES))
    clear_is_new = kwargs.get("clear_is_new", False)

    repo = kwargs.get("repo", None)
    collections = kwargs.get("collections", None)
    where = kwargs.get("where", None)
    find_first = kwargs.get("find_first", None)
    limit = kwargs.get("limit", None)
    order_by = kwargs.get("order_by", None)
    dataset_type = kwargs.get("dataset_type", None)

    ri, butler = _get_rucio_interface(
        repo,
        rucio_register_config,
        DataType.DATA_PRODUCT,
        clear_is_new=clear_is_new,
        retries=max_retries,
        kwargs=kwargs,
    )

    query = QueryDatasets(
        butler=butler,
        glob=dataset_type,
        collections=collections,
        where=where,
        find_first=find_first,
        limit=limit,
        order_by=order_by,
        show_uri=False,
        with_dimension_records=True,
    )

    dataset_refs = itertools.chain(*query.getDatasets())

    stats = {}
    _register(
        repo,
        rucio_register_config,
        DataType.DATA_PRODUCT,
        dataset_refs,
        chunk_size,
        rucio_dataset,
        max_workers=max_workers,
        retries=max_retries,
        stats=stats,
        clear_is_new=clear_is_new,
        kwargs=kwargs,
    )
    if stats.get("failed", 0) > 0:
        raise click.ClickException(f"Failed to register {stats['failed']} dataset(s) to {rucio_dataset}.")


@main.command()
@click.option("--repo", required=True, type=str, help="butler repository")
@register_options
@click.option(
    "--max-workers",
    required=False,
    type=int,
    default=5,
    help="number of concurrent workers for registration",
)
@click.option(
    "--uuidlist",
    required=False,
    type=str,
    help=(
        "filename of a list of butler dataset UUIDs (e.g. generated by "
        "'auto-register --dry-run') to be registered to the rucio dataset."
    ),
)
@log_level_option()
@options_file_option()
def dataset_list(**kwargs: Any) -> None:
    log_level = kwargs.get("log_level", None)
    _set_log_level(log_level)

    rucio_register_config = kwargs.get("rucio_register_config", None)
    chunk_size = kwargs.get("chunk_size", 500)
    max_workers = kwargs.get("max_workers", 5)
    uuidlist = kwargs.get("uuidlist", None)
    if not uuidlist:
        raise click.UsageError("uuidlist is None. Please provide a valid file containing UUIDs.")

    logger.info(f"Reading UUIDs from {uuidlist}")
    max_retries = kwargs.get("max_retries", kwargs.get("backoff_max_tries", RucioInterface.DEFAULT_RETRIES))

    repo = kwargs.get("repo", None)

    # Infer dataset from file header if available
    uuids = []
    inferred_dataset = None
    with open(uuidlist) as f:
        content = f.read().strip()
        if content.startswith("[") or content.startswith("{"):
            try:
                data = json.loads(content)
                if isinstance(data, list):
                    uuids = [str(item.get("id", item) if isinstance(item, dict) else item) for item in data]
                elif isinstance(data, dict):
                    uuids = [str(k) for k in data.keys()]
            except json.JSONDecodeError:
                pass

        if not uuids:
            for line in content.splitlines():
                stripped = line.strip()
                if stripped.startswith("# Dataset/"):
                    parts = stripped.split()
                    if len(parts) >= 2:
                        inferred_dataset = parts[1]
                elif not line.lstrip().startswith("#") and stripped:
                    clean_uuid = stripped.strip('"').strip("'").rstrip(",").strip()
                    if clean_uuid and clean_uuid not in ("[", "]"):
                        uuids.append(clean_uuid)

    rucio_dataset = kwargs.get("rucio_dataset") or inferred_dataset
    if not rucio_dataset:
        raise click.UsageError(
            "--rucio-dataset must be provided on CLI or via '# Dataset/...' header in uuidlist."
        )

    ri, butler = _get_rucio_interface(
        repo, rucio_register_config, DataType.DATA_PRODUCT, retries=max_retries, kwargs=kwargs
    )
    if butler is None:
        raise click.UsageError("Butler instance is None. Please check the repository path.")

    dataset_refs = butler.get_many_datasets(uuids)
    missing = {str(uuid.UUID(u)) for u in uuids} - {str(ref.id) for ref in dataset_refs}
    if missing:
        logger.error("Dataset UUIDs that are not in %s: %s", repo, sorted(missing))

    stats = {}
    _register(
        repo,
        rucio_register_config,
        DataType.DATA_PRODUCT,
        dataset_refs,
        chunk_size,
        rucio_dataset,
        max_workers=max_workers,
        retries=max_retries,
        stats=stats,
        kwargs=kwargs,
    )
    if stats.get("failed", 0) > 0:
        raise click.ClickException(f"Failed to register {stats['failed']} dataset(s) to {rucio_dataset}.")
    if missing:
        raise click.ClickException(
            f"{len(missing)} of {len(uuids)} dataset(s) in {uuidlist} are not in {repo}."
        )
    logger.info(f"Successfully registered {len(dataset_refs)} datasets from {uuidlist} to {rucio_dataset}")


@main.command()
@click.option("--repo", required=True, type=str, help="butler repository")
@register_options
@click.option(
    "--max-workers",
    required=False,
    type=int,
    default=5,
    help="number of concurrent workers for registration",
)
@log_level_option()
@options_file_option()
@query_datasets_options(repo=False, showUri=True, default_limit=0)
def raws(**kwargs: Any) -> None:
    log_level = kwargs.get("log_level", None)
    _set_log_level(log_level)

    rucio_dataset = kwargs.get("rucio_dataset")
    if not rucio_dataset:
        raise click.UsageError("--rucio-dataset must be provided for raws.")

    rucio_register_config = kwargs.get("rucio_register_config")
    chunk_size = kwargs.get("chunk_size", 500)
    max_workers = kwargs.get("max_workers", 5)
    max_retries = kwargs.get("max_retries", kwargs.get("backoff_max_tries", RucioInterface.DEFAULT_RETRIES))

    repo = kwargs["repo"]

    ri, butler = _get_rucio_interface(
        repo, rucio_register_config, DataType.RAW_FILE, retries=max_retries, kwargs=kwargs
    )

    query_kwargs = {
        k: v
        for k, v in kwargs.items()
        if k
        not in (
            "backoff_factor",
            "backoff_max_value",
            "backoff_max_tries",
            "max_retries",
            "backoff-factor",
            "backoff-max-value",
            "backoff-max-tries",
            "max_workers",
            "rucio_dataset",
            "rucio_register_config",
            "chunk_size",
            "timeout",
            "log_level",
        )
    }

    # chain is needed to flatten the list of lists returned by getDatasets()
    dataset_refs = itertools.chain.from_iterable(QueryDatasets(**query_kwargs).getDatasets())

    stats = {}
    _register(
        repo,
        rucio_register_config,
        DataType.RAW_FILE,
        dataset_refs,
        chunk_size,
        rucio_dataset,
        max_workers=max_workers,
        retries=max_retries,
        stats=stats,
        kwargs=kwargs,
    )
    if stats.get("failed", 0) > 0:
        raise click.ClickException(f"Failed to register {stats['failed']} dataset(s) to {rucio_dataset}.")


@main.command()
@register_options
@click.option("--zip-file", required=True, help="zip file to register")
@log_level_option()
def zips(**kwargs: Any) -> None:
    log_level = kwargs.get("log_level", None)
    _set_log_level(log_level)

    rucio_dataset = kwargs.get("rucio_dataset")
    if not rucio_dataset:
        raise click.UsageError("--rucio-dataset must be provided for zips.")

    zip_file = kwargs.get("zip_file")
    rucio_register_config = kwargs.get("rucio_register_config")
    max_retries = kwargs.get("max_retries", kwargs.get("backoff_max_tries", RucioInterface.DEFAULT_RETRIES))

    ri, butler = _get_rucio_interface(
        None, rucio_register_config, DataType.ZIP_FILE, retries=max_retries, kwargs=kwargs
    )

    try:
        count = worker_register_zips(
            repo=None,
            rucio_config=rucio_register_config,
            butler_type=DataType.ZIP_FILE,
            rucio_dataset=rucio_dataset,
            zip_files=[ResourcePath(zip_file)],
            retries=max_retries,
            kwargs=kwargs,
        )
        logger.info(f"Batch zip registration summary for {rucio_dataset} - registered: {count}, failed: 0")
        logger.info(f"Successfully registered zip file {zip_file} to {rucio_dataset}")
    except Exception as e:
        logger.error(f"Failed to register zip file {zip_file}: {e}", exc_info=True)
        raise click.ClickException(f"Failed to register zip file {zip_file}: {e}") from e


@main.command()
@register_options
@click.option("--dimension-file", required=True, help="dimension file to register")
@log_level_option()
def dimensions(**kwargs: Any) -> None:
    log_level = kwargs.get("log_level", None)
    _set_log_level(log_level)

    rucio_dataset = kwargs.get("rucio_dataset")
    if not rucio_dataset:
        raise click.UsageError("--rucio-dataset must be provided for dimensions.")

    dim_file = kwargs.get("dimension_file")
    rucio_register_config = kwargs.get("rucio_register_config")
    max_retries = kwargs.get("max_retries", kwargs.get("backoff_max_tries", RucioInterface.DEFAULT_RETRIES))

    ri, butler = _get_rucio_interface(
        None, rucio_register_config, DataType.DIM_FILE, retries=max_retries, kwargs=kwargs
    )

    try:
        count = worker_register_dims(
            repo=None,
            rucio_config=rucio_register_config,
            butler_type=DataType.DIM_FILE,
            rucio_dataset=rucio_dataset,
            dim_files=[ResourcePath(dim_file)],
            retries=max_retries,
            kwargs=kwargs,
        )
        logger.info(
            f"Batch dimension registration summary for {rucio_dataset} - registered: {count}, failed: 0"
        )
        logger.info(f"Successfully registered dimension file {dim_file} to {rucio_dataset}")
    except Exception as e:
        logger.error(f"Failed to register dimension file {dim_file}: {e}", exc_info=True)
        raise click.ClickException(f"Failed to register dimension file {dim_file}: {e}") from e


def _process_refs_chunk(
    refs_chunk,
    rucio_dataset_name,
    dry_run,
    out_dir,
    repo,
    rucio_register_config,
    chunk_size,
    max_retries,
    clear_is_new=False,
    kwargs=None,
):
    """Register or dry-run write a chunk of refs."""
    local_stats = {"registered": 0, "failed": 0, "failures": []}
    if dry_run:
        lines = [f"# {rucio_dataset_name} {len(refs_chunk)}\n"]
        for ref in refs_chunk:
            lines.append(f"{str(ref.id)}\n")

        # Sanitize repo path for use in output directory structure
        sanitized_repo = repo.strip("/").replace("/", "_")
        # Sanitize rucio_dataset_name for use as a filename
        sanitized_filename = rucio_dataset_name.replace("/", "-") + ".txt"

        uuiddir = os.path.join(out_dir, sanitized_repo, "auto_register")
        os.makedirs(uuiddir, exist_ok=True)
        uuidfile = os.path.join(uuiddir, sanitized_filename)

        with open(uuidfile, "w") as f:
            f.write("".join(lines))
        logger.info(f"Dry-run: Wrote {len(refs_chunk)} UUIDs to {uuidfile}")
    else:
        logger.info(f"Registering {len(refs_chunk)} items to dynamic Rucio dataset {rucio_dataset_name}")
        # When called from auto_register, we rely on the outer ProcessPool
        # for parallelism (`batch_workers`). We set the inner worker count
        # to 1 to avoid nested process pools, which can cause deadlocks.
        # This is now the default for _register.
        _register(
            repo,
            rucio_register_config,
            DataType.DATA_PRODUCT,
            refs_chunk,
            chunk_size,
            rucio_dataset_name,
            retries=max_retries,
            stats=local_stats,
            clear_is_new=clear_is_new,
            kwargs=kwargs,
        )
    return local_stats


def _process_auto_register_batch(**kwargs: Any) -> dict[str, int]:
    """Worker function to process a batch of dataset refs for
    auto-registration.
    """
    refs = kwargs.get("refs")
    ds_name = kwargs.get("ds_name")
    clear_is_new = kwargs.get("clear_is_new", False)
    repo = kwargs.get("repo")
    rucio_register_config = kwargs.get("rucio_register_config")
    dry_run = kwargs.get("dry_run")
    out_dir = kwargs.get("out_dir")
    chunk_size = kwargs.get("chunk_size")
    max_retries = kwargs.get("max_retries")
    logger.info(
        "Worker processing pre-queried sub-batch of size %d for Rucio dataset %s",
        len(refs),
        ds_name,
    )
    return _process_refs_chunk(
        refs,
        ds_name,
        dry_run,
        out_dir,
        repo,
        rucio_register_config,
        chunk_size,
        max_retries,
        clear_is_new=clear_is_new,
        kwargs=kwargs,
    )


def _load_curated_dataset_types(transfer_list: str) -> set[str]:
    content = ""
    if transfer_list.startswith(("http://", "https://")):
        try:
            logger.info("Fetching curated transfer list from URL: %s", transfer_list)
            with urllib.request.urlopen(transfer_list, timeout=15.0) as response:
                content = response.read().decode("utf-8")
        except Exception as e:
            logger.error("Failed to fetch curated transfer list from URL: %s", e)
            raise
    else:
        try:
            logger.info("Loading curated transfer list from local file: %s", transfer_list)
            with open(transfer_list) as f:
                content = f.read()
        except Exception as e:
            logger.error("Failed to read curated transfer list from local file: %s", e)
            raise

    try:
        data = yaml.safe_load(content)
    except Exception as e:
        logger.error("Failed to parse curated transfer list YAML: %s", e)
        raise

    curated_types = set()

    def _traverse(node):
        if isinstance(node, list):
            for item in node:
                if isinstance(item, str):
                    curated_types.add(item)
        elif isinstance(node, dict):
            for val in node.values():
                _traverse(val)

    _traverse(data)
    logger.info("Loaded %d curated dataset types from transfer list", len(curated_types))
    return curated_types


def _query_butler_task(repo: str, task: dict[str, Any]) -> tuple[dict[str, Any], list[Any] | None]:
    """Query the butler for the datasets of one task.

    The list of datasets is `None` if the query failed.
    """
    collection = task["collection"]
    dataset_type = task["dataset_type"]
    where = task["where"]

    try:
        if not hasattr(_thread_local, "butlers"):
            _thread_local.butlers = {}
        if repo not in _thread_local.butlers:
            _thread_local.butlers[repo] = Butler(repo)
        butler = _thread_local.butlers[repo]

        raw_res = butler.query_datasets(
            dataset_type=dataset_type,
            collections=collection,
            find_first=False,
            where=where,
            order_by="ingest_date",
            limit=None,
            explain=False,
        )
        return task, list(raw_res)
    except (_exceptions.EmptyQueryResultError, _exceptions.MissingDatasetTypeError) as e:
        logger.debug("Empty query result for task %s: %s", task, e)
        return task, []
    except Exception as e:
        logger.exception("Exception during Butler query task: %s", e)
        return task, None


def _format_query_timestamp(date_str: str) -> str:
    """Format a date/datetime string into a valid Butler T'...' timestamp."""
    date_str = date_str.strip()
    if "T" in date_str:
        return date_str
    if " " in date_str:
        return date_str.replace(" ", "T")
    return f"{date_str}T00:00:00"


def _resolve_dataset_prefix(
    dataset_name_prefix: str | None,
    collection: str,
    root_chain: str,
    num_matched_collections: int,
) -> str:
    """Build the Rucio dataset name prefix for a matched RUN collection.

    When ``dataset_name_prefix`` is provided and ``root_chain`` matches more
    than one RUN collection, append the unique collection suffix (relative to
    the static prefix of ``root_chain``) so datasets from different RUN
    collections do not collide.
    """
    if not dataset_name_prefix:
        return f"Dataset/{collection}"
    if num_matched_collections <= 1:
        return dataset_name_prefix
    root_prefix = root_chain.split("*", 1)[0].rstrip("/")
    if root_prefix and collection.startswith(root_prefix + "/"):
        col_suffix = collection[len(root_prefix) + 1 :]
    else:
        col_suffix = collection.strip("/")
    return f"{dataset_name_prefix.rstrip('/')}/{col_suffix}"


def _partition_quarter_datasets(
    query_results: list[tuple[str, list[Any]]],
    prefix: str,
    df_name: str,
    year_val: str,
    q_num: int,
    max_did_per_dataset: int,
    low_volume_threshold: int,
) -> list[tuple[str, list[Any]]]:
    """Partition and amalgamate per-dataset-type query results into Rucio
    dataset batches respecting ``max_did_per_dataset``.
    """
    dataset_batches: list[tuple[str, list[Any]]] = []
    low_volume_bins: list[tuple[list[str], list[Any]]] = []
    current_bin_types: list[str] = []
    current_bin_refs: list[Any] = []

    for ds_type, refs in query_results:
        if len(refs) > low_volume_threshold or len(refs) > max_did_per_dataset:
            for sub_idx, sub_chunk in enumerate(chunks(refs, max_did_per_dataset), 1):
                sub_ds_name = f"{prefix}-{ds_type}-{df_name}-{year_val}Q{q_num}-{sub_idx:08d}"
                dataset_batches.append((sub_ds_name, list(sub_chunk)))
        else:
            if current_bin_refs and len(current_bin_refs) + len(refs) > max_did_per_dataset:
                low_volume_bins.append((current_bin_types, current_bin_refs))
                current_bin_types = []
                current_bin_refs = []
            current_bin_types.append(ds_type)
            current_bin_refs.extend(refs)

    if current_bin_refs:
        low_volume_bins.append((current_bin_types, current_bin_refs))

    combined_idx = 0
    for bin_types, bin_refs in low_volume_bins:
        lv_dst_count = len(bin_types)
        if lv_dst_count == 1:
            ds_name = f"{prefix}-{bin_types[0]}-{df_name}-{year_val}Q{q_num}-00000001"
        else:
            combined_idx += 1
            ds_name = f"{prefix}-combined{lv_dst_count}-{df_name}-{year_val}Q{q_num}-{combined_idx:08d}"
            logger.info(
                "Amalgamating %d low-volume dataset types (%d total DIDs): %s into %s",
                lv_dst_count,
                len(bin_refs),
                bin_types,
                ds_name,
            )
        dataset_batches.append((ds_name, bin_refs))

    return dataset_batches


@main.command()
@click.option("--repo", required=True, type=str, help="butler repository")
@register_options
@click.option(
    "--dataset-name-prefix",
    required=False,
    type=str,
    default=None,
    help="Custom prefix for auto-register datasets, replacing 'Dataset/{collection}'",
)
@click.option(
    "--max-workers",
    required=False,
    type=int,
    default=5,
    help="Number of concurrent workers for processing batches.",
)
@click.option(
    "--start-date",
    required=False,
    default="2025-01-01",
    type=str,
    help="Start date (YYYY-MM-DD)",
)
@click.option(
    "--cutoff-date",
    required=False,
    default=datetime.datetime.now().strftime("%Y-%m-%d 23:59:59"),
    type=str,
    help="Cutoff date (YYYY-MM-DD)",
)
@click.option("--root-chain", required=True, type=str, help="Collection expression")
@click.option("--df-name", default="USDF", type=str, help="Data Facility name")
@click.option(
    "--max-did-per-dataset",
    default=50_000,
    type=int,
    help="Max items per Rucio dataset",
)
@click.option(
    "--max-dataset-types",
    default=None,
    type=int,
    help="Maximum number of discovered dataset types to process per collection (for testing)",
)
@click.option(
    "--low-volume-threshold",
    default=2000,
    type=int,
    help="Maximum number of DIDs, used to define a low-volume dataset type for amalgamation",
)
@click.option(
    "--transfer-list",
    required=False,
    type=str,
    default="",
    help="URL or local path to a curated YAML list of dataset types to register",
)
@click.option(
    "--dry-run", is_flag=True, help="Generate txt files for 'dataset-list' instead of registering directly"
)
@click.option("--out-dir", default="./uuids", type=str, help="Output directory for dry-run")
@click.option(
    "--clear-is-new",
    is_flag=True,
    default=False,
    help="Set is_new metadata to None on Rucio dataset DIDs post-registration",
)
@log_level_option()
@options_file_option()
def auto_register(**kwargs: Any) -> None:
    """
    Auto-discovers and registers datasets chronologically by quarters,
    dynamically partitioning massive collections into chunked Rucio datasets.

    If --dry-run is used, it generates text files that can be fed directly
    into the 'dataset-list' command via the --uuidlist option.
    """
    log_level = kwargs.get("log_level", None)
    _set_log_level(log_level)
    logger.debug("auto-register namespace / CLI options and defaults: %s", kwargs)

    repo = kwargs["repo"]
    rucio_register_config = kwargs.get("rucio_register_config")
    chunk_size = kwargs.get("chunk_size", 500)
    max_workers = kwargs.get("max_workers", 5)
    max_retries = kwargs.get("max_retries", kwargs.get("backoff_max_tries", RucioInterface.DEFAULT_RETRIES))
    backoff_factor = kwargs.get("backoff_factor", RucioInterface.DEFAULT_BACKOFF_FACTOR)
    backoff_max_value = kwargs.get("backoff_max_value", RucioInterface.DEFAULT_BACKOFF_MAX_VALUE)
    clear_is_new = kwargs.get("clear_is_new", False)

    start_date = _format_query_timestamp(kwargs["start_date"])
    cutoff_date = _format_query_timestamp(kwargs["cutoff_date"])
    root_chain = kwargs["root_chain"]
    df_name = kwargs["df_name"]
    max_did_per_dataset = kwargs.get("max_did_per_dataset", 50_000)
    max_dataset_types = kwargs.get("max_dataset_types")
    low_volume_threshold = kwargs.get("low_volume_threshold", 2000)
    dry_run = kwargs["dry_run"]
    out_dir = kwargs["out_dir"]
    dataset_name_prefix = kwargs.get("dataset_name_prefix", None)

    butler = Butler(repo)
    transfer_list = kwargs.get("transfer_list", "")
    curated_types = None
    if transfer_list:
        curated_types = _load_curated_dataset_types(transfer_list)
    start_time = time.time()

    # Aggregate at end to avoid thread race conditions
    global_stats = {"registered": 0, "failed": 0, "failures": []}
    failed_queries = []
    logger.info("Auto-register processing started at %.3f seconds", start_time)

    # Calculate covered quarters
    years = [int(start_date.split("-")[0]), int(cutoff_date.split("-")[0])]
    quarters = []
    for year in range(years[0], years[-1] + 1):
        for q in ["01-01", "04-01", "07-01", "10-01"]:
            quarters.append(_format_query_timestamp(f"{year}-{q}"))
    quarters.append(_format_query_timestamp(f"{years[-1] + 1}-01-01"))

    q_skip = 0
    for i in range(len(quarters) - 1):
        if quarters[i + 1] > start_date:
            q_skip = i
            break

    covered_quarters = quarters[q_skip:]

    # Discover all collections matching root-chain glob
    matched_collections = list(butler.collections.query(root_chain, collection_types={CollectionType.RUN}))
    logger.info(f"Discovered {len(matched_collections)} matching collections for '{root_chain}'")

    for collection in matched_collections:
        logger.info(
            "Processing collection '%s' across %d time quarters", collection, len(covered_quarters) - 1
        )

        dataset_types = []
        try:
            try:
                info = butler.collections.get_info(collection, include_summary=True)
            except TypeError:
                info = butler.collections.get_info(collection)
            if info is not None:
                raw_types = getattr(info, "dataset_types", None)
                if raw_types is None and hasattr(info, "datasetTypes"):
                    raw_types = getattr(info, "datasetTypes", None)

                if raw_types is not None:
                    discovered_types = [
                        getattr(dt, "name", str(dt)) if not isinstance(dt, str) else dt for dt in raw_types
                    ]
                    if curated_types is not None:
                        curated_set = set(curated_types)
                        dataset_types = [dt for dt in discovered_types if dt in curated_set]
                        logger.info(
                            "Filtered %d collection dataset types down to %d matching "
                            "curated transfer list for collection '%s'",
                            len(discovered_types),
                            len(dataset_types),
                            collection,
                        )
                    else:
                        dataset_types = discovered_types
                elif curated_types is not None:
                    dataset_types = list(curated_types)
                    logger.info(
                        "Collection '%s' dataset_types is None; "
                        "falling back to %d curated dataset types from transfer list",
                        collection,
                        len(dataset_types),
                    )
            elif curated_types is not None:
                dataset_types = list(curated_types)
        except Exception as e:
            logger.warning("Failed to query get_info for collection '%s': %s", collection, e)
            if curated_types is not None:
                dataset_types = list(curated_types)
            else:
                failed_queries.append(f"dataset types of {collection}")

        dataset_types = _limit_dataset_types(dataset_types, max_dataset_types)
        logger.info(f"Collection '{collection}' has {len(dataset_types)} dataset types to process")

        for q_idx in range(len(covered_quarters) - 1):
            q_start = covered_quarters[q_idx]
            q_end = covered_quarters[q_idx + 1]

            if q_start >= cutoff_date:
                logger.info(
                    f"Skipping quarter {q_start} to {q_end} as start is past cutoff_date {cutoff_date}"
                )
                break

            q_num = (int(q_start.split("-")[1]) - 1) // 3 + 1
            year_val = q_start.split("-")[0]
            effective_start = max(q_start, start_date)
            effective_end = min(q_end, cutoff_date)
            if effective_start >= effective_end:
                continue
            where_expr = f"ingest_date >= T'{effective_start}' AND ingest_date < T'{effective_end}'"

            # Parallelize Butler queries across dataset types
            tasks = [
                {
                    "collection": collection,
                    "dataset_type": ds_type,
                    "where": where_expr,
                    "curated_types": curated_types,
                }
                for ds_type in dataset_types
            ]

            logger.info(
                f"Starting parallel Butler query tasks for quarter {q_start} to {q_end} "
                f"({len(tasks)} dataset types, max_workers={max_workers})"
            )

            # Query Butler across dataset types using ProcessPoolExecutor
            results_by_type = {}
            mp_context = multiprocessing.get_context("spawn")
            with ProcessPoolExecutor(
                max_workers=max_workers,
                mp_context=mp_context,
                initializer=_init_worker,
                initargs=(log_level, repo),
            ) as executor:
                futures = {executor.submit(_query_butler_task, repo, task): task for task in tasks}
                for future in as_completed(futures):
                    t, refs = future.result()
                    if refs is None:
                        failed_queries.append(f"{t['dataset_type']} in {collection} where {where_expr}")
                    elif refs:
                        results_by_type[t["dataset_type"]] = refs

            query_results = [
                (t["dataset_type"], results_by_type[t["dataset_type"]])
                for t in tasks
                if t["dataset_type"] in results_by_type
            ]

            total_refs_quarter = sum(len(refs) for _, refs in query_results)
            logger.info(
                f"Completed parallel Butler queries for quarter {q_start} to {q_end}: "
                f"found {total_refs_quarter} total refs across {len(query_results)} active dataset types"
            )

            if total_refs_quarter == 0:
                continue

            # Parallelize registration batches using ProcessPoolExecutor
            prefix = _resolve_dataset_prefix(
                dataset_name_prefix=dataset_name_prefix,
                collection=collection,
                root_chain=root_chain,
                num_matched_collections=len(matched_collections),
            )
            dataset_batches = _partition_quarter_datasets(
                query_results=query_results,
                prefix=prefix,
                df_name=df_name,
                year_val=year_val,
                q_num=q_num,
                max_did_per_dataset=max_did_per_dataset,
                low_volume_threshold=low_volume_threshold,
            )

            batch_tasks = [
                {
                    "refs": batch_refs,
                    "ds_name": ds_name,
                    "repo": repo,
                    "rucio_register_config": rucio_register_config,
                    "dry_run": dry_run,
                    "out_dir": out_dir,
                    "chunk_size": chunk_size,
                    "max_retries": max_retries,
                    "backoff_factor": backoff_factor,
                    "backoff_max_value": backoff_max_value,
                    "clear_is_new": clear_is_new,
                }
                for ds_name, batch_refs in dataset_batches
            ]

            logger.info(
                f"Starting parallel registration workers for quarter {q_start} to {q_end} "
                f"({len(batch_tasks)} sub-batches, batch_workers={max_workers})"
            )

            with ProcessPoolExecutor(
                max_workers=max_workers,
                mp_context=mp_context,
                initializer=_init_worker,
                initargs=(log_level, repo),
            ) as executor:
                futures = {
                    executor.submit(_process_auto_register_batch, **task_kwargs): task_kwargs
                    for task_kwargs in batch_tasks
                }
                for future in as_completed(futures):
                    task_kwargs = futures[future]
                    try:
                        res = future.result()
                        global_stats["registered"] += res.get("registered", 0)
                        global_stats["failed"] += res.get("failed", 0)
                        if "failures" in res and res["failures"]:
                            global_stats["failures"].extend(res["failures"])
                    except Exception as e:
                        logger.error(f"Auto-register batch worker failed: {e}")
                        failed_refs = task_kwargs.get("refs", [])
                        chunk_uuids = [str(r.id) for r in failed_refs]
                        global_stats["failed"] += len(chunk_uuids) if chunk_uuids else 1
                        global_stats["failures"].extend(chunk_uuids)

    elapsed_time = time.time() - start_time
    logger.info("Auto-register processing completed in %.3f seconds", elapsed_time)
    logger.info(
        f"Auto-register total summary - registered: {global_stats['registered']}, "
        f"failed: {global_stats['failed']}, failed queries: {len(failed_queries)}"
    )
    errors = []
    if global_stats["failed"] > 0:
        logger.error(f"Auto-register failed dataset UUIDs: {global_stats['failures']}")
        errors.append(f"failed to register {global_stats['failed']} dataset(s)")
    if failed_queries:
        logger.error("Auto-register failed queries: %s", failed_queries)
        errors.append(f"could not look for datasets in {len(failed_queries)} Butler query(s)")
    if errors:
        raise click.ClickException(f"Auto-register {' and '.join(errors)}.")
