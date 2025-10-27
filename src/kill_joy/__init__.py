import typer
app = typer.Typer(no_args_is_help=True)


from prefect.exceptions import ObjectAlreadyExists
from prefect import task, get_client, flow
from prefect.assets import materialize, Asset, AssetProperties
from prefect.client.schemas.objects import TaskRun
from prefect.transactions import (
    transaction,
    TransactionState,
    Transaction,
    get_transaction,
)
import prefect.runtime.task_run
from prefect.futures import resolve_futures_to_results, as_completed
from prefect import Task, State
from prefect.logging.handlers import APILogHandler, PrefectConsoleHandler
from prefect.artifacts import create_link_artifact
from prefect.cache_policies import INPUTS, NO_CACHE, DEFAULT

from typing import Any
import time
import random
from loguru import logger
import logging
from contextlib import suppress
import ctypes
import json
import psutil


@app.command()
def kill_joy(
    victims: int = 5,
    stagger: bool = False,
    kill: str = "random",
    hard_fault_chance: int = 0,
    memory_eater: int = 1024,
):
    """
    Starts a Prefect task that simulates a process called "Joy" with concurrency control.

    This function ensures that only a single instance of the "Joy" task (tagged as "a_kill_joy") can run at a time by setting a concurrency limit. The task randomly decides whether to complete normally or to fail (simulating a crash or handled exception) after a random number of seconds. Upon completion or failure, the task's result or exception is materialized as an asset with associated metadata.

    Key behaviors:
    - Ensures only one "Joy" task runs concurrently using Prefect concurrency limits.
    - The task randomly chooses a name and whether it will be "killed" (fail) or "safe" (succeed).
    - On failure or completion, metadata is materialized as an asset.
    - Handles and logs possible zombie concurrency slots.

    Note:
    This function is intended for experimental or demonstration purposes and may induce random failures.
    """

    # Logger that ships to Prefect's API
    _bridge_logger = logging.getLogger("prefect.loguru.bridge")
    _bridge_logger.setLevel(logging.DEBUG)
    _bridge_logger.addHandler(APILogHandler())
    _bridge_logger.addHandler(PrefectConsoleHandler())
    _bridge_logger.propagate = False  # avoid duplicate console output

    def _loguru_to_prefect_sink(message):
        r = message.record
        level = r["level"].no
        msg = r["message"]

        # Append traceback text (get_run_logger doesn't accept Loguru's traceback object)
        if r["exception"]:
            try:
                msg = f"{msg}\n{''.join(r['exception'].traceback.format())}"
            except Exception:
                pass

        # Prefer Prefect's run logger for exact formatting/prefix and API attribution
        with suppress(Exception):
            from prefect import get_run_logger

            logger = get_run_logger()
            logger.log(level, msg)  # Prefect formats this exactly like built-in logs
            return

        # Fallback (outside of a run): emit via stdlib; Prefect can still capture with EXTRA_LOGGERS
        _fallback = logging.getLogger(
            "loguru"
        )  # If you want Prefect to capture these too, set PREFECT_LOGGING_EXTRA_LOGGERS=loguru
        _fallback.setLevel(logging.DEBUG)
        record = _fallback.makeRecord(
            name=_fallback.name,
            level=level,
            fn=r["file"].path,
            lno=r["line"],
            func=r["function"],
            msg=msg,
            args=(),
            exc_info=None,
        )
        record.created = r["time"].timestamp()
        _fallback.handle(record)

    # Important: remove Loguru's default console sink so you don't see the unrendered markup
    logger.remove()
    logger.add(
        _loguru_to_prefect_sink,
        level="DEBUG",
        enqueue=False,
        backtrace=False,
        diagnose=False,
    )

    def static_cache_key(context, parameters) -> str:
        return str(context.task_run.id)

    def ensure_concurrency_tag_limit(name: str, limit: int = 1):
        with get_client(sync_client=True) as client:
            try:
                client.create_concurrency_limit(tag=name, concurrency_limit=limit)
            except ObjectAlreadyExists:
                limit_obj = client.read_concurrency_limit_by_tag(tag=name)
                if limit_obj.concurrency_limit != limit:
                    logger.warning(
                        f"Concurrency limit '{name}' exists with limit {limit_obj.concurrency_limit}, updating to {limit}."
                    )
                    client.delete_concurrency_limit_by_tag(tag=name)
                    client.create_concurrency_limit(tag=name, concurrency_limit=limit)
                if len(limit_obj.active_slots) == limit:
                    logger.warning(
                        f"Concurrency limit '{name}' is at max capacity ({limit}). No available slots."
                    )
            except Exception as e:
                logger.error(f"Error checking/creating concurrency limit: {e}")

    def _simulate_joy_process(
        name: str,
        kill: bool,
        max_wait: int = 15,
        hard_fault_chance: int = 0,
        memory_eater: int = 0,
    ):
        """
        Simulates a process that may succeed or fail after a random wait.

        Args:
            name (str): The name for this simulation.
            kill (bool): If True, the process will be killed. If False, it will not be killed.
            max_wait (int): Maximum seconds to wait.
            hard_fault_chance (int): Chance of a hard fault occurring (0-100).
            memory_eater (int): Amount of memory to consume (in MB).

        Returns:
            dict: Result information.

        Raises:
            RuntimeError: If the process is "killed".
        """
        logger.info("[bold green]Starting...[bold green]")
        wait = random.randint(0, max_wait)
        _memory_locker = []
        _memory_per_cycle = memory_eater / (wait if wait > 0 else 1)
        if kill:
            # Always kill after a short random wait
            for _i in range(wait):
                logger.info(f"[bold green]working for {_i} seconds[bold green]")
                logger.info(
                    f"About to {'hard fault' if hard_fault_chance > 0 else 'raise exception'} now..."
                )
                _memory_locker.append(_memory_eater(_memory_per_cycle))
                time.sleep(1)
            if hard_fault_chance > 0 and random.random() < (hard_fault_chance / 100):
                logger.error(
                    "Unhandled fault: victim will be killed by segmentation fault"
                )
                ctypes.string_at(0)  # This will cause a segmentation fault
            else:
                raise RuntimeError("Handled fault: victim was killed as ordered")

        else:
            # Normal completion
            for _i in range(wait):
                logger.info(f"[bold green]working for {_i} seconds[bold green]")
                _memory_locker.append(_memory_eater(_memory_per_cycle))
                time.sleep(1)
            return {
                "name": name,
                "wait": wait,
                "result": f"Joy returned last after {wait} seconds",
            }

    def _memory_eater(memory_eater: int):
        _system_memory_info = psutil.virtual_memory().used / (1024 * 1024)  # in MB
        logger.info(f"System memory used: {_system_memory_info:.2f} MB")
        return ctypes.create_string_buffer(int(memory_eater * 1024 * 1024))

    @task(task_run_name="{name}-{txn.key}")
    def task_joy(
        txn: Transaction,
        name: str,
        kill: bool,
        hard_fault_chance: int,
        memory_eater: int,
    ):
        logger.info(
            f"[bold green]Running joy with name: {name}, kill: {kill}[/bold green]"
        )
        txn.set("name", name)
        txn.set("kill", kill)
        result = _simulate_joy_process(
            name=name,
            kill=kill,
            hard_fault_chance=hard_fault_chance,
            memory_eater=memory_eater,
        )
        return result

    @task_joy.on_commit
    def _commit_hook(txn: Transaction):
        # These are not running at once, when task is submitted as a future ( oh no )
        # These are not running at all, when task is running ".with_options()"
        print("Commit hook running...")
        logger.info(f"Commit hook running for transaction: {txn.key}")
        logger.info(
            f"Transaction data: {txn.get('name')}, {txn.get('kill')}, {txn.get('start_time')}"
        )

    @task_joy.on_rollback
    def _rollback_hook(txn: Transaction):
        # These are not running at once, when task is submitted as a future ( oh no )
        # These are not running at all, when task is running ".with_options()"
        print("Rollback hook running...")
        logger.info(f"Rollback hook running for transaction: {txn.key}")
        logger.info(
            f"Transaction data: {txn.get('name')}, {txn.get('kill')}, {txn.get('start_time')}"
        )

    @task_joy.on_completion
    def _completion_hook(task: Task, task_run: TaskRun, state: State):
        print("Completion hook running...")
        txn: Transaction = get_transaction()  # type: ignore
        # Why is this empty?
        # parameters = task_run.task_inputs
        ## Seems like a strange roundtrip to import parameters from runtime.task_run
        parameters: dict[str, Any] = prefect.runtime.task_run.parameters
        # from rich import print as rprint
        # rprint(parameters)
        logger.info(f"Completion hook running for transaction: {txn.key}")
        logger.info(
            f"Transaction data: {parameters.get('name')}, {parameters.get('kill')}, {txn.get('start_time')}"
        )
        _materialize(txn, task, task_run, state)

    @task_joy.on_failure
    def _failure_hook(task: Task, task_run: TaskRun, state: State):
        print("Failure hook running...")
        txn: Transaction = get_transaction()  # type: ignore
        logger.info(f"Failure hook running for transaction: {txn.key}")
        logger.info(
            f"Transaction data: {txn.get('name')}, {txn.get('kill')}, {txn.get('start_time')}"
        )
        _materialize(txn, task, task_run, state)

    @flow
    def flow_joy(
        potential_victims: int = 5,
        stagger_starts: bool = False,
        kill: str = "random",
        hard_fault_chance: int = 0,
        memory_eater: int = 0,
    ):
        def kill_order():
            _kill_me = (
                random.choice([True, False])
                if str(kill) == "random"
                else (str(kill).lower() in ["true", "1", "yes"])
            )
            _name = random.choice(["alice", "bob", "carol", "dave", "eve", "frank"])
            # "grace", "heidi", "ivan", "judy", "mallory", "niaj", "oscar", "peggy", "quinn", "rupert", "sybil", "trent", "ursula", "victor", "wendy"])
            logger.info(f"{_name} will be {'safe' if not _kill_me else 'killed'}.")
            return {"name": _name, "kill": _kill_me}

        futures: list = []
        for _ in range(potential_victims):
            if stagger_starts:
                time.sleep(random.uniform(0, 2))  # Stagger task starts
            _kill_order = kill_order()
            tag_name = f"a_kill_joy_for_{_kill_order['name']}"
            ensure_concurrency_tag_limit(tag_name, limit=1)

            with transaction(key=f"{tag_name}-{_}", overwrite=True) as txn:
                txn.set("start_time", time.time())

                # _future = task_joy.with_options(tags=[tag_name]).submit(
                _future = task_joy.with_options(tags=[tag_name]).submit(
                    txn,
                    **_kill_order,
                    hard_fault_chance=hard_fault_chance,
                    memory_eater=memory_eater,
                )
                futures.append(_future)

                # This will not respect concurrency limits, but will call commit/rollback hooks
               # task_joy(txn, **_kill_order, hard_fault_chance=hard_fault_chance, memory_eater=memory_eater)

        #If we have many failed tasks here, all tasks in the for loop might not run, but be crashed!
        # results = resolve_futures_to_results(futures)

        results = []
        errors = []
        for fut in as_completed(futures):
            try:
                results.append(fut.result(raise_on_failure=True))
            except Exception as exc:
                errors.append((str(fut.task_run_id), fut.state.name, exc))

        if errors:
            raise Exception(f"{len(errors)} task(s) failed", errors)

        logger.info(f"All joy tasks completed with results: {results}")

    def _materialize(txn: Transaction, task: Task, task_run: TaskRun, state: State):
        logger.info(f"materialization hook running for task: {task_run.name}")
        create_link_artifact(
            # key=f"{txn.get('name')}",
            # can not set the key, as this would become a global artifact
            # this has the side effect of creating an artifact without name, which is not ideal.
            link=f"https://app.prefect.cloud/account/a618ccb8-12e1-47b3-a46d-10ee62660f33/workspace/7acda829-011c-4ccc-b5e2-3e60a9c9a9d1/assets?asset=joy://kill/{txn.get('name')}",
            description="Materialized Asset",
            link_text=f"prefect asset: {txn.get('name')}",
        )
        logger.info(f"Locating the error/result data for task: {task_run.name}")
        logger.debug(state.data)
        _result = (
            state.data.result if not isinstance(state.data.result, Exception) else None
        )
        _exception: Exception | None = (
            state.data.result if isinstance(state.data.result, Exception) else None
        )
        logger.info(f"Located result: {_result}, exception: {_exception}")

        _metadata = {}

        if _result or _exception:
            _metadata = {
                "task": {
                    "name": str(task_run.name),
                    "id": str(task_run.id),
                },
                "state": {
                    "type": str(state.type),
                },
                "result": str(_result),
                #"exception": str(_exception),
                # This was causing issues with serialization when exception is not None
                # So we stringify it instead, and now it works fine
                #"exception": _exception,
            }

        _asset = Asset(
            key=f"joy://kill/{txn.get('name')}",
            properties=AssetProperties(
                name=str(txn.get("name")), url="https://youtu.be/dQw4w9WgXcQ"
            ),
        )

        @materialize(_asset, task_run_name=f"{task_run.name}-materialize", by="world")
        def _materialize(metadata: dict, deferred_exception: Exception | None = None):
            try:
                json.dumps(_metadata)  # Ensure metadata is JSON serializable
            except (TypeError, ValueError) as e:
                raise ValueError(f"Metadata is not JSON serializable: {e}") from e
            _asset.add_metadata(metadata)
            if deferred_exception:
                raise deferred_exception

        _materialize(metadata=_metadata, deferred_exception=_exception)

    try:
        flow_joy(
            potential_victims=victims,
            stagger_starts=stagger,
            kill=kill,
            hard_fault_chance=hard_fault_chance,
            memory_eater=memory_eater,
        )
    except Exception as e:
        pass
