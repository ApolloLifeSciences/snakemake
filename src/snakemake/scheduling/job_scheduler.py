from __future__ import annotations

import os
from queue import Empty, SimpleQueue

from watchdog.events import FileSystemEventHandler
from watchdog.observers import Observer

__author__ = "Johannes Köster"
__copyright__ = "Copyright 2022, Johannes Köster"
__email__ = "johannes.koester@uni-due.de"
__license__ = "MIT"

import asyncio
import copy
import re
import signal
import sys
import threading
import time
from bisect import bisect
from collections import deque
from collections.abc import Iterable, Sequence
from contextlib import ContextDecorator
from itertools import accumulate, chain, filterfalse, repeat
from typing import TYPE_CHECKING

from snakemake_interface_executor_plugins.registry import ExecutorPluginRegistry
from snakemake_interface_executor_plugins.registry import Plugin as ExecutorPlugin
from snakemake_interface_executor_plugins.scheduler import JobSchedulerExecutorInterface
from snakemake_interface_executor_plugins.settings import ExecMode
from snakemake_interface_logger_plugins.common import LogEvent
from snakemake_interface_scheduler_plugins.base import SchedulerBase
from snakemake_interface_scheduler_plugins.registry import SchedulerPluginRegistry

from snakemake.exceptions import RuleException, WorkflowError, print_exception
from snakemake.io import (
    WILDCARD_REGEX,
    _IOFile,
    apply_wildcards,
    regex_from_filepattern,
)
from snakemake.jobs import AbstractJob
from snakemake.logging import logger
from snakemake.scheduling.greedy import SchedulerSettings as GreedySchedulerSettings
from snakemake.settings.enums import Quietness
from snakemake.settings.types import MaxJobsPerTimespan, SharedFSUsage

if TYPE_CHECKING:
    from snakemake.workflow import Workflow

registry = ExecutorPluginRegistry()


def cumsum(iterable, zero=[0]):
    return list(chain(zero, accumulate(iterable)))


_ERROR_MSG_FINAL = (
    "Exiting because a job execution failed. Look above for error messages"
)

_ERROR_MSG_ISSUE_823 = (
    "BUG: Out of jobs ready to be started, but not all files built yet."
    " Please check https://github.com/snakemake/snakemake/issues/823 for more information."
)


class DummyRateLimiter(ContextDecorator):
    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False


class DP2ExternalFileHandler(FileSystemEventHandler):
    """Forward filesystem events to the Snakemake scheduler."""

    def __init__(self, notify):
        super().__init__()
        self.notify = notify

    def on_created(self, event):
        if not event.is_directory:
            if not getattr(self, "_logged_first_event", False):
                print(
                    f"[WATCHER] First file: {event.src_path}",
                    flush=True,
                )
                self._logged_first_event = True

            self.notify(event.src_path)

    def on_modified(self, event):
        if not event.is_directory:
            self.notify(event.src_path)

    def on_moved(self, event):
        if not event.is_directory:
            self.notify(event.dest_path)


class JobScheduler(JobSchedulerExecutorInterface):
    def __init__(
        self,
        workflow: Workflow,
        executor_plugin: ExecutorPlugin,
        scheduler: SchedulerBase,
        greedy_scheduler_settings: GreedySchedulerSettings,
    ):
        """Create a new instance of KnapsackJobScheduler."""
        self.workflow = workflow

        self._dp2_external_events = SimpleQueue()
        self._dp2_event_lock = threading.Lock()
        self._dp2_wakeup_pending = False
        self._dp2_external_observer = None
        self._dp2_external_matchers = []
        self._dp2_source_roots = set()

        self.dryrun = self.workflow.dryrun
        self.touch = self.workflow.touch
        self.quiet = self.workflow.output_settings.quiet
        self.keepgoing = self.workflow.execution_settings.keep_going
        self.running = set()
        self.failed = set()
        self.finished_jobs = 0
        self.greediness = self.workflow.scheduling_settings.greediness
        self.subsample = self.workflow.scheduling_settings.subsample
        self._tofinish = []
        self._toerror = []
        self._validated_jobs = set()
        self.handle_job_success = True
        self.update_resources = True
        self.print_progress = (
            not self.quiet or Quietness.PROGRESS not in self.quiet
        ) and not self.dryrun
        self.update_checkpoint_dependencies = not self.dryrun
        self.job_rate_limiter = (
            JobRateLimiter(self.workflow.scheduling_settings.max_jobs_per_timespan)
            if not (self.dryrun or self.touch)
            and self.workflow.scheduling_settings.max_jobs_per_timespan
            else None
        )

        self.global_resources = {
            name: (sys.maxsize if res is None else res)
            for name, res in workflow.global_resources.expand_items(
                constraints={},
                evaluate=None,
                expand_sized=False,
            )
            if not isinstance(res, str)
        }

        if workflow.global_resources["_nodes"].value is not None:
            # Do not restrict cores locally if nodes are used (i.e. in case of cluster/cloud submission).
            self.global_resources["_cores"] = sys.maxsize
        # register job count resource (always initially unrestricted)
        self.global_resources["_job_count"] = sys.maxsize

        self.resources = copy.copy(self.global_resources)

        self._open_jobs = threading.Semaphore(0)
        self._lock = threading.Lock()

        self._errors = False
        self._executor_error = None
        self._finished = False
        self._job_queue = None
        self._last_job_selection_empty = False
        self._last_update_queue_input_jobs = 0
        self.submit_callback = self._noop
        self.finish_callback = self._proceed
        self._run_performed = None
        self._input_sizes = {}

        if workflow.remote_execution_settings.immediate_submit:
            self.submit_callback = self._proceed
            self.finish_callback = self._noop

        self._local_executor = None

        if self.workflow.local_exec:
            self._executor = executor_plugin.executor(
                self.workflow,
                logger,
            )
        else:
            self._executor = executor_plugin.executor(
                self.workflow,
                logger,
            )
            self._local_executor = (
                ExecutorPluginRegistry()
                .get_plugin("local")
                .executor(
                    self.workflow,
                    logger,
                )
            )

        self._greedy_scheduler = (
            SchedulerPluginRegistry()
            .get_plugin("greedy")
            .scheduler(self.workflow.dag, greedy_scheduler_settings, logger)
        )

        # Choose job selector (greedy or ILP)
        self.job_selector_greedy = self._greedy_scheduler.select_jobs
        self._job_selector = scheduler.select_jobs
        self._scheduler = scheduler

        self._user_kill = None
        try:
            signal.signal(signal.SIGTERM, self.exit_gracefully)
        except ValueError:
            # If this fails, it is due to scheduler not being invoked in the main thread.
            # This can only happen with --gui, in which case it is fine for now.
            pass
        self._open_jobs.release()

    def _dp2_notify_external(self, path):
        """Called by the watcher thread.

        Never modifies the DAG directly.
        """
        path = os.path.normcase(os.path.abspath(path))

        if not hasattr(self, "_dp2_event_count"):
            self._dp2_event_count = 0

        self._dp2_event_count += 1

        if self._dp2_event_count % 10 == 0:
            print(
                f"[WATCHER] {time.perf_counter():.3f} events={self._dp2_event_count}",
                flush=True,
            )

        with self._dp2_event_lock:
            self._dp2_external_events.put(path)

            if not self._dp2_wakeup_pending:
                self._dp2_wakeup_pending = True
                self._open_jobs.release()

    def _dp2_drain_external_events(self):
        paths = set()

        with self._dp2_event_lock:
            while True:
                try:
                    paths.add(self._dp2_external_events.get_nowait())
                except Empty:
                    break

            self._dp2_wakeup_pending = False

        if not paths:
            return

        dag = self.workflow.dag
        waiting_before = len(dag._dp2_waiting_external)

        ready_paths = set()

        for path in paths:
            # Existing behavior: support external() without source_pattern.
            if path in dag._dp2_waiting_external:
                ready_paths.add(path)

            # New behavior: resolve timestamped raw files
            # and create normalized symbolic links.
            normalized_path = self._dp2_normalize_external_source(path)

            if normalized_path is not None:
                ready_paths.add(normalized_path)

        if ready_paths:
            dag._dp2_check_external_paths(ready_paths)

        waiting_after = len(dag._dp2_waiting_external)

        if not getattr(self, "_dp2_logged_first_batch", False):
            print(
                f"[SCHEDULER] First batch: "
                f"events={len(paths)}, "
                f"matched={len(ready_paths)}, "
                f"waiting_before={waiting_before}, "
                f"waiting_after={waiting_after}, "
                f"ready={len(dag.ready_jobs)}",
                flush=True,
            )
            self._dp2_logged_first_batch = True

    def _dp2_prepare_external_matchers(self):
        """Compile each distinct source template only once."""
        dag = self.workflow.dag

        self._dp2_external_matchers = []
        self._dp2_source_roots = set()

        seen = set()

        for info in dag._dp2_external_sources.values():
            source = dag._dp2_external_key(info["source_pattern"])
            normalized = dag._dp2_external_key(info["normalized_pattern"])

            key = (source, normalized)

            if key in seen:
                continue

            seen.add(key)

            # The source pattern may contain an unknown timestamp.
            regex = re.compile(regex_from_filepattern(source))

            # Identify the static directory prefix to watch.
            first_wildcard = WILDCARD_REGEX.search(source)

            if first_wildcard is None:
                root = os.path.dirname(source)
            else:
                prefix = source[: first_wildcard.start()]

                if prefix.endswith(os.sep):
                    root = os.path.normpath(prefix)
                else:
                    root = os.path.dirname(prefix)

            if not root:
                raise WorkflowError(f"Cannot determine watch root for {source}")

            self._dp2_source_roots.add(root)

            self._dp2_external_matchers.append((regex, normalized))

        logger.info(
            f"[EXTERNAL] Registered {len(self._dp2_external_matchers)} source templates"
        )

    def _dp2_normalize_external_source(self, raw_path):
        """Map a timestamped raw file to a waiting external input."""
        dag = self.workflow.dag
        raw_path = dag._dp2_external_key(raw_path)

        for regex, normalized_pattern in self._dp2_external_matchers:
            match = regex.fullmatch(raw_path)

            if match is None:
                continue

            normalized_path = apply_wildcards(
                normalized_pattern,
                match.groupdict(),
            )

            normalized_path = dag._dp2_external_key(normalized_path)

            # Ignore source files not required by the DAG.
            if normalized_path not in dag._dp2_waiting_external:
                continue

            if not os.path.isfile(raw_path):
                continue

            # A symlink already pointing at the same acquisition
            # is harmless, including on repeated filesystem events.
            if os.path.lexists(normalized_path):
                if os.path.islink(normalized_path) and os.path.realpath(
                    normalized_path
                ) == os.path.realpath(raw_path):
                    return normalized_path

                # Never silently replace the input of a job.
                raise WorkflowError(
                    "Conflicting external acquisition:\n"
                    f"  normalized: {normalized_path}\n"
                    f"  incoming:   {raw_path}\n"
                    "A different file already occupies the "
                    "normalized path."
                )

            os.makedirs(
                os.path.dirname(normalized_path),
                exist_ok=True,
            )

            try:
                # Creating a symlink is an atomic filesystem
                # operation: consumers see the complete link.
                os.symlink(raw_path, normalized_path)

            except FileExistsError:
                # Another process could have created it.
                if not (
                    os.path.islink(normalized_path)
                    and os.path.realpath(normalized_path) == os.path.realpath(raw_path)
                ):
                    raise

            return normalized_path

        return None

    def _dp2_start_external_watcher(self):
        """Watch normal external paths and timestamped source files."""
        dag = self.workflow.dag

        if not dag._dp2_waiting_external:
            return

        self._dp2_prepare_external_matchers()

        # Ordinary external inputs still need their own watcher.
        ordinary_roots = {
            os.path.dirname(path)
            for path in dag._dp2_waiting_external
            if path not in dag._dp2_external_sources
        }

        roots = ordinary_roots | self._dp2_source_roots

        # Avoid watching the same subtree more than once.
        watch_roots = []

        for root in sorted(roots, key=len):
            if not any(
                os.path.commonpath([root, parent]) == parent
                for parent in watch_roots
                if os.path.splitdrive(root)[0] == os.path.splitdrive(parent)[0]
            ):
                watch_roots.append(root)

        observer = Observer()

        for root in watch_roots:
            os.makedirs(root, exist_ok=True)

            observer.schedule(
                DP2ExternalFileHandler(self._dp2_notify_external),
                root,
                recursive=True,
            )

            logger.info(f"[EXTERNAL] Watching {root}")

        observer.start()

        self._dp2_external_observer = observer

        # First reconcile ordinary inputs that already exist.
        dag._dp2_check_external_paths(list(dag._dp2_waiting_external))

        # Reconcile timestamped source files already on disk.
        # This is needed for offline runs and restarts.
        reconciled = set()

        for root in self._dp2_source_roots:
            if not os.path.isdir(root):
                continue

            for directory, _, filenames in os.walk(root):
                for filename in filenames:
                    raw_path = os.path.join(directory, filename)

                    normalized = self._dp2_normalize_external_source(raw_path)

                    if normalized is not None:
                        reconciled.add(normalized)

        if reconciled:
            dag._dp2_check_external_paths(reconciled)

        logger.info(
            f"[EXTERNAL] Initial waiting files: {len(dag._dp2_waiting_external)}"
        )

    def _dp2_stop_external_watcher(self):
        observer = self._dp2_external_observer

        if observer is not None:
            observer.stop()
            observer.join()
            self._dp2_external_observer = None

    def executor_error_callback(self, exception):
        with self._lock:
            self._executor_error = exception
            # next scheduling round to catch and raise error
            self._open_jobs.release()

    @property
    def stats(self):
        return self._stats

    @property
    def open_jobs(self):
        """Return open jobs."""
        jobs = list(self.workflow.dag.ready_jobs)
        return jobs

    @property
    def remaining_jobs(self):
        """Return jobs to be scheduled including not yet ready ones."""
        return [
            job
            for job in self.workflow.dag.needrun_jobs()
            if job not in self.running
            and not self.workflow.dag.finished(job)
            and job not in self.failed
        ]

    async def update_input_sizes(self, jobs: Iterable[AbstractJob]):
        async def get_size(path: _IOFile):
            return path, await path.size() if await path.exists() else None

        paths = {path for job in jobs for path in job.input}
        if paths:
            self._input_sizes.update(
                await asyncio.gather(*[get_size(path) for path in paths])
            )

        if len(self._input_sizes) > 10000:
            for path in list(filterfalse(paths.__contains__, self._input_sizes)):
                del self._input_sizes[path]

    def schedule(self):
        """Schedule jobs that are ready, maximizing cpu usage."""
        try:
            print(
                f"[DP2 DEBUG] NEW SCHEDULER CODE LOADED, PID={os.getpid()}",
                flush=True,
            )
            self._dp2_start_external_watcher()

            while True:
                if self.workflow.dag.queue_input_jobs:
                    self.update_queue_input_jobs()
                # Allow Ctrl+C to interrupt the scheduler on Windows.
                if not self._open_jobs.acquire(timeout=0.5):
                    continue
                cycle_start = time.perf_counter()

                # obtain needrun and running jobs in a thread-safe way
                with self._lock:
                    self._finish_jobs()
                    self._error_jobs()

                    self._dp2_drain_external_events()

                    drain_s = time.perf_counter() - cycle_start

                    if drain_s > 0.1:
                        print(
                            f"[SCHEDULER] Event processing: {drain_s:.3f}s",
                            flush=True,
                        )

                    needrun = set(self.open_jobs)
                    if needrun and not getattr(self, "_dp2_logged_first_ready", False):
                        print(
                            f"[SCHEDULER] First ready jobs: {len(needrun)}",
                            flush=True,
                        )
                        self._dp2_logged_first_ready = True
                    running = list(self.running)
                    errors = self._errors
                    executor_error = self._executor_error
                    user_kill = self._user_kill

                # handle errors
                if user_kill or (not self.keepgoing and errors) or executor_error:
                    if user_kill == "graceful":
                        logger.info(
                            "Will exit after finishing currently running jobs (scheduler)."
                        )

                    if executor_error:
                        print_exception(executor_error, self.workflow.linemaps)

                    if executor_error or not running:
                        logger.info("Shutting down, this might take some time.")
                        self._executor.shutdown()
                        if not user_kill:
                            logger.error(_ERROR_MSG_FINAL)
                        return False
                    continue

                # all runnable jobs have finished, normal shutdown
                if (
                    not needrun
                    and (
                        not running
                        or self.workflow.remote_execution_settings.immediate_submit
                    )
                    and not self.workflow.dag.has_unfinished_queue_input_jobs()
                    and not self.workflow.dag._dp2_waiting_external
                ):
                    self._executor.shutdown()
                    if errors:
                        logger.error(_ERROR_MSG_FINAL)
                    # we still have unfinished jobs. this is not good. direct
                    # user to github issue
                    if self.remaining_jobs and not self.keepgoing:
                        logger.error(_ERROR_MSG_ISSUE_823)
                        logger.error(
                            "Remaining jobs:\n"
                            + "\n".join(
                                " - " + str(job) + ": " + ", ".join(job.output)
                                for job in self.remaining_jobs
                            )
                        )
                        return False
                    return not errors

                # continue if no new job needs to be executed
                if not needrun:
                    if self.workflow.dag.has_unfinished_queue_input_jobs():
                        logger.info("Waiting for queue input...")
                        self._schedule_reevalutation(
                            self.workflow.execution_settings.queue_input_wait_time
                        )

                    continue

                # select jobs by solving knapsack problem (omit with dryrun)
                if self.dryrun:
                    run = needrun
                else:
                    # Reset params and resources because they might still contain TBDs
                    # or old values from before files have been regenerated.
                    # Now, they can be recalculated as all input is present and up to date.
                    for job in needrun:
                        job.reset_params_and_resources()

                    logger.debug(f"Resources before job selection: {self.resources}")

                    # Subsample jobs to be run (to speedup solver)
                    n_total_needrun = len(needrun)
                    if self.subsample and n_total_needrun > self.subsample:
                        import random

                        needrun = set(random.sample(tuple(needrun), k=self.subsample))
                        logger.debug(
                            f"Ready subsampled jobs: {len(needrun)} (out of {n_total_needrun})"
                        )
                    else:
                        logger.debug(f"Ready jobs: {n_total_needrun}")

                    if not self._last_job_selection_empty:
                        logger.info("Select jobs to execute...")
                    t0 = time.perf_counter()
                    run = self.job_selector(needrun)
                    selection_s = time.perf_counter() - t0

                    if selection_s > 0.1:
                        print(
                            f"[SCHEDULER] Selection: {selection_s:.3f}s "
                            f"ready={len(needrun)} selected={len(run)}",
                            flush=True,
                        )
                    self._last_job_selection_empty = not run

                    logger.debug(f"Selected jobs: {len(run)}")
                    logger.debug(f"Resources after job selection: {self.resources}")

                # update running jobs
                with self._lock:
                    self.running.update(run)
                    # remove from ready_jobs
                    self.workflow.dag.register_running(set(run))

                if run:
                    if not self.dryrun:
                        logger.info(
                            f"Execute {len(run)} jobs...",
                            extra=dict(
                                event=LogEvent.JOB_STARTED, jobs=[j.jobid for j in run]
                            ),
                        )

                    # actually run jobs
                    local_runjobs = [job for job in run if job.is_local]
                    runjobs = [job for job in run if not job.is_local]
                    if local_runjobs:
                        if self.workflow.remote_execution_settings.immediate_submit:
                            logger.warning(
                                "The following local rules cannot run when the "
                                "--immediate-submit flag is specified. Skipping: "
                                f"{', '.join(j.name for j in local_runjobs)}."
                            )
                        else:
                            if (
                                not (self.dryrun or self.touch)
                                and not self.workflow.subprocess_exec
                            ):
                                # retrieve storage inputs for local jobs
                                self.workflow.async_run(
                                    self.workflow.dag.retrieve_storage_inputs(
                                        jobs=local_runjobs, also_missing_internal=True
                                    )
                                )

                            self.run(
                                local_runjobs,
                                executor=self._local_executor or self._executor,
                            )
                    if runjobs:
                        is_shared_fs = (
                            SharedFSUsage.STORAGE_LOCAL_COPIES
                            in self.workflow.storage_settings.shared_fs_usage
                        )
                        # TODO: there are plans to chain remote executors. In that case, we should
                        # reconsider this logic and decide where to download the storage inputs.
                        if not self.workflow.dryrun and (
                            (self.workflow.is_main_process and is_shared_fs)
                            or (not is_shared_fs and self.workflow.remote_exec)
                        ):
                            # Retrieve storage inputs for remote jobs, as storage local copies are handled
                            # via a shared filesystem.
                            # If local copies are not shared, they will be downloaded in the remote job.
                            self.workflow.async_run(
                                self.workflow.dag.retrieve_storage_inputs(
                                    jobs=runjobs, also_missing_internal=True
                                )
                            )
                        self.run(runjobs)

                if not self.dryrun:
                    if self._run_performed is None or self._run_performed:
                        if self.running:
                            logger.debug("Waiting for running jobs to complete.")
                        else:
                            logger.debug("Waiting for more resources.")
                    if self.job_rate_limiter is not None:
                        # need to reevaluate because after the timespan we can
                        # schedule more jobs again
                        self._schedule_reevalutation(self.job_rate_limiter.timespan)
        except (KeyboardInterrupt, SystemExit):
            logger.info(
                "Terminating processes on user request, this might take some time."
            )
            self._executor.cancel()
            return False
        except Exception as e:
            # Other exceptions should cause the executor to cancel the jobs
            # as well, so that no unmanaged jobs remain.
            self._executor.cancel()
            raise e
        finally:
            self._dp2_stop_external_watcher()

    def _schedule_reevalutation(self, delay: int) -> None:
        threading.Timer(
            delay,
            lambda: self._open_jobs.release(),
        ).start()

    def _finish_jobs(self):
        # must be called from within lock
        # clear the global tofinish such that parallel calls do not interfere

        # shortcut to "--immediate-submit" flag
        immediate_submit = self.workflow.remote_execution_settings.immediate_submit

        async def postprocess():
            for job in self._tofinish:
                # IMPORTANT: inside of this loop, there may be no calls that have
                # a complexity of at least the number of jobs.
                # Otherwise the function would be quadratic in the number of jobs.
                if not self.workflow.dryrun:
                    try:
                        if self.workflow.exec_mode == ExecMode.DEFAULT:
                            await job.postprocess(
                                store_in_storage=not self.touch,
                                handle_log=True,
                                handle_touch=not self.touch,
                                ignore_missing_output=self.touch or immediate_submit,
                            )
                        elif self.workflow.exec_mode == ExecMode.SUBPROCESS:
                            await job.postprocess(
                                store_in_storage=False,
                                handle_log=True,
                                handle_touch=True,
                                ignore_missing_output=immediate_submit,
                            )
                        else:
                            # remote job execution
                            await job.postprocess(
                                # storage upload will be done after all jobs of
                                # this remote job (e.g. in case of group) are finished
                                # DAG.store_storage_outputs()
                                store_in_storage=False,
                                handle_log=True,
                                handle_touch=True,
                                ignore_missing_output=immediate_submit,
                            )
                    except (RuleException, WorkflowError) as e:
                        # if an error occurs while processing job output,
                        # we do the same as in case of errors during execution
                        print_exception(e, self.workflow.linemaps)
                        await job.postprocess(
                            error=True, ignore_missing_output=immediate_submit
                        )
                        self._handle_error(job, postprocess_job=False)
                        continue

                if self.handle_job_success:
                    self.get_executor(job).handle_job_success(job)

                if self.update_resources:
                    # normal jobs have len=1, group jobs have len>1
                    self.finished_jobs += len(job)
                    self.running.remove(job)
                    self._free_resources(job)

                if self.print_progress:
                    if job.is_group():
                        for j in job:
                            logger.info(
                                f"Finished jobid: {j.jobid} (Rule: {j.rule.name})",
                                extra=dict(event=LogEvent.JOB_FINISHED, job_id=j.jobid),
                            )
                    else:
                        logger.info(
                            f"Finished jobid: {job.jobid} (Rule: {job.rule.name})",
                            extra=dict(event=LogEvent.JOB_FINISHED, job_id=job.jobid),
                        )
                    self.progress()

                await self.workflow.dag.finish(
                    job,
                    update_checkpoint_dependencies=self.update_checkpoint_dependencies,
                )

        self.workflow.async_run(postprocess())
        self._tofinish.clear()

    def update_queue_input_jobs(self):
        currtime = time.time()
        if (
            currtime - self._last_update_queue_input_jobs
            >= self.workflow.execution_settings.queue_input_wait_time
        ):
            self._last_update_queue_input_jobs = currtime
            self.workflow.async_run(self.workflow.dag.update_queue_input_jobs())

    def _error_jobs(self):
        # must be called from within lock
        for job in self._toerror:
            self._handle_error(job)
        self._toerror.clear()

    def run(self, jobs, executor=None):
        self._run_performed = True
        if executor is None:
            executor = self._executor
        executor.run_jobs(jobs)

    def get_executor(self, job):
        if job.is_local and self._local_executor is not None:
            return self._local_executor
        return self._executor

    def _noop(self, job):
        pass

    def _free_resources(self, job):
        for name, value in job.scheduler_resources.items():
            if name in self.resources and name != "_job_count":
                self.resources[name] += value

    def _proceed(self, job):
        """Do stuff after job is finished."""
        with self._lock:
            self._tofinish.append(job)

            if self.dryrun:
                if len(self.running) - len(self._tofinish) - len(self._toerror) <= 0:
                    # During dryrun, only release when all running jobs are done.
                    # This saves a lot of time, as self.open_jobs has to be
                    # evaluated less frequently.
                    self._open_jobs.release()
            else:
                # go on scheduling if there is any free core
                self._open_jobs.release()

    def error_callback(self, job):
        with self._lock:
            self._toerror.append(job)
            self._open_jobs.release()

    def _handle_error(self, job, postprocess_job: bool = True):
        """Clear jobs and stop the workflow.

        If Snakemake is configured to restart jobs then the job might have
        "restart_times" left and we just decrement and let the scheduler
        try to run the job again.
        """
        # must be called from within lock
        if postprocess_job and not self.workflow.dryrun:
            self.workflow.async_run(job.postprocess(error=True))
        self.get_executor(job).handle_job_error(job)
        self.running.remove(job)
        self._free_resources(job)
        # attempt starts counting from 1, but the first attempt is not
        # a restart, hence we subtract 1.
        if job.restart_times > job.attempt - 1:
            logger.info(f"Trying to restart job {self.workflow.dag.jobid(job)}.")
            job.attempt += 1
            # add job to those being ready again
            self.workflow.dag._ready_jobs.add(job)
        else:
            self._errors = True
            self.failed.add(job)

    def exit_gracefully(self, *args):
        with self._lock:
            self._user_kill = "graceful"
        self._open_jobs.release()

    def job_selector(self, jobs):
        for job in jobs:
            self.validate_job(job)

        self.workflow.async_run(self.update_input_sizes(jobs))

        def run_selector(job_selector) -> Sequence[AbstractJob]:
            with self._lock:
                if self.resources["_cores"] == 0:
                    return []
                selected = job_selector(
                    jobs, self.remaining_jobs, self.resources, self._input_sizes
                )
                if selected is None:
                    selected = self.job_selector_greedy(
                        jobs, self.remaining_jobs, self.resources, self._input_sizes
                    )
                self.update_available_resources(selected)
            return selected

        # get number of free jobs to submit
        if self.job_rate_limiter is None:
            # ensure that the job count is not restricted
            assert self.resources["_job_count"] == sys.maxsize, (
                f"Job count is {self.resources['_job_count']}, but should be {sys.maxsize}"
            )
            return run_selector(self._job_selector)
        n_free_jobs = self.job_rate_limiter.get_free_jobs()
        if n_free_jobs == 0:
            logger.info("Job rate limit reached, waiting for free slots.")
            return set()
        else:
            self.resources["_job_count"] = n_free_jobs
            selected = run_selector(self._job_selector)
            # update job rate limiter
            self.job_rate_limiter.register_jobs(len(selected))
            return selected

    def update_available_resources(self, selected_jobs):
        for name in self.global_resources:
            # _job_count is updated per JobRateLimiter before scheduling
            if name != "_job_count":
                self.resources[name] -= sum(
                    [job.scheduler_resources.get(name, 0) for job in selected_jobs]
                )

    def validate_job(self, job):
        if job in self._validated_jobs:
            return
        self._validated_jobs.add(job)

        for name, available in self.global_resources.items():
            assert isinstance(available, int), (
                f"Global resource {name}={available} is not an integer. "
                "This is likely a bug in Snakemake."
            )
            if isinstance(available, str):
                continue
            value = job.scheduler_resources.get(name, 0)
            if isinstance(value, str):
                raise WorkflowError(
                    f"Resource {name}={value} of rule {job.rule.name} is not an "
                    "integer but global resource is defined as integer."
                )
            if value > available:
                if name == "_cores":
                    name = "threads"
                raise WorkflowError(
                    f"Job needs {name}={value} but only {name}={available} "
                    "are available. This is likely because two "
                    "jobs are connected via a pipe or a service output and have to run "
                    "simultaneously. Consider providing more "
                    "resources (e.g. via --cores)."
                )

    def progress(self):
        """Display the progress."""
        logger.info(
            None,
            extra=dict(
                event=LogEvent.PROGRESS,
                done=self.finished_jobs,
                total=len(self.workflow.dag),
            ),
        )


class JobRateLimiter:
    def __init__(self, limit: MaxJobsPerTimespan):
        self._limit: MaxJobsPerTimespan = limit
        self._jobs = deque()
        logger.debug(
            f"Submitting maximum {self._limit.max_jobs} job(s) over {self._limit.timespan} second(s)."
        )

    @property
    def max_jobs(self) -> int:
        return self._limit.max_jobs

    @property
    def timespan(self) -> int:
        return self._limit.timespan

    def register_jobs(self, n_jobs: int):
        currtime = time.time()
        self._jobs.extend(repeat(currtime, n_jobs))

    def get_free_jobs(self):
        # get the index of the last element that is older than the timespan
        index = bisect(self._jobs, time.time() - self.timespan)
        # remove the first index elements from the deque
        for _ in range(index):
            self._jobs.popleft()
        n_free = max(self.max_jobs - len(self._jobs), 0)
        return n_free
