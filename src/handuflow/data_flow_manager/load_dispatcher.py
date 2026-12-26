"""Load strategy dispatcher."""

from __future__ import annotations

from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from logging import Logger

from pyspark import inheritable_thread_target
from pyspark.sql import SparkSession

from ..platform.configurator import ConfigurationContext
from ..platform.configurator.dataclasses import OrchestrationConfiguration
from ..platform.exceptions import DataFlowError, DispatchErrors
from .dataclass.feed_load_result import FeedLoadResult
from .dataclass.load_manifest import LoadManifest
from .dataclass.load_plan import LoadPlan, LoadWave
from .dataclass.load_result import LoadResult
from .dataclass.plan_result import PlanResult
from .exceptions import LoadExecutionError
from .load_strategy import STRATEGIES
from .load_strategy.base import LoadStrategy


class LoadDispatcher:
    """Dispatches loads to the appropriate load strategy."""

    def __init__(self, context: ConfigurationContext) -> None:
        """Initialize the load strategy registry."""
        self._strategies: dict[str, type[LoadStrategy]] = dict(STRATEGIES)
        self._context = context
        # Kept while the plan runs, so that a run that is interrupted (which no exception
        # with results reports) still knows which targets were loaded.
        self.started: set[str] = set()
        self.finished: dict[str, FeedLoadResult] = {}

    @property
    def _logger(self) -> Logger:
        return self._context.logging.logger

    def dispatch_plan(self, plan: LoadPlan) -> PlanResult:
        """
        Dispatch a load plan wave by wave.

        Every feed of a wave runs to completion. If any feed of the wave failed,
        LoadExecutionError is raised with the results of all failed feeds and
        no later wave starts.
        """
        self._check_load_types(plan)

        plan_result = PlanResult(success=True)

        for wave in plan:
            self._logger.info(f"Dispatching wave {wave.index} with {len(wave)} feed(s)...")

            if wave.is_parallel:
                wave_results = self._run_parallel_wave(wave)
            else:
                wave_results = self._run_sequential_wave(wave)

            plan_result.results.extend(wave_results)

            failed = [result for result in wave_results if not result.success]
            if failed:
                cause = next((result.error for result in failed if result.error), None)
                raise LoadExecutionError(
                    failed_results=failed,
                    cause=cause,
                    completed_results=plan_result.results,
                    wave=wave.index,
                    feeds=[result.unique_identifier for result in failed],
                ) from cause

        return plan_result

    def _check_load_types(self, plan: LoadPlan) -> None:
        """Ensure every manifest of the plan has a registered strategy before loading."""
        for wave in plan:
            for manifest in wave:
                if manifest.load_type not in self._strategies:
                    raise DataFlowError(
                        DispatchErrors.UNSUPPORTED_LOAD_TYPE,
                        feed=manifest.feed_meta.unique_identifier,
                        load_type=manifest.load_type,
                    )

    def _run_sequential_wave(self, wave: LoadWave) -> list[FeedLoadResult]:
        """Execute all manifests in a wave sequentially."""
        return [self._run_feed(manifest, wave.index) for manifest in wave]

    def _run_parallel_wave(self, wave: LoadWave) -> list[FeedLoadResult]:
        """Execute all manifests in a wave concurrently and wait for all of them.

        At most [ORCHESTRATION] max_parallel_feeds feeds load at the same time; the others
        of the wave wait for a free thread. When the run is interrupted (KeyboardInterrupt,
        SystemExit) the feeds that still wait are not started.

        Each feed runs with the calling thread's Spark local properties (scheduler
        pool, job group, job description) and session tags, captured when the wave
        starts, exactly as a feed of a one-feed wave that runs in the calling
        thread. So fair-scheduler pools apply, and cancelling the caller's job
        group also cancels the Spark jobs of parallel feeds.
        """
        settings = getattr(self._context, "orchestration", None) or OrchestrationConfiguration()
        with ThreadPoolExecutor(
            max_workers=min(len(wave), settings.max_parallel_feeds),
            thread_name_prefix=f"handuflow-wave-{wave.index}",
        ) as executor:
            futures = [
                executor.submit(self._inheriting_spark_state(self._run_feed), manifest, wave.index)
                for manifest in wave
            ]
            try:
                return [future.result() for future in futures]
            except BaseException:
                # _run_feed reports every load failure in its result: this is an interrupt.
                executor.shutdown(wait=False, cancel_futures=True)
                raise

    def _inheriting_spark_state(
        self, target: Callable[[LoadManifest, int], FeedLoadResult]
    ) -> Callable[[LoadManifest, int], FeedLoadResult]:
        """Wrap a thread target so it runs with the caller's Spark thread state.

        PySpark only carries local properties into another thread through
        ``inheritable_thread_target`` (pinned-thread mode, the default; without
        it the wrapper changes nothing). Must be called in the calling thread.
        """
        spark_config = getattr(self._context, "spark_config", None)
        session = getattr(spark_config, "spark", None)
        if not isinstance(session, SparkSession):
            return target
        wrapped: Callable[[LoadManifest, int], FeedLoadResult] = inheritable_thread_target(session)(
            target
        )
        return wrapped

    def _run_feed(self, manifest: LoadManifest, wave_index: int) -> FeedLoadResult:
        """Execute a single feed manifest and note its result."""
        feed_id = manifest.feed_meta.unique_identifier
        self.started.add(feed_id)
        result = self.finished[feed_id] = self._execute(manifest, wave_index)
        return result

    def _execute(self, manifest: LoadManifest, wave_index: int) -> FeedLoadResult:
        """Execute a single feed manifest; never raises, failures go in the result."""
        feed_id: str = manifest.feed_meta.unique_identifier
        self._logger.info(f"[Wave {wave_index}] Starting feed: {feed_id}")

        started_at = datetime.now()
        try:
            strategy = self._strategies[manifest.load_type](
                load_manifest=manifest, configuration_context=self._context
            )
            result = strategy.execute()
        except Exception as error:  # noqa: BLE001 - reported in the wave's LoadExecutionError
            self._logger.error(
                f"[Wave {wave_index}] Feed failed: {feed_id}: {error!r}", exc_info=error
            )
            return FeedLoadResult(
                unique_identifier=feed_id,
                wave_index=wave_index,
                result=LoadResult(
                    success=False,
                    load_type=manifest.load_type,
                    started_at=started_at,
                    completed_at=datetime.now(),
                    error_message=str(error),
                ),
                error=error,
            )

        if not isinstance(result, LoadResult):
            # The strategy broke its contract (execute() -> LoadResult): nothing
            # says the load happened, so the feed failed and no later wave starts.
            error = TypeError(
                f"Strategy {type(strategy).__name__} for feed {feed_id} returned "
                f"{type(result).__name__}, not a LoadResult."
            )
            self._logger.error(f"[Wave {wave_index}] Feed failed: {feed_id}: {error}")
            return FeedLoadResult(
                unique_identifier=feed_id,
                wave_index=wave_index,
                result=LoadResult(
                    success=False,
                    load_type=manifest.load_type,
                    started_at=started_at,
                    completed_at=datetime.now(),
                    error_message=str(error),
                ),
                error=error,
            )

        if result.success:
            self._logger.info(f"[Wave {wave_index}] Feed succeeded: {feed_id}")
        else:
            self._logger.error(
                f"[Wave {wave_index}] Feed failed: {feed_id}: {result.error_message}"
            )

        return FeedLoadResult(unique_identifier=feed_id, wave_index=wave_index, result=result)
