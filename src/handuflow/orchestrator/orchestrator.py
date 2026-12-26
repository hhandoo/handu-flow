from dataclasses import replace

from pyspark.sql import SparkSession

from .. import __version__  # set in handuflow/__init__.py before this import
from ..data_flow_manager.load_manager import LoadManager
from ..data_quality import DataQualityManager
from ..data_quality.dataclass.result import CheckResult
from ..platform.configurator import SystemConfigurator
from ..platform.configurator.dataclasses.context import ConfigurationContext
from ..platform.exceptions import (
    DataFlowError,
    DataQualityError,
    DataQualityErrors,
    HanduflowError,
    LoadErrors,
    RestoreErrors,
)
from ..platform.storage import StorageProvider
from ..platform.validation import ValidationResult, ValidationRunner
from ..reporting import RunRecorder, write_report
from ..restore import RestoreCheck, RestoreEvent, RestoreManager, RestorePoint, RestoreResult
from .run_guard import RunGuard, open_run_guard
from .run_result import RunResult, RunStage


class Orchestrator:
    def __init__(
        self,
        spark_session: SparkSession,
        handu_flow_directory_path: str,
        *,
        storage_provider: StorageProvider | None = None,
    ):
        """``storage_provider`` reads the project folder and writes its logs and reports
        (default: the local file system)."""

        self.spark_session = spark_session
        self.handu_flow_directory_path = handu_flow_directory_path
        self.storage_provider = storage_provider
        self.run_id: str | None = None
        # Where the last run wrote its load report; also set when run() raised.
        self.report_path: str | None = None

    def run(self) -> RunResult:
        """Validate, run the pre-load checks, load, then run the post-load checks.

        A failed validation or a failed data quality check stops the run and is
        reported in the returned RunResult; nothing is loaded after a failed
        validation or pre-load check, and loads are not undone after a failed
        post-load check. An error raised while loading is logged and re-raised.

        After validation the run takes the lease on every target (C30; unless
        [LOAD_LEASE] enabled=false) and pins every source once (C18): the
        PRE_LOAD checks and the loads read the same source versions, and the
        POST_LOAD checks read each target at the version its load committed. A
        target another run holds past the wait budget stops the run with stage
        LOAD_LEASE and error code HF-LOAD-023; nothing is loaded. The leases are
        released after POST_LOAD, on every exit path.

        A check that cannot run raises a HanduflowError: an unexpected error is
        raised as DataQualityError HF-DATA-QUALITY-013 with the error as its cause.

        After a restore, runs are on hold: the run stops with stage RESTORE_HOLD and error
        code HF-RESTORE-001, and nothing is loaded. A run that loaded every feed records a
        restore point (unless [RESTORE] enabled=false); one that cannot be recorded is logged
        as an error and changes nothing else.

        Last, whatever the outcome, the run writes its load report to the outbound
        folder (unless [OUTBOUND] enabled=false). A report that cannot be written is
        logged as a warning and changes nothing else.
        """
        self.report_path = None
        config_context = self.__get_configuration_context()
        logger = config_context.logging.logger
        logger.info(
            f"Welcome to handu-flow [v{__version__}]: "
            "Framework for Lakehouse Orchestration and Workflows."
        )

        recorder = RunRecorder(config_context, __version__)
        try:
            result = self.__run_stages(config_context, recorder)
        except BaseException as error:
            self.report_path = write_report(recorder, None, error)
            raise
        self.report_path = write_report(recorder, result)
        result = replace(result, report_path=self.report_path)

        if result.success:
            logger.info(f"Thank you for using handu-flow [v{__version__}].")
        else:
            logger.error(
                "handu-flow run [%s] did not complete, stopped at stage [%s]: %s",
                result.run_id,
                result.stage,
                result.reason,
            )
        return result

    def __run_stages(
        self, config_context: ConfigurationContext, recorder: RunRecorder
    ) -> RunResult:
        logger = config_context.logging.logger

        logger.info("Performing system validation...")
        with recorder.stage("VALIDATION"):
            recorder.validation, all_passed = self.__run_validation(config_context)
        if not all_passed:
            logger.error(
                "System validation failed, please check the configuration and try again, "
                "terminating workflow."
            )
            code = next((r.error_code for r in recorder.validation if not r.passed), None)
            return replace(
                self.__failed(RunStage.VALIDATION, "System validation failed."), error_code=code
            )
        logger.info("System validation completed and no issues have been detected.")

        try:
            with recorder.stage("LOAD_LEASE"):
                guard = open_run_guard(
                    config_context,
                    DataQualityManager(config_context).feeds_with_checks("PRE_LOAD"),
                )
        except DataFlowError as error:
            if error.code != LoadErrors.TARGET_LEASE_HELD.code:
                logger.exception(
                    "Taking the target leases or pinning the sources failed, "
                    "terminating workflow: %s",
                    error,
                )
                raise
            return RunResult(
                run_id=self.run_id,
                success=False,
                stage=RunStage.LOAD_LEASE,
                reason=f"{error}; nothing was loaded.",
                error_code=error.code,
            )
        except Exception as error:
            logger.exception(
                "Taking the target leases or pinning the sources failed, terminating workflow: %s",
                error,
            )
            raise
        failure: BaseException | None = None
        try:
            # Asked while the run has the leases: a restore holds them until it has said so.
            with recorder.stage("RESTORE_HOLD"):
                try:
                    hold = RestoreManager(guard.context).hold()
                except Exception as error:
                    logger.exception(
                        "Whether runs are on hold cannot be told, terminating workflow: %s", error
                    )
                    raise
            if hold is not None:
                return replace(
                    self.__failed(RunStage.RESTORE_HOLD, f"{hold}; nothing was loaded."),
                    error_code=RestoreErrors.RUNS_ON_HOLD.code,
                )
            return self.__run_guarded_stages(guard, recorder)
        except BaseException as error:
            failure = error
            raise
        finally:
            # After POST_LOAD (or wherever the run stopped): stop the heartbeat and
            # release every lease, whatever the outcome.
            guard.close(failure)

    def __run_guarded_stages(self, guard: RunGuard, recorder: RunRecorder) -> RunResult:
        recorder.snapshot = guard.snapshot
        with recorder.stage("PRE_LOAD_CHECKS"):
            failed_checks = self.__run_pre_load_checks(guard, recorder)
        recorder.snapshot = guard.snapshot
        if failed_checks:
            return self.__failed(
                RunStage.PRE_LOAD_CHECKS,
                f"[{len(failed_checks)}] pre-load data quality check(s) failed, "
                "nothing was loaded.",
            )

        with recorder.stage("LOAD"):
            load_manager = LoadManager(config_context=guard.context)
            try:
                loaded = self.__load(guard.context, load_manager)
            finally:
                recorder.record_loads(getattr(load_manager, "dispatcher", None))
            guard.record_targets(loaded)

        with recorder.stage("POST_LOAD_CHECKS"):
            manager = DataQualityManager(guard.context)
            recorder.managers["POST_LOAD"] = manager
            failed_checks = self.__enforce_data_quality(guard.context, "POST_LOAD", manager)
        if failed_checks:
            result = self.__failed(
                RunStage.POST_LOAD_CHECKS,
                f"[{len(failed_checks)}] post-load data quality check(s) failed, "
                "the loads are not undone.",
            )
        else:
            result = RunResult(run_id=self.run_id, success=True, stage=RunStage.COMPLETED)
        return replace(
            result, restore_point_id=self.__record_restore_point(guard, len(failed_checks))
        )

    @staticmethod
    def __record_restore_point(guard: RunGuard, failed_checks: int) -> str | None:
        context = guard.context
        if not context.restore.enabled or not guard.manifests:
            return None
        try:
            point = RestoreManager(context).create_point(
                guard.manifests, guard.leases, failed_checks
            )
        except Exception as error:  # noqa: BLE001 - the loads are done and stay so
            context.logging.logger.error(
                "No restore point was recorded for this run; the loads are not affected: %s",
                error,
            )
            return None
        return point.restore_point_id

    # -------------------------------------------------------------- restore points

    def list_restore_points(self) -> list[RestorePoint]:
        """The restore points of this system, newest first."""

        return self.__restores().points()

    def validate_restore_point(self, restore_point_id: str) -> RestoreCheck:
        """Whether a restore point can still be restored, and why not. Changes nothing."""

        return self.__restores().check(restore_point_id)

    def restore(self, restore_point_id: str, *, initiated_by: str | None = None) -> RestoreResult:
        """Put the target of every feed back to its state in the restore point.

        Every table is checked before the first one is changed. When one cannot be restored,
        the others are put back and RestoreError HF-RESTORE-004 is raised. Afterwards runs
        load nothing until release_restore_hold(). Call it again after an interrupted restore.
        """

        return self.__restores().restore(restore_point_id, initiated_by)

    def undo_restore(self, *, initiated_by: str | None = None) -> RestoreResult:
        """Put every table back to its state before the last restore, finished or not.

        Possible until the hold is released.
        """

        return self.__restores().undo(initiated_by)

    def release_restore_hold(self, *, released_by: str | None = None, force: bool = False) -> bool:
        """Let runs load again after a restore; False when they were not on hold.

        ``force`` also releases it when the last restore did not finish.
        """

        return self.__restores().release_hold(released_by, force)

    def restore_history(self) -> list[RestoreEvent]:
        """Every event of every restore of this system, oldest first."""

        return self.__restores().history()

    def __restores(self) -> RestoreManager:
        return RestoreManager(self.__get_configuration_context())

    def __failed(self, stage: RunStage, reason: str) -> RunResult:
        return RunResult(run_id=self.run_id, success=False, stage=stage, reason=reason)

    @staticmethod
    def __run_validation(
        configuration_context: ConfigurationContext,
    ) -> tuple[list[ValidationResult], bool]:
        validation_runner = ValidationRunner(configuration_context)
        results = validation_runner.run()
        return results, all(result.passed for result in results)

    def __get_configuration_context(self) -> ConfigurationContext:
        configuration = SystemConfigurator(self.handu_flow_directory_path, self.spark_session)
        if self.storage_provider is not None:
            configuration.set_storage_provider(self.storage_provider)
        configuration.configure()
        self.run_id = configuration.run_id
        return configuration.get_configuration_context()

    @classmethod
    def __run_pre_load_checks(cls, guard: RunGuard, recorder: RunRecorder) -> list[CheckResult]:
        """Run the PRE_LOAD checks on the pinned sources; return the failed ones.

        The manager pins a source again when a custom_check found it moved; the
        loads then use those new pins.
        """
        manager = DataQualityManager(guard.context)
        recorder.managers["PRE_LOAD"] = manager
        failed_checks = cls.__enforce_data_quality(guard.context, "PRE_LOAD", manager)
        guard.adopt_snapshot(manager.run_snapshot)
        return failed_checks

    @staticmethod
    def __enforce_data_quality(
        configuration_context: ConfigurationContext,
        run_type: str,
        manager: DataQualityManager | None = None,
    ) -> list[CheckResult]:
        """Run the run_type checks; log each failed one at ERROR and return them.

        ``manager`` is the DataQualityManager to run them with (a new one when
        None); the PRE_LOAD caller passes its own to adopt its run snapshot.

        A check that cannot run is not a failed check: its HanduflowError is
        re-raised, and any other error (for example a Spark task failure) is raised
        as DataQualityError CHECK_EXECUTION_FAILED with the error as its cause.
        """
        logger = configuration_context.logging.logger
        if manager is None:
            manager = DataQualityManager(configuration_context)
        try:
            results = manager.run(run_type)
        except HanduflowError:
            raise
        except Exception as error:
            logger.exception(
                "[%s] data quality checks could not run, terminating workflow: %s",
                run_type,
                error,
            )
            raise DataQualityError(
                DataQualityErrors.CHECK_EXECUTION_FAILED, cause=error, run_type=run_type
            ) from error

        failed_checks = [result for result in results if not result.is_passed]
        for result in failed_checks:
            logger.error(
                "[%s] data quality check failed: group [%s], check [%s], table [%s], "
                "column [%s]: [%d] of [%d] row(s) failed (%.2f%%, threshold %.2f%%).",
                run_type,
                result.check_group_identifier,
                result.check_name,
                result.table_name,
                result.column,
                result.failed_rows,
                result.total_rows,
                result.fail_pct,
                result.threshold_pct,
            )
        return failed_checks

    @staticmethod
    def __load(configuration_context: ConfigurationContext, manager: LoadManager) -> object:
        try:
            return manager.dispatch_load()
        except Exception as error:
            configuration_context.logging.logger.exception(
                "Loading failed, terminating workflow: %s", error
            )
            raise
