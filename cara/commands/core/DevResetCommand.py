"""Template for a development-environment reset: caches, queues, workers, data.

Starting a clean run on a dev box is a fixed sequence — stop the workers, drop
the idempotency cache, empty the broker, then (only if asked) wipe data —
and getting the ORDER wrong is what makes a "reset" produce results that are
still contaminated. Flushing the cache while a worker is still consuming
re-populates it; truncating tables while messages are queued leaves jobs
referencing rows that no longer exist. That sequence, the flag surface, the
confirmation gate and the local-only refusal are the same for any application,
so they live here.

What is NOT here, deliberately: the SQL. ``_truncate()`` is abstract and the
application owns it outright. Truncate policy is the one part of a reset that
is irreversibly destructive and product-negotiated — which tables are
operational, which hold identity and credentials, whether the statement may
CASCADE (it usually must not: ``TRUNCATE ... CASCADE`` empties every table with
a foreign key into the listed set, regardless of row contents or ON DELETE
actions). A framework that emitted that statement would be choosing, on the
application's behalf, what a mistake costs. It never gets to.

Subclasses supply: a ``name``, ``queue_names()``, and ``_truncate()``. They may
override ``dlx_queue_names()``, ``canonical_dlx()``, ``db_confirm_message()``,
``_extra_cache_steps()`` and ``_extra_db_steps()``. ``--kill-workers`` and
``--dlx`` run only when the application names its own command for them
(``worker_stop_process()``, ``topology_rebuild_process()``): the framework
neither pattern-kills processes nor declares queues on an application's behalf.

Every step succeeds or raises. A step that fails stops the reset before the
next one: a ``--db`` wipe after a purge that never reached the broker left
the old messages to run against new rows that reuse the old ids.

This class has no ``name`` and is never decorated, so command discovery cannot
register it: only the application's concrete subclass reaches the CLI.
"""

from __future__ import annotations

from typing import Any

from cara.commands.CommandBase import CommandBase
from cara.configuration import (
    config,
    configured_local_database_refusal,
    local_environment_refusal,
)
from cara.facades import Cache, Log
from cara.queues import DEAD_LETTER_EXCHANGE, DEAD_LETTER_QUEUE
from cara.support import Process

try:
    import pika
except ImportError:  # pragma: no cover - exercised only without the extra
    pika = None  # type: ignore[assignment]

#: AMQP reply code of a queue the broker does not have.
_NOT_FOUND = 404


class DevResetCommand(CommandBase):
    """Reset development state; the application owns the destructive half."""

    help = "Flush caches + purge queues + optionally truncate operational tables"
    _cli_options = [
        {
            "name": "--db",
            "help": "Also TRUNCATE operational tables (destructive; default: off)",
            "is_flag": True,
        },
        {
            "name": "--keep-queues",
            "help": "Skip AMQP purge (keeps in-flight jobs)",
            "is_flag": True,
        },
        {
            "name": "--keep-cache",
            "help": "Skip cache flush (keeps idempotency keys)",
            "is_flag": True,
        },
        {
            "name": "--dlx",
            "help": "Drop the canonical queues and re-declare them with canonical args",
            "is_flag": True,
        },
        {
            "name": "--kill-workers",
            "help": "Also stop this checkout's worker processes first",
            "is_flag": True,
        },
        {
            "name": "--yes",
            "help": "Skip the confirmation prompt for --db",
            "is_flag": True,
        },
    ]

    #: Wall-clock seconds the application's stop / rebuild command may take.
    PROCESS_TIMEOUT_SECONDS: int = 600

    #: ``APP_ENV`` values beyond ``LOCAL_ENVIRONMENTS`` a product explicitly
    #: allows (e.g. a CI lane on a throwaway database). Empty by default: the
    #: refusal is a WHITELIST, so staging, preprod, a typo or an unset value
    #: are refused as firmly as production.
    EXTRA_RESET_ENVIRONMENTS: tuple[str, ...] = ()

    # ── the sequence ──────────────────────────────────────────────────
    def handle(
        self,
        db: bool = False,
        keep_queues: bool = False,
        keep_cache: bool = False,
        dlx: bool = False,
        kill_workers: bool = False,
        yes: bool = False,
    ) -> int:
        steps_run: list[str] = []

        # Every step below is destructive somewhere: a cache flush drops
        # idempotency keys, a purge drops in-flight jobs. The whole command is
        # a developer tool, so it runs only in a whitelisted environment; the
        # database wipe additionally requires a database on this machine.
        refusal = self.environment_refusal()
        if refusal is not None:
            self.error(f"Refusing dev:reset: {refusal}.")
            return 1
        if db:
            refusal = self.database_refusal()
            if refusal is not None:
                self.error(
                    f"Refusing to TRUNCATE operational tables: {refusal}. "
                    "--db runs only against a local database in a local APP_ENV."
                )
                return 1
            # Confirm BEFORE any step: a ``--db`` run without ``--yes`` used
            # to flush the cache and purge the queues and only then stop.
            if not yes:
                self.warning(self.db_confirm_message())
                return 1
        # Both flags need the application's own command; refused before any
        # step, so a run never stops half-way for want of one.
        if kill_workers and self.worker_stop_process() is None:
            self.error(
                "Refusing dev:reset --kill-workers: this application names no "
                "command that stops exactly its own workers."
            )
            return 1
        if dlx and self.topology_rebuild_process() is None:
            self.error(
                "Refusing dev:reset --dlx: this application names no command "
                "that re-declares the queues --dlx deletes."
            )
            return 1

        # Workers first: anything below is undone by a live consumer. Each
        # step raises on failure, so nothing after a failed step runs.
        if kill_workers:
            self._kill_workers()
            steps_run.append("workers stopped")

        if not keep_cache:
            self._flush_cache()
            steps_run.append("cache flushed")

        if not keep_queues:
            self._purge_queues()
            steps_run.append("queues purged")

        if dlx:
            self._rebuild_dlx_queues()
            steps_run.append("queues re-declared")

        if db:
            steps_run.extend(self._run_db_steps())

        self.info(f"✓ Reset complete — {', '.join(steps_run) or 'noop'}")
        return 0

    # ── refusals ──────────────────────────────────────────────────────
    def environment_refusal(self) -> str | None:
        """Why this process's ``APP_ENV`` may not run a reset, or ``None``.

        The host is irrelevant until ``--db`` asks for a wipe.
        """
        return local_environment_refusal(
            app_env=config("app.env", ""),
            extra_environments=self.EXTRA_RESET_ENVIRONMENTS,
        )

    def database_refusal(self) -> str | None:
        """Why ``--db`` may not wipe the configured database, or ``None``.

        Whitelist on both axes: a local ``APP_ENV`` AND the default
        connection's host on this machine. ``--yes`` never talks past it.
        """
        return configured_local_database_refusal(
            config, extra_environments=self.EXTRA_RESET_ENVIRONMENTS
        )

    # ── application seams ─────────────────────────────────────────────
    def queue_names(self) -> set[str]:
        """Every queue ``--keep-queues`` would otherwise leave full."""
        raise NotImplementedError

    def dlx_queue_names(self) -> set[str]:
        """Queues ``--dlx`` drops before ``topology_rebuild_process`` re-declares them."""
        return set(self.queue_names())

    def worker_stop_process(self) -> Process | None:
        """The application's command that stops exactly its own workers.

        It must match each worker by its exact argv and working directory and
        fail (non-zero) when one survives. ``None`` (the default) refuses
        ``--kill-workers``: the framework's former ``pkill -f queue:work`` was
        machine-wide (every worktree, every product on the host) and missed
        any role it had no pattern for.
        """
        return None

    def topology_rebuild_process(self) -> Process | None:
        """The application's command that re-declares the queues ``--dlx`` deletes.

        Its topology reconciler, under the broker identity allowed to declare.
        Nothing at runtime re-declares a deleted queue (publishers and workers
        declare passively), so ``None`` (the default) refuses ``--dlx``.
        """
        return None

    def canonical_dlx(self) -> str:
        """The dead-letter exchange name reported after a ``--dlx`` rebuild."""

        return DEAD_LETTER_EXCHANGE

    def db_confirm_message(self) -> str:
        """The warning shown when ``--db`` is given without ``--yes``."""
        return "--db will TRUNCATE operational tables. Rerun with --yes to proceed."

    def truncate_label(self) -> str:
        """Summary label reported once ``_truncate`` has run."""
        return "tables truncated"

    def _truncate(self) -> None:
        """Wipe the application's operational tables.

        Owned by the application in full: the framework never chooses the
        statement, the table list, or whether it may CASCADE.
        """
        raise NotImplementedError

    def _extra_cache_steps(self) -> None:
        """Application caches that are not the framework cache store."""

    def _pre_db_steps(self) -> list[str]:
        """Cleanup that must happen BEFORE the tables are wiped.

        Returns the step labels to report.
        """
        return []

    def _extra_db_steps(self) -> list[str]:
        """Post-truncate cleanup (search indexes, payload directories).

        Returns the step labels to report.
        """
        return []

    # ── step implementations ──────────────────────────────────────────
    def _run_db_steps(self) -> list[str]:
        before = self._pre_db_steps()
        self._truncate()
        return [*before, self.truncate_label(), *self._extra_db_steps()]

    def _flush_cache(self) -> None:
        """Flush the cache store so idempotency keys cannot leak across runs.

        A failed flush raises. It used to fall back to a raw ``FLUSHDB`` whose
        own failure was only a warning, and the run reported "cache flushed".
        """
        Cache.flush()
        self.line("  • Cache.flush() OK")
        self._extra_cache_steps()

    def _purge_queues(self) -> None:
        """Empty every queue the application declares, and the dead-letter queue.

        A management connection rather than a shelled-out broker CLI, so this
        never depends on what is on PATH. A queue the broker does not have
        holds nothing to purge; any other refusal raises.
        """
        connection = self._open_broker(
            "the queues were not purged",
            "Start the broker and run dev:reset, or dev:reset --keep-queues to "
            "leave the queues as they are.",
        )
        try:
            channel = connection.channel()
            queue_names = set(self.queue_names()) | {DEAD_LETTER_QUEUE}
            purged = 0
            for name in sorted(queue_names):
                try:
                    channel.queue_purge(queue=name)
                    purged += 1
                except pika.exceptions.ChannelClosedByBroker as exc:
                    if exc.reply_code != _NOT_FOUND:
                        raise
                    channel = connection.channel()  # the 404 closed the channel
            self.line(f"  • queues purged: {purged}/{len(queue_names)}")
        finally:
            self._close_broker(connection)

    def _rebuild_dlx_queues(self) -> None:
        """Drop the canonical queues and re-declare them with canonical args.

        Fixes ``PRECONDITION_FAILED - inequivalent arg`` after a topology
        change. Loses in-flight messages, which is why it is opt-in. The
        re-declare is the application's topology command: nothing at runtime
        declares a deleted queue again.
        """
        connection = self._open_broker(
            "the queues were not dropped or re-declared",
            "Start the broker and run dev:reset --dlx.",
        )
        try:
            dropped = 0
            for name in sorted(self.dlx_queue_names()):
                channel = connection.channel()
                try:
                    channel.queue_delete(queue=name, if_unused=False, if_empty=False)
                    dropped += 1
                except pika.exceptions.ChannelClosedByBroker as exc:
                    if exc.reply_code != _NOT_FOUND:
                        raise
            self.line(f"  • queues dropped: {dropped}")
        finally:
            self._close_broker(connection)
        self._run_application_process(self.topology_rebuild_process())
        self.line(f"  • queues re-declared (canonical DLX: {self.canonical_dlx()})")

    def _kill_workers(self) -> None:
        """Stop exactly this application's workers through its own command."""
        self._run_application_process(self.worker_stop_process())
        self.line("  • workers stopped")

    def _run_application_process(self, process: Process) -> None:
        """Run an application command; its output is shown, a failure raises."""
        result = process.timeout(self.PROCESS_TIMEOUT_SECONDS).must_run()
        for row in result.output().splitlines():
            self.line(f"    {row}")

    # ── broker plumbing ───────────────────────────────────────────────
    def _open_broker(self, not_done: str, remedy: str) -> Any:
        """A management connection; no broker is a failed step, not a skip.

        The error says what this step did not do and how to finish it, and
        nothing about the steps around it: ``handle()`` is also the tail of
        other commands (``dev:snapshot restore`` runs it after its own
        restore), where a flag of this command or "nothing ran" would be
        wrong.
        """
        if pika is None:  # pragma: no cover - exercised only without the extra
            raise RuntimeError(
                f"dev:reset needs pika to reach the broker: {not_done}. {remedy}"
            )
        try:
            return pika.BlockingConnection(self._pika_params())
        except pika.exceptions.AMQPConnectionError as exc:
            raise RuntimeError(
                f"AMQP connect failed ({exc!r}): {not_done}. {remedy}"
            ) from exc

    @staticmethod
    def _close_broker(connection: Any) -> None:
        try:
            connection.close()
        except Exception as exc:  # teardown must not mask the run
            Log.warning("AMQP connection close failed: %s", exc, category="reset")

    def _pika_params(self) -> Any:
        credentials = pika.PlainCredentials(
            config("queue.drivers.amqp.username", "guest"),
            config("queue.drivers.amqp.password", "guest"),
        )
        return pika.ConnectionParameters(
            host=config("queue.drivers.amqp.host", "localhost"),
            port=int(config("queue.drivers.amqp.port", 5672)),
            virtual_host=config("queue.drivers.amqp.vhost", "/"),
            credentials=credentials,
            heartbeat=30,
            socket_timeout=10,
        )
