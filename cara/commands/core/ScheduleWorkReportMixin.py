"""What ``schedule:work`` prints.

Composed by :class:`ScheduleWorkCommand`, which runs the scheduler.
"""

from __future__ import annotations

import time
from typing import Any

from cara.configuration import config as global_config


class ScheduleWorkReportMixin:
    """The console lines of ``schedule:work``: its config, its jobs, its run."""

    def _show_config(self, scheduler_config: dict[str, Any]):
        """Display scheduler configuration in ServeCommand style."""
        self.console.print("[bold #e5c07b]┌─ Configuration[/bold #e5c07b]")

        # Driver info
        self.console.print(
            f"[#e5c07b]│[/#e5c07b] [white]Driver:[/white] [bold white]{scheduler_config['driver_name'].upper()}[/bold white]"
        )

        # Run mode
        run_mode = "Once" if scheduler_config["run_once"] else "Continuous"
        mode_color = "#e5c07b" if scheduler_config["run_once"] else "#30e047"
        self.console.print(
            f"[#e5c07b]│[/#e5c07b] [white]Run Mode:[/white] [{mode_color}]{run_mode}[/{mode_color}]"
        )

        # Statistics
        self.console.print(
            f"[#e5c07b]│[/#e5c07b] [white]Statistics:[/white] [{'#30e047' if scheduler_config['show_stats'] else '#E21102'}]{'✓' if scheduler_config['show_stats'] else '×'}[/{'#30e047' if scheduler_config['show_stats'] else '#E21102'}]"
        )

        # Auto-reload status (default: enabled in development)

        auto_reload = self.option("reload") or global_config("app.debug", True)
        self.console.print(
            f"[#e5c07b]│[/#e5c07b] [white]Auto-reload:[/white] [{'#30e047' if auto_reload else '#E21102'}]{'✓' if auto_reload else '×'}[/{'#30e047' if auto_reload else '#E21102'}]"
        )

        self.console.print("[#e5c07b]└─[/#e5c07b]")
        self.console.print()

    def _describe_schedule(self, spec: dict[str, Any]) -> str:
        """Create human-readable schedule description."""
        schedule_type = spec["type"]
        args = spec.get("args", ())
        kwargs = spec.get("kwargs", {})
        tz = kwargs.get("timezone", "")
        tz_str = f" ({tz})" if tz else ""

        if schedule_type == "cron":
            expr = args[0] if args else kwargs.get("expression", "")
            return f"Cron: {expr}{tz_str}"
        elif schedule_type == "daily":
            hour = kwargs.get("hour", 0)
            minute = kwargs.get("minute", 0)
            return f"Daily at {hour:02d}:{minute:02d}{tz_str}"
        elif schedule_type == "hourly":
            minute = kwargs.get("minute", 0)
            return f"Hourly at :{minute:02d}{tz_str}"
        elif schedule_type == "interval":
            parts = []
            if kwargs.get("hours"):
                parts.append(f"{kwargs['hours']}h")
            if kwargs.get("minutes"):
                parts.append(f"{kwargs['minutes']}m")
            if kwargs.get("seconds"):
                parts.append(f"{kwargs['seconds']}s")
            interval = " ".join(parts) if parts else "0s"
            return f"Every {interval}{tz_str}"
        elif schedule_type == "weekly":
            day = args[0] if args else "?"
            hour = kwargs.get("hour", 0)
            minute = kwargs.get("minute", 0)
            return f"Weekly {day} at {hour:02d}:{minute:02d}{tz_str}"
        else:
            return schedule_type

    def _show_jobs(self, job_entries: list[dict[str, Any]]):
        """Display registered jobs in ServeCommand style."""
        self.console.print("[bold #e5c07b]┌─ Scheduled Jobs[/bold #e5c07b]")

        for i, job in enumerate(job_entries[:5], 1):  # Show first 5
            job_type_color = "#30e047" if job["type"] == "command" else "#e5c07b"
            self.console.print(
                f"[#e5c07b]│[/#e5c07b]   [white]{i}.[/white] [{job_type_color}]{job['name']}[/{job_type_color}] [dim]({job['schedule']})[/dim]"
            )

        if len(job_entries) > 5:
            self.console.print(
                f"[#e5c07b]│[/#e5c07b]   [dim]... and {len(job_entries) - 5} more jobs[/dim]"
            )

        self.console.print("[#e5c07b]└─[/#e5c07b]")
        self.console.print()

    def _show_scheduler_status(self):
        """Display scheduler status in ServeCommand style."""
        self.console.print("[bold #e5c07b]┌─ Scheduler Status[/bold #e5c07b]")
        self.console.print(
            "[#e5c07b]│[/#e5c07b] [white]Status:[/white] [#30e047]✓ Active - Processing scheduled tasks[/#30e047]"
        )
        self.console.print("[#e5c07b]└─[/#e5c07b]")
        self.console.print()

        # Simple ready message
        self.console.print("[dim]Press Ctrl+C to stop the scheduler[/dim]")
        self.console.print()

    def _show_final_stats(self):
        """Show final scheduler statistics."""
        if not hasattr(self, "start_time") or not self.start_time:
            return

        runtime_seconds = int(time.time() - self.start_time)
        hours, remainder = divmod(runtime_seconds, 3600)
        minutes, seconds = divmod(remainder, 60)
        runtime = f"{hours:02d}:{minutes:02d}:{seconds:02d}"

        self.console.print()
        self.console.print("[bold #e5c07b]📊 Final Scheduler Statistics:[/bold #e5c07b]")
        self.console.print(f"   Runtime: {runtime}")
        self.console.print(f"   Tasks Executed: {getattr(self, 'tasks_executed', 0)}")
        self.console.print()
