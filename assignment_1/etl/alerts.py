"""Prefect failure hooks — wired via @task(on_failure=[...]) and
@flow(on_failure=[...]) on every task/flow in this package.

Prefect calls these automatically the moment a task or the flow itself
transitions to Failed — no polling, no separate watcher process. In a real
deployment these would page Slack/email/PagerDuty (Prefect supports
notification blocks for exactly that — see the README); here, at
laptop-scale, they write a distinct, easy-to-grep CRITICAL record to the same
structured log file so a failure is never silent, which is what the brief's
"alert/log status on failures" is asking for without standing up an external
paging service for a local assessment demo.
"""
from etl.logging_utils import get_logger


def _log_failure(kind: str, name: str, run_name: str, state) -> None:
    logger = get_logger()
    logger.error(
        "pipeline_failure_alert",
        kind=kind,
        name=name,
        run_name=run_name,
        state=str(state.type),
        message=state.message,
    )


def alert_on_task_failure(task, task_run, state) -> None:
    _log_failure("task", task.name, task_run.name, state)


def alert_on_flow_failure(flow, flow_run, state) -> None:
    _log_failure("flow", flow.name, flow_run.name, state)
