"""Domain errors used by the consistency state machine."""

from __future__ import annotations


class VPAError(RuntimeError):
    code = "vpa_error"


class StaleStateError(VPAError):
    code = "stale_state"

    def __init__(self, message: str, *, expected_epoch: int | None = None, actual_epoch: int | None = None):
        super().__init__(message)
        self.expected_epoch = expected_epoch
        self.actual_epoch = actual_epoch


class ConstraintError(VPAError):
    code = "constraint_violation"


class ResizeTransactionError(VPAError):
    code = "resize_transaction_failed"


class SchedulingError(VPAError):
    code = "scheduling_failed"
