"""Stage tracker shared by the scenario runners.

Every stage is entered *before* its work, so the failure path always has a
non-empty stage name.  The tracker also keeps the ordered history, which the
failure handler writes to the detail log: the last stage is the failing one,
the prefix is the path that already succeeded (useful when a pod never
starts).
"""


class StageError(RuntimeError):
    """Invalid stage transition (empty name / no tracker)."""


class StageTracker:
    def __init__(self, initial="init"):
        if not initial:
            raise StageError("initial stage must be non-empty")
        self._current = initial
        self._history = [initial]

    @property
    def current(self):
        return self._current

    @property
    def history(self):
        return tuple(self._history)

    def enter(self, stage):
        """Set the current stage and return it (raises on empty/None)."""
        if not isinstance(stage, str) or not stage.strip():
            raise StageError("stage name must be a non-empty string")
        self._current = stage
        self._history.append(stage)
        return stage
