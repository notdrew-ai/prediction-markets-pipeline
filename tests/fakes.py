"""A fake DB-API connection for warehouse tests: no network, no credentials."""

from __future__ import annotations


class FakeCursor:
    def __init__(self, connection):
        self.connection = connection
        self.description = None
        self._rows = []

    def __enter__(self):
        return self

    def __exit__(self, *exc_info):
        return False

    def execute(self, statement, parameters=None):
        self.connection.executed.append(statement)
        self.connection.parameters.append(parameters)
        for prefix, outcome in self.connection.responses:
            if statement.startswith(prefix):
                if isinstance(outcome, list):  # a sequence of outcomes; the last one repeats
                    outcome = outcome.pop(0) if len(outcome) > 1 else outcome[0]
                if isinstance(outcome, Exception):
                    raise outcome
                columns, rows = outcome
                self.description = [(name, "string") for name in columns]
                self._rows = rows
                return
        self.description, self._rows = None, []

    def fetchall(self):
        return self._rows


class FakeConnection:
    """Answers statements by prefix; records everything it was asked to run."""

    def __init__(self, responses=()):
        self.responses = list(responses)
        self.executed: list[str] = []
        self.parameters: list[dict | None] = []

    def __enter__(self):
        return self

    def __exit__(self, *exc_info):
        return False

    def cursor(self):
        return FakeCursor(self)
