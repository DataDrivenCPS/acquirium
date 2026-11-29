"""Calculation source that tests can pin when their focus is the app plan."""


def mean(frame, context):
    return {"mean": frame["value"].mean()}


def total(frame, context):
    values = frame["value"].drop_nulls()
    return {"total": None if values.is_empty() else values.sum()}
