"""Small helpers used by every part of the project.   (Owner: Member 1)"""
import re
from datetime import datetime, timezone

from flask import request
from werkzeug.exceptions import RequestEntityTooLarge

API = "/api/v1"

EVENT_TYPES = ("KICKOFF", "GOAL", "YELLOW_CARD", "RED_CARD", "HALF_TIME", "SECOND_HALF", "FULL_TIME", "SCORE_UPDATE")
# event type -> the match status it sets
STATUS_OF = {"KICKOFF": "LIVE", "HALF_TIME": "HALF_TIME", "SECOND_HALF": "LIVE", "FULL_TIME": "FINISHED"}
SCORE_RE = re.compile(r"[0-9]{1,3}-[0-9]{1,3}")          # use it with fullmatch()
MAX_BIGINT = 2 ** 63 - 1                                   # the biggest number a BIGINT column can hold


def is_bigint(value, low=0):
    return isinstance(value, int) and not isinstance(value, bool) and low <= value <= MAX_BIGINT


def is_text(value, max_length):
    """A string PostgreSQL can store in VARCHAR(max_length)."""
    if not isinstance(value, str) or not 1 <= len(value) <= max_length or "\x00" in value:
        return False
    try:
        value.encode("utf-8")                              # rejects broken characters like "\ud800"
    except UnicodeEncodeError:
        return False
    return True


class ApiError(Exception):
    """Raise this anywhere; the error handler turns it into the JSON error format."""

    def __init__(self, status, code, message=""):
        super().__init__(message or code)
        self.status = status
        self.code = code
        self.message = message or code


class BusError(Exception):
    """Kafka could not take the events (the API answers 503)."""


# ---------------------------------------------------------------- time
def parse_time(value):
    """ISO 8601 string -> datetime in UTC. No timezone means UTC. Raises ValueError."""
    if not isinstance(value, str):
        raise ValueError("not a string")
    text = value.strip()
    if text[-1:] in ("Z", "z"):
        text = text[:-1] + "+00:00"
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    try:
        return dt.astimezone(timezone.utc)
    except OverflowError:                                  # e.g. 0001-01-01T00:00:00+02:00
        raise ValueError("time is out of range")


def fmt_start(dt):
    """start_time is shown without suffix:  2025-02-01T20:00:00"""
    return dt.strftime("%Y-%m-%dT%H:%M:%S")


def fmt_z(dt):
    """updated_at and event ts are shown with Z:  2025-02-01T20:00:00Z"""
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def now_z():
    return fmt_z(datetime.now(timezone.utc))


# ---------------------------------------------------------------- request helpers
def json_body():
    try:
        data = request.get_json(force=True)
    except RequestEntityTooLarge:
        raise                                              # stays 413, not INVALID_JSON
    except Exception:
        raise ApiError(400, "INVALID_JSON", "body is not valid JSON")
    if not isinstance(data, dict):
        raise ApiError(400, "INVALID_BODY", "body must be a JSON object")
    return data


def int_param(name, default, low, high=None):
    raw = request.args.get(name)
    if raw is None or raw == "":
        return default
    try:
        value = int(raw)
    except ValueError:
        raise ApiError(400, "VALIDATION_ERROR", f"{name} must be an integer")
    if value < low or (high is not None and value > high):
        raise ApiError(400, "VALIDATION_ERROR", f"{name} is out of range")
    return value


def choice_param(name, default, choices):
    raw = request.args.get(name)
    if raw is None or raw == "":
        return default
    raw = raw.lower()
    if raw not in choices:
        raise ApiError(400, "VALIDATION_ERROR", f"{name} must be one of {list(choices)}")
    return raw
