"""The verdi celeryconfig overrides carry the Redis result-backend settings.

Before a worker runs a job, Celery writes "task started" to the Redis result backend. With
no socket timeout and no retry on that connection, a stalled call fails the task before the
job runs and the job stays in job-queued with no job-failed record. mozart and factotum
render the upstream hysds template, which has these settings; the workers render the
OPERA-owned templates checked here.
"""
import os
import re

import pytest

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
FILES_DIR = os.path.join(REPO_ROOT, "conf", "sds", "files")

VERDI_TEMPLATES = ["celeryconfig.py.tmpl.asg", "celeryconfig.py.tmpl.private_verdi"]

EXPECTED = {
    "redis_socket_keepalive": "True",
    "redis_backend_health_check_interval": "30",
    "redis_socket_timeout": "30",
    "redis_socket_connect_timeout": "10",
    "result_backend_always_retry": "True",
    "REDIS_SOCKET_TIMEOUT": "30",
    "REDIS_SOCKET_CONNECT_TIMEOUT": "10",
    "REDIS_HEALTH_CHECK_INTERVAL": "30",
}


def _settings(template):
    with open(os.path.join(FILES_DIR, template)) as f:
        return dict(re.findall(r"^([A-Za-z_]+) *= *(\S+) *$", f.read(), re.M))


@pytest.mark.parametrize("template", VERDI_TEMPLATES)
@pytest.mark.parametrize("name,value", sorted(EXPECTED.items()))
def test_redis_setting(template, name, value):
    assert _settings(template).get(name) == value


@pytest.mark.parametrize("template", VERDI_TEMPLATES)
def test_result_backend_retries_are_not_capped(template):
    assert "result_backend_max_retries" not in _settings(template)


@pytest.mark.parametrize("template", VERDI_TEMPLATES)
def test_no_misspelled_health_check_setting(template):
    with open(os.path.join(FILES_DIR, template)) as f:
        assert "healh" not in f.read()
