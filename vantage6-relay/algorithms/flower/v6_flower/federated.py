import subprocess
import time
import urllib.request
from http import HTTPStatus

from vantage6.algorithm.decorator.action import federated
from vantage6.algorithm.tools.util import info

CHECK_INTERVAL = 1
MAX_FAILED_CHECKS = 3


@federated
def supernode(superlink: str) -> dict:
    """Run a Flower SuperNode until the SuperLink is gone."""
    node = subprocess.Popen(
        ["flower-supernode", "--insecure", "--superlink", superlink]
    )
    try:
        failed = 0
        while node.poll() is None and failed < MAX_FAILED_CHECKS:
            time.sleep(CHECK_INTERVAL)
            failed = 0 if _superlink_up(superlink) else failed + 1
    finally:
        node.terminate()
        node.wait()
    info("SuperLink is gone, SuperNode stopped")
    return {"status": "done"}


# A SuperNode does not exit when the SuperLink stops, so we check it ourselves.
# A TCP connect is not enough: the gateway's forward port accepts even when the
# far side is down.
def _superlink_up(address: str) -> bool:
    try:
        with urllib.request.urlopen(f"http://{address}/health", timeout=2) as r:
            return r.status == HTTPStatus.OK
    except OSError:
        return False
