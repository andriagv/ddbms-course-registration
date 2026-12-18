"""Restart recovery for every primary node.

Run it after a crash (for example after pressing Ctrl+C in
`python3 crash_test.py --manual`):

    python3 recover.py
"""

from coordinator import Coordinator, make_nodes
from seed import check_global_invariant
from util import header


def recover_all():
    nodes = make_nodes()
    coordinator = Coordinator(nodes)
    reports = {}
    for name, node in nodes.items():
        reports[name] = node.recover(coordinator.decision_of)
    return reports


if __name__ == "__main__":
    header("Recovery from the write-ahead logs")
    recover_all()
    print("\nGlobal invariant after recovery:")
    check_global_invariant()
