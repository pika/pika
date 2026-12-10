"""
Run one workload with one client and print its measurements as a JSON object.

`benchmarks.runner` starts one of these per run, with the tree under test as the working directory,
so `import pika` finds that tree's pika ahead of any other.
"""

from __future__ import annotations

import importlib
import json
import sys
import uuid
from pathlib import Path
from typing import Any

from benchmarks.clients import CLIENTS
from benchmarks.workloads import Broker, Workload


def run(config: dict[str, Any]) -> dict[str, Any]:
    """
    Run the workload `config` names and return its measurements.

    :param config: The `client`, `source`, `workload` and `broker` the runner sent
    """
    client = CLIENTS[config['client']]
    module = importlib.import_module(client.module)
    if client.pika:
        import pika

        imported = Path(pika.__file__).resolve()
        if Path(config['source']).resolve() not in imported.parents:
            raise RuntimeError(
                f'imported pika from {imported}, not from {config["source"]}')
    workload = Workload(**config['workload'])
    queue = f'pika-bench-{uuid.uuid4().hex}'
    function = getattr(module, workload.kind.replace('-', '_'))
    result: dict[str, Any] = function(Broker(**config['broker']), workload,
                                      queue)
    result['client_version'] = module.version()
    return result


if __name__ == '__main__':
    json.dump(run(json.load(sys.stdin)), sys.stdout)
