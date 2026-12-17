"""
This file contains all federated algorithm functions, that are normally executed
on all nodes for which the algorithm is executed.

The results in a return statement are sent to the vantage6 server (after
encryption if that is enabled). From there, they are sent to the federated task
or directly to the user (if they requested federated results).
"""

from typing import Any

from vantage6.algorithm.decorator.action import federated


@federated
def supernode(superlink) -> Any:
    """Decentral part of the algorithm"""
    # TODO write your own code here
    return {"my_results": "some_value"}


# TODO Feel free to add more federated functions here.
