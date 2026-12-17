"""
n2n proof of concept: the node opens ports of a job through its gateway, at run
time. Plain HTTP to the gateway, no authentication: lab only.
"""

import logging
import os
import threading
from dataclasses import dataclass, field

import requests
from kubernetes import client as k8s_client
from kubernetes.client.rest import ApiException

from vantage6.common import logger_name

log = logging.getLogger(logger_name(__name__))


@dataclass
class _Job:
    # port -> task id of the pod that serves it
    expose: dict[int, int] = field(default_factory=dict)
    # (peer node id, port) -> local forward port
    forward: dict[tuple[int, int], int] = field(default_factory=dict)


class N2N:
    def __init__(self, core_api: k8s_client.CoreV1Api, task_namespace: str):
        # The chart names the headless Service, the gateway pods and the node
        # namespace after the release: <release>-gateway.<namespace>.svc...
        self.gateway_host = os.environ["V6_N2N_GATEWAY"]
        gateway_app, self.node_namespace = self.gateway_host.split(".")[:2]
        self.gateway_labels = {"app": gateway_app, "component": "gateway"}
        self.prefix = gateway_app.removesuffix("-gateway")
        self.control_url = (
            f"http://{self.gateway_host}:{os.environ['V6_N2N_CONTROL_PORT']}"
        )
        first, last = os.environ["V6_N2N_FORWARD_PORTS"].split("-")
        self.forward_ports = range(int(first), int(last) + 1)
        self.ports = [
            int(p) for p in os.environ.get("V6_N2N_PORTS", "").split(",") if p
        ]
        self.core_api = core_api
        self.net_api = k8s_client.NetworkingV1Api()
        self.task_namespace = task_namespace
        self.jobs: dict[int, _Job] = {}
        self.lock = threading.Lock()

    def setup_run(
        self, job_id: int, task_id: int, parent_task_id: int | None, init_org_id: int
    ) -> dict[str, dict[str, str]]:
        """Opens the n2n ports of a run and returns its peers for `V6_N2N_PEERS`.

        PoC rule: a run with no parent exposes the ports, a subtask forwards to
        them at the organization that created it.
        """
        if parent_task_id is None:
            for port in self.ports:
                self.expose(job_id, task_id, port)
            return {}
        return {
            str(init_org_id): {
                str(port): self.forward(job_id, init_org_id, port)
                for port in self.ports
            }
        }

    def expose(self, job_id: int, task_id: int, port: int) -> None:
        """Offer `port` of the pod of `task_id` to the other nodes of the job."""
        with self.lock:
            job = self.jobs.setdefault(job_id, _Job())
            if job.expose.get(port) == task_id:
                return
            if port in job.expose:
                raise ValueError(f"job {job_id} already exposes port {port}")
            name = f"{self.prefix}-j{job_id}-{port}"
            pods = {"job_id": str(job_id), "task_id": str(task_id)}
            self._create(
                self.core_api.create_namespaced_service,
                k8s_client.V1Service(
                    metadata=self._meta(name, job_id),
                    spec=k8s_client.V1ServiceSpec(
                        selector=pods,
                        ports=[k8s_client.V1ServicePort(port=port, target_port=port)],
                    ),
                ),
            )
            self._create(
                self.net_api.create_namespaced_network_policy,
                self._policy(f"{name}-in", job_id, pods, port, ingress=True),
            )
            job.expose[port] = task_id
            self._put(job_id, job)

    def forward(self, job_id: int, peer_node: int, port: int) -> str:
        """Returns the address where pods of the job reach `port` on `peer_node`."""
        with self.lock:
            job = self.jobs.setdefault(job_id, _Job())
            local = job.forward.get((peer_node, port))
            if local is None:
                local = self._free_port()
                self._create(
                    self.net_api.create_namespaced_network_policy,
                    self._policy(
                        f"{self.prefix}-j{job_id}-f{local}",
                        job_id,
                        {"job_id": str(job_id)},
                        local,
                        ingress=False,
                    ),
                )
                job.forward[(peer_node, port)] = local
                self._put(job_id, job)
            return f"{self.gateway_host}:{local}"

    def close_if_done(self, job_id: int, active_job_ids: set[int]) -> None:
        """Removes the n2n setup of the job when no run of it is left."""
        with self.lock:
            if job_id not in self.jobs or job_id in active_job_ids:
                return
            del self.jobs[job_id]
            requests.delete(f"{self.control_url}/jobs/{job_id}", timeout=10)
            selector = f"n2n_job_id={job_id}"
            for svc in self.core_api.list_namespaced_service(
                self.task_namespace, label_selector=selector
            ).items:
                self.core_api.delete_namespaced_service(
                    svc.metadata.name, self.task_namespace
                )
            self.net_api.delete_collection_namespaced_network_policy(
                self.task_namespace, label_selector=selector
            )
            log.info("n2n: closed job %s", job_id)

    def _put(self, job_id: int, job: _Job) -> None:
        # The gateway replaces the whole job, so always send all of it
        body = {
            "job_id": job_id,
            "expose": [
                {
                    "port": port,
                    "target": f"{self.prefix}-j{job_id}-{port}."
                    f"{self.task_namespace}.svc.cluster.local:{port}",
                }
                for port in job.expose
            ],
            "forward": [
                {"listen": f"0.0.0.0:{local}", "peer_node": peer, "port": port}
                for (peer, port), local in job.forward.items()
            ],
        }
        response = requests.put(f"{self.control_url}/jobs", json=body, timeout=10)
        if not response.ok:
            raise RuntimeError(f"gateway refused job {job_id}: {response.text}")
        log.info("n2n: gateway job %s: %s", job_id, body)

    def _free_port(self) -> int:
        used = {p for job in self.jobs.values() for p in job.forward.values()}
        for port in self.forward_ports:
            if port not in used:
                return port
        raise RuntimeError("n2n: no free forward port")

    def _meta(self, name: str, job_id: int) -> k8s_client.V1ObjectMeta:
        return k8s_client.V1ObjectMeta(
            name=name,
            namespace=self.task_namespace,
            labels={"n2n_job_id": str(job_id)},
        )

    def _policy(
        self, name: str, job_id: int, pods: dict, port: int, ingress: bool
    ) -> k8s_client.V1NetworkPolicy:
        """Lets the gateway in to `pods` on `port`, or `pods` out to the gateway."""
        gateway = [
            k8s_client.V1NetworkPolicyPeer(
                namespace_selector=k8s_client.V1LabelSelector(
                    match_labels={"kubernetes.io/metadata.name": self.node_namespace}
                ),
                pod_selector=k8s_client.V1LabelSelector(
                    match_labels=self.gateway_labels
                ),
            )
        ]
        ports = [k8s_client.V1NetworkPolicyPort(protocol="TCP", port=port)]
        spec = k8s_client.V1NetworkPolicySpec(
            pod_selector=k8s_client.V1LabelSelector(match_labels=pods),
            policy_types=["Ingress" if ingress else "Egress"],
        )
        if ingress:
            spec.ingress = [
                k8s_client.V1NetworkPolicyIngressRule(_from=gateway, ports=ports)
            ]
        else:
            # Only central_compute pods get DNS from the chart, and the pod
            # dials the gateway by name
            dns = k8s_client.V1NetworkPolicyPeer(
                namespace_selector=k8s_client.V1LabelSelector(
                    match_labels={"kubernetes.io/metadata.name": "kube-system"}
                )
            )
            spec.egress = [
                k8s_client.V1NetworkPolicyEgressRule(to=gateway, ports=ports),
                k8s_client.V1NetworkPolicyEgressRule(
                    to=[dns],
                    ports=[
                        k8s_client.V1NetworkPolicyPort(protocol=p, port=53)
                        for p in ("UDP", "TCP")
                    ],
                ),
            ]
        return k8s_client.V1NetworkPolicy(metadata=self._meta(name, job_id), spec=spec)

    def _create(self, create, body) -> None:
        try:
            create(self.task_namespace, body)
        except ApiException as exc:
            # Left over from an earlier run of the same job
            if exc.status != 409:
                raise
