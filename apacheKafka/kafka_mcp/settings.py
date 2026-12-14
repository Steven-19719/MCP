"""
Configuration for the Apache Kafka MCP server.

All settings are loaded (in order of precedence, highest first) from:
    1. Real environment variables            e.g. ``export KAFKA_MCP_LOG_LEVEL=DEBUG``
    2. A ``.env`` file                        default: ``apacheKafka/.env``
                                              override with ``KAFKA_MCP_ENV_FILE=/path/to/file``
    3. The defaults declared in this module.

Every variable uses the ``KAFKA_MCP_`` prefix so it never collides with Kafka's own
environment variables (``KAFKA_HEAP_OPTS``, ``KAFKA_OPTS`` ...), which the server
itself manipulates on the remote nodes.

Cluster topology
----------------
The cluster runs KRaft with *separated* process roles (a broker process and a
controller process, each with its own ``node.id``). Two layouts are supported:

* Combined hosts: every host runs one broker and one controller. Describe each host
  with a ``NodeConfig`` holding both ids::

    KAFKA_MCP_NODES='[
      {"host": "ak01.stnl.com", "broker_id": 1, "controller_id": 101},
      {"host": "ak02.stnl.com", "broker_id": 2, "controller_id": 102},
      {"host": "ak03.stnl.com", "broker_id": 3, "controller_id": 103}
    ]'

* Dedicated hosts: brokers and controllers run on different machines. List each
  role separately (``KAFKA_MCP_NODES`` must then not be set)::

    KAFKA_MCP_BROKERS='[{"host": "kb01.stnl.com", "id": 1}, ...]'
    KAFKA_MCP_CONTROLLERS='[{"host": "kc01.stnl.com", "id": 101}, ...]'

Either way the rest of the code works on ``broker_nodes`` / ``controller_nodes``.
"""

from __future__ import annotations

import os
import re
from enum import Enum
from functools import lru_cache
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

# Directory that contains this package's parent (``apacheKafka/``). Used to resolve
# the default ``.env`` location and relative log directories independent of the
# current working directory (MCP clients often launch servers from ``$HOME``).
PROJECT_ROOT = Path(__file__).resolve().parent.parent


class Role(str, Enum):
    """The two Kafka process roles that live on each host."""

    BROKER = "broker"
    CONTROLLER = "controller"


class NodeConfig(BaseModel):
    """One physical host and the node ids of the Kafka processes running on it."""

    host: str = Field(description="FQDN of the host, e.g. ak01.stnl.com")
    broker_id: int = Field(description="node.id of the broker process on this host")
    controller_id: int = Field(description="node.id of the controller process on this host")


class ProcessConfig(BaseModel):
    """One Kafka process (broker or controller): the host it runs on and its node.id."""

    host: str = Field(description="FQDN of the host, e.g. kb01.stnl.com")
    id: int = Field(description="node.id of the process")


class KafkaMCPSettings(BaseSettings):
    """Typed, validated view of every configurable knob of the MCP server."""

    model_config = SettingsConfigDict(
        env_prefix="KAFKA_MCP_",
        env_file=os.environ.get("KAFKA_MCP_ENV_FILE", str(PROJECT_ROOT / ".env")),
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # ------------------------------------------------------------------ #
    # Cluster topology & client connectivity
    # ------------------------------------------------------------------ #
    nodes: list[NodeConfig] = Field(
        default_factory=lambda: [
            NodeConfig(host="ak01.stnl.com", broker_id=1, controller_id=101),
            NodeConfig(host="ak02.stnl.com", broker_id=2, controller_id=102),
            NodeConfig(host="ak03.stnl.com", broker_id=3, controller_id=103),
        ],
        description="Combined hosts running a broker and a controller (JSON list in the env file).",
    )
    # Dedicated hosts: set both instead of KAFKA_MCP_NODES.
    brokers: list[ProcessConfig] | None = None
    controllers: list[ProcessConfig] | None = None
    broker_port: int = 9092
    controller_port: int = 9093

    # librdkafka security settings used by the AdminClient (broker listener).
    security_protocol: Literal["PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"] = "PLAINTEXT"
    sasl_mechanism: str | None = None  # PLAIN, SCRAM-SHA-256, SCRAM-SHA-512 ...
    sasl_username: str | None = None
    sasl_password: SecretStr | None = None
    ssl_ca_location: str | None = None
    ssl_certificate_location: str | None = None
    ssl_key_location: str | None = None
    ssl_key_password: SecretStr | None = None
    ssl_endpoint_identification: bool = True

    request_timeout_s: float = 30.0

    # ------------------------------------------------------------------ #
    # SSH access to the nodes (JVM options, server.properties, kafka CLI,
    # service restarts). Controllers cannot be reached by librdkafka, so all
    # controller-side operations go through the Kafka CLI over SSH.
    # ------------------------------------------------------------------ #
    ssh_user: str = "kafka"
    ssh_port: int = 22
    ssh_key_path: str | None = "~/.ssh/id_rsa"
    ssh_password: SecretStr | None = None
    ssh_strict_host_key_checking: bool = True
    ssh_connect_timeout_s: float = 10.0
    ssh_command_timeout_s: float = 120.0
    # SSH connections are kept open and reused; one unused for this long is closed and
    # reopened on next use (which also re-reads known_hosts).
    ssh_pool_idle_s: float = 300.0
    use_sudo: bool = True  # prefix privileged commands (file writes, systemctl) with sudo -n

    # ------------------------------------------------------------------ #
    # Remote layout of the Kafka installation (identical on every host)
    # ------------------------------------------------------------------ #
    kafka_home: str = "/opt/kafka"
    # Client properties files *on the remote host* passed to the CLI as
    # --command-config. Brokers and controllers have separate listeners, so each
    # has its own file: remote_command_config for --bootstrap-server calls,
    # remote_controller_command_config for --bootstrap-controller calls.
    # Unset => no --command-config (PLAINTEXT listener).
    remote_command_config: str | None = None
    remote_controller_command_config: str | None = None
    # KAFKA_JVM_PERFORMANCE_OPTS for the short-lived kafka-*.sh CLI calls only (not the
    # Kafka services): C1-only JIT and serial GC start faster. Empty = Kafka's defaults.
    remote_cli_jvm_opts: str = "-XX:+UseSerialGC -XX:TieredStopAtLevel=1 -Djava.awt.headless=true"

    broker_properties_path: str = "/opt/kafka/config/broker.properties"
    controller_properties_path: str = "/opt/kafka/config/controller.properties"

    # Files that hold the JVM environment variables of each process, typically the
    # systemd ``EnvironmentFile=`` of the unit, with lines such as
    #     KAFKA_HEAP_OPTS="-Xms6g -Xmx6g"
    # or a unit file / drop-in (*.service, *.service.d/*.conf) with
    #     Environment="KAFKA_HEAP_OPTS=-Xms6g -Xmx6g"
    broker_jvm_env_file: str = "/etc/kafka/broker.env"
    controller_jvm_env_file: str = "/etc/kafka/controller.env"

    broker_service: str = "kafka-broker"
    controller_service: str = "kafka-controller"

    # ------------------------------------------------------------------ #
    # Safety guards
    # ------------------------------------------------------------------ #
    read_only: bool = False  # True => every mutating tool refuses to run
    allow_restart: bool = False  # restart tool is disabled unless explicitly enabled
    restart_health_timeout_s: float = 600.0  # how long to wait for a restarted node to be healthy

    # JVM environment variables that the agent is allowed to change.
    allowed_jvm_variables: list[str] = Field(
        default_factory=lambda: [
            "KAFKA_HEAP_OPTS",
            "KAFKA_JVM_PERFORMANCE_OPTS",
            "KAFKA_GC_LOG_OPTS",
            "KAFKA_JMX_OPTS",
            "KAFKA_OPTS",
        ]
    )
    # Static properties that must never be edited by the agent: changing them
    # breaks node identity, quorum membership or data placement.
    protected_properties: list[str] = Field(
        default_factory=lambda: [
            "process.roles",
            "node.id",
            "controller.quorum.voters",
            "controller.quorum.bootstrap.servers",
            "controller.listener.names",
            "listeners",
            "advertised.listeners",
            "listener.security.protocol.map",
            "inter.broker.listener.name",
            "log.dirs",
            "log.dir",
            "metadata.log.dir",
        ]
    )
    # Optional allow-list for dynamic configs (kafka-configs). Empty = everything allowed.
    # Also applies to the configs passed to create_topics.
    allowed_dynamic_configs: list[str] = Field(default_factory=list)

    # Topic management (create_topics / delete_topics / increase_partitions).
    default_topic_partitions: int = 1
    default_replication_factor: int = 3
    max_topics_per_call: int = 500  # also caps ACL entries per call
    max_partitions_per_topic: int = 1000
    allow_topic_delete: bool = False  # delete_topics is disabled unless explicitly enabled
    # Regexes (re.search) of topic names that can never be created, deleted or repartitioned.
    # "^_" also covers internal topics such as __consumer_offsets and _schemas.
    protected_topic_patterns: list[str] = Field(default_factory=lambda: ["^__", "^_"])

    # ACLs and SCRAM users.
    allow_acl_changes: bool = False  # grant/revoke/create ACL tools are disabled unless enabled
    allow_user_changes: bool = False  # SCRAM user tools are disabled unless enabled
    # Users whose ACLs, SCRAM credentials and quotas the agent may never change. The MCP's own
    # sasl_username is always protected, so the server cannot lock itself out.
    protected_users: list[str] = Field(default_factory=list)
    # Generated SCRAM passwords are written here (<user>.scram, mode 600) and never
    # returned to the agent. Relative paths resolve from the project root (/app in Docker).
    scram_secrets_dir: str = "secrets"

    # Client quotas (throttles) on users and client ids. Quotas of protected users are
    # never changed either.
    allow_quota_changes: bool = False  # alter_client_quota / delete_client_quota are disabled unless enabled

    # ------------------------------------------------------------------ #
    # Broker load / balance (read-only, via Prometheus). Rules: REBALANCE.md
    # ------------------------------------------------------------------ #
    prometheus_url: str = ""  # e.g. http://metrics.stnl.com:9090; empty = load tools disabled
    prometheus_timeout_s: float = 10.0
    # PromQL label matchers that select the broker JMX exporter (not the controllers', which
    # export the same RequestChannel/SocketServer metrics) and the node_exporter targets.
    prometheus_broker_selector: str = 'instance=~".+:7071"'
    prometheus_node_selector: str = 'instance=~".+:9100"'
    # Mount point (node_exporter "mountpoint" label) of the filesystem holding log.dirs.
    prometheus_log_dir_mountpoint: str = "/"
    prometheus_rate_window: str = "5m"  # rate()/avg_over_time() window; smooths out short spikes
    # A dimension is imbalanced when (max - min) / mean across brokers exceeds this.
    balance_max_gap_pct: float = 20.0
    # Below these cluster means, gaps are ignored (an idle cluster is never "imbalanced").
    balance_min_bytes_per_s: float = 1_000_000.0  # 1 MB/s
    balance_min_disk_bytes: float = 1_000_000_000.0  # 1 GB
    # No rebalance while any follower lags more than this many messages (ReplicaFetcherManager MaxLag).
    balance_max_replica_lag: int = 10_000
    # Saturation (scale-up) thresholds.
    saturation_min_idle: float = 0.3  # RequestHandler/NetworkProcessor avg idle (Kafka docs: ideally > 0.3)
    saturation_max_request_queue: int = 250  # half of queued.max.requests (default 500)
    saturation_max_disk_used_pct: float = 75.0
    # Partition replicas per broker before cluster_health warns. Policy, not a Kafka limit.
    partition_soft_limit: int = 4000

    # Rebalance (propose_rebalance / apply_rebalance). Rules: REBALANCE.md
    allow_rebalance: bool = False  # apply_rebalance is disabled unless explicitly enabled
    # Moves are planned until every gap is at most this (below the 20% trigger, so the
    # next check does not immediately trigger again).
    rebalance_target_gap_pct: float = 10.0
    rebalance_max_moves: int = 10  # per plan
    # Minimum time between two applied plans (also across container restarts).
    rebalance_cooldown_s: float = 1800.0
    # Replication throttle (bytes/s per broker) while partition data moves; removed when done.
    rebalance_throttle_bytes_per_s: int = 50_000_000
    rebalance_plan_ttl_s: float = 900.0  # a plan must be applied within this time

    # ------------------------------------------------------------------ #
    # Logging: rolling files, 10 files x 10 MB by default
    # ------------------------------------------------------------------ #
    log_level: Literal["DEBUG", "INFO", "WARN", "WARNING", "ERROR", "FATAL", "CRITICAL"] = "INFO"
    log_dir: str = "logs"
    log_file_name: str = "kafka_mcp.log"
    log_max_bytes: int = 10 * 1024 * 1024
    # Total files kept = 1 active file + log_backup_count rotated files = 10.
    log_backup_count: int = 9
    log_to_stderr: bool = True  # NEVER log to stdout: stdout is the MCP stdio channel

    # ------------------------------------------------------------------ #
    # MCP transport
    # ------------------------------------------------------------------ #
    transport: Literal["stdio", "http"] = "stdio"
    http_host: str = "127.0.0.1"
    http_port: int = 8000

    # ------------------------------------------------------------------ #
    # Validators & derived values
    # ------------------------------------------------------------------ #
    @field_validator("log_level", mode="before")
    @classmethod
    def _upper_log_level(cls, value: str) -> str:
        return value.upper() if isinstance(value, str) else value

    @model_validator(mode="after")
    def _check_nodes(self) -> "KafkaMCPSettings":
        dedicated = self.brokers is not None or self.controllers is not None
        if dedicated:
            if "nodes" in self.model_fields_set:
                raise ValueError("Set either KAFKA_MCP_NODES or KAFKA_MCP_BROKERS + KAFKA_MCP_CONTROLLERS, not both")
            if not self.brokers or not self.controllers:
                raise ValueError("KAFKA_MCP_BROKERS and KAFKA_MCP_CONTROLLERS must both be set and non-empty")
        elif not self.nodes:
            raise ValueError("KAFKA_MCP_NODES must contain at least one node")
        for role, procs in ((Role.BROKER, self.broker_nodes), (Role.CONTROLLER, self.controller_nodes)):
            hosts = [p.host for p in procs]
            if len(set(hosts)) != len(hosts):
                raise ValueError(f"Duplicate {role.value} host: {hosts}")
        ids = [p.id for p in self.broker_nodes + self.controller_nodes]
        if len(set(ids)) != len(ids):
            raise ValueError(f"broker and controller ids must be unique across the cluster: {ids}")
        for pattern in self.protected_topic_patterns:
            try:
                re.compile(pattern)
            except re.error as exc:
                raise ValueError(f"Invalid regex in KAFKA_MCP_PROTECTED_TOPIC_PATTERNS: {pattern!r}: {exc}") from exc
        return self

    @property
    def protected_user_names(self) -> set[str]:
        """``protected_users`` plus the MCP's own SASL user."""
        return set(self.protected_users) | ({self.sasl_username} if self.sasl_username else set())

    @property
    def scram_secrets_path(self) -> Path:
        directory = Path(self.scram_secrets_dir).expanduser()
        return directory if directory.is_absolute() else PROJECT_ROOT / directory

    @property
    def broker_nodes(self) -> list[ProcessConfig]:
        if self.brokers is not None:
            return self.brokers
        return [ProcessConfig(host=n.host, id=n.broker_id) for n in self.nodes]

    @property
    def controller_nodes(self) -> list[ProcessConfig]:
        if self.controllers is not None:
            return self.controllers
        return [ProcessConfig(host=n.host, id=n.controller_id) for n in self.nodes]

    def nodes_for(self, role: Role) -> list[ProcessConfig]:
        return self.broker_nodes if role is Role.BROKER else self.controller_nodes

    @property
    def all_hosts(self) -> list[str]:
        """Every distinct host, brokers first, in configuration order."""
        return list(dict.fromkeys(p.host for p in self.broker_nodes + self.controller_nodes))

    def host_summary(self) -> list[dict[str, str | int]]:
        """``[{host, broker_id?, controller_id?}]``: which process ids run on each host."""
        summary: dict[str, dict[str, str | int]] = {h: {"host": h} for h in self.all_hosts}
        for p in self.broker_nodes:
            summary[p.host]["broker_id"] = p.id
        for p in self.controller_nodes:
            summary[p.host]["controller_id"] = p.id
        return list(summary.values())

    @property
    def bootstrap_servers(self) -> str:
        """``kb01:9092,kb02:9092,...`` (broker hosts) for the AdminClient."""
        return ",".join(f"{p.host}:{self.broker_port}" for p in self.broker_nodes)

    @property
    def bootstrap_controllers(self) -> str:
        """``kc01:9093,kc02:9093,...`` (controller hosts) for ``--bootstrap-controller`` CLI calls."""
        return ",".join(f"{p.host}:{self.controller_port}" for p in self.controller_nodes)

    @property
    def log_path(self) -> Path:
        """Absolute path of the active log file (relative dirs resolve from apacheKafka/)."""
        directory = Path(self.log_dir).expanduser()
        if not directory.is_absolute():
            directory = PROJECT_ROOT / directory
        return directory / self.log_file_name

    def process(self, host: str, role: Role) -> ProcessConfig:
        """Resolve a host (FQDN or short name like ``ak01``) to the ``role`` process on it."""
        for p in self.nodes_for(role):
            if host in (p.host, p.host.split(".")[0]):
                return p
        if any(host in (h, h.split(".")[0]) for h in self.all_hosts):
            raise KeyError(f"Host '{host}' runs no {role.value}. {role.value.capitalize()} hosts: "
                           f"{[p.host for p in self.nodes_for(role)]}")
        raise KeyError(f"Unknown host '{host}'. Known hosts: {self.all_hosts}")

    def service_for(self, role: Role) -> str:
        return self.broker_service if role is Role.BROKER else self.controller_service

    def properties_path_for(self, role: Role) -> str:
        return self.broker_properties_path if role is Role.BROKER else self.controller_properties_path

    def jvm_env_file_for(self, role: Role) -> str:
        return self.broker_jvm_env_file if role is Role.BROKER else self.controller_jvm_env_file

    def admin_client_config(self) -> dict[str, str]:
        """Build the librdkafka configuration dict for ``AdminClient``."""
        conf: dict[str, str] = {
            "bootstrap.servers": self.bootstrap_servers,
            "security.protocol": self.security_protocol,
            "client.id": "kafka-mcp-server",
            "socket.timeout.ms": str(int(self.request_timeout_s * 1000)),
        }
        if self.sasl_mechanism:
            conf["sasl.mechanism"] = self.sasl_mechanism
        if self.sasl_username:
            conf["sasl.username"] = self.sasl_username
        if self.sasl_password:
            conf["sasl.password"] = self.sasl_password.get_secret_value()
        if self.ssl_ca_location:
            conf["ssl.ca.location"] = self.ssl_ca_location
        if self.ssl_certificate_location:
            conf["ssl.certificate.location"] = self.ssl_certificate_location
        if self.ssl_key_location:
            conf["ssl.key.location"] = self.ssl_key_location
        if self.ssl_key_password:
            conf["ssl.key.password"] = self.ssl_key_password.get_secret_value()
        if not self.ssl_endpoint_identification:
            conf["ssl.endpoint.identification.algorithm"] = "none"
        return conf

    def redacted_summary(self) -> dict:
        """Settings safe to log or return to the agent (secrets removed)."""
        return self.model_dump(
            exclude={"sasl_password", "ssl_key_password", "ssh_password"},
            mode="json",
        )


@lru_cache(maxsize=1)
def get_settings() -> KafkaMCPSettings:
    """Load the settings once per process."""
    return KafkaMCPSettings()
