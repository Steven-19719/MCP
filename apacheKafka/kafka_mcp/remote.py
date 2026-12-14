"""
SSH-based operations on the Kafka hosts.

Used for everything the Kafka wire protocol cannot do from the MCP host:

    * Controller dynamic configs   kafka-configs.sh --bootstrap-controller ...
    * Cluster-default broker configs  kafka-configs.sh --bootstrap-server ... --entity-default
      (librdkafka rejects a BROKER ConfigResource with an empty name)
    * Client quotas (throttles)    kafka-configs.sh --bootstrap-server ... --entity-type users/clients
      (librdkafka has no DescribeClientQuotas / AlterClientQuotas)
    * Metadata quorum status       kafka-metadata-quorum.sh --bootstrap-controller ...
    * JVM options                  KAFKA_HEAP_OPTS=... in the systemd EnvironmentFile, or
                                   Environment="KAFKA_HEAP_OPTS=..." in the unit file itself
    * Static configs               broker.properties / controller.properties
    * Service control              systemctl restart / is-active

Safety rules implemented here:
    * Every value interpolated into a shell command goes through ``shlex.quote``.
    * Files are never edited in place: the new content is uploaded to a temp file,
      the original is backed up as ``<file>.bak.<timestamp>`` and then overwritten
      with ``cp`` (which keeps the original owner and permissions).
    * Privileged commands use ``sudo -n`` (non-interactive) when ``use_sudo`` is set,
      so a missing sudoers rule fails fast instead of hanging on a password prompt.
"""

from __future__ import annotations

import difflib
import json
import logging
import re
import shlex
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any
from pathlib import Path

import paramiko

from .logging_config import REDACTED, SENSITIVE_KEY_RE, redact
from .settings import KafkaMCPSettings, Role
from .specs import DEFAULT_ENTITY, quota_number

log = logging.getLogger(__name__)


@dataclass
class CommandResult:
    host: str
    command: str
    exit_code: int
    stdout: str
    stderr: str

    @property
    def ok(self) -> bool:
        return self.exit_code == 0


class RemoteError(RuntimeError):
    """A remote command failed or a host is unreachable."""


class RemoteKafka:
    """SSH helper bound to the cluster settings."""

    # Concurrent kafka-*.sh calls (one JVM each) on one host; sshd allows 10 sessions per
    # connection by default (MaxSessions).
    CLI_PARALLELISM = 4
    # After a failed connection a host is tried last for this long when failing over.
    HOST_DOWN_S = 30.0

    def __init__(self, settings: KafkaMCPSettings) -> None:
        self._s = settings
        # host -> (connection, last use). Paramiko transports are thread-safe, so
        # concurrent tool calls share one connection with a channel per command.
        self._pool: dict[str, tuple[paramiko.SSHClient, float]] = {}
        self._host_locks: dict[str, threading.Lock] = {}
        self._locks_lock = threading.Lock()
        self._down_until: dict[str, float] = {}

    # ------------------------------------------------------------------ #
    # Low-level SSH
    # ------------------------------------------------------------------ #
    def _connect(self, host: str) -> paramiko.SSHClient:
        s = self._s
        client = paramiko.SSHClient()
        client.load_system_host_keys()
        if s.ssh_strict_host_key_checking:
            client.set_missing_host_key_policy(paramiko.RejectPolicy())
        else:
            log.warning("SSH strict host key checking is DISABLED for %s", host)
            client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        log.debug("SSH connect %s@%s:%d", s.ssh_user, host, s.ssh_port)
        try:
            client.connect(
                hostname=host,
                port=s.ssh_port,
                username=s.ssh_user,
                key_filename=str(Path(s.ssh_key_path).expanduser()) if s.ssh_key_path else None,
                password=s.ssh_password.get_secret_value() if s.ssh_password else None,
                timeout=s.ssh_connect_timeout_s,
                banner_timeout=s.ssh_connect_timeout_s,
                auth_timeout=s.ssh_connect_timeout_s,
            )
        except Exception as exc:
            client.close()
            log.error("SSH connection to %s failed: %s", host, exc)
            raise RemoteError(f"SSH connection to {host} failed: {exc}") from exc
        transport = client.get_transport()
        if transport is not None:
            transport.set_keepalive(30)
        return client

    def _host_lock(self, host: str) -> threading.Lock:
        with self._locks_lock:
            return self._host_locks.setdefault(host, threading.Lock())

    def _client(self, host: str) -> paramiko.SSHClient:
        """Pooled connection to ``host``; a dead or long-idle one is replaced."""
        with self._host_lock(host):
            entry = self._pool.pop(host, None)
            if entry:
                client, last_used = entry
                transport = client.get_transport()
                if transport and transport.is_active() and time.monotonic() - last_used < self._s.ssh_pool_idle_s:
                    self._pool[host] = (client, time.monotonic())
                    return client
                client.close()
            client = self._connect(host)
            self._pool[host] = (client, time.monotonic())
            return client

    def _drop(self, host: str, client: paramiko.SSHClient) -> None:
        with self._host_lock(host):
            if self._pool.get(host, (None,))[0] is client:
                del self._pool[host]
        client.close()

    def _session(self, client: paramiko.SSHClient) -> paramiko.Channel:
        transport = client.get_transport()
        if transport is None:
            raise paramiko.SSHException("not connected")
        return transport.open_session(timeout=self._s.ssh_connect_timeout_s)

    def _open_channel(self, host: str) -> tuple[paramiko.Channel, paramiko.SSHClient | None]:
        """New session channel on the pooled connection, plus a one-off connection to
        close afterwards if the pooled one could not be used. Nothing has run yet when
        opening fails, so retrying is safe.
        """
        client = self._client(host)
        try:
            return self._session(client), None
        except Exception as exc:
            transport = client.get_transport()
            if transport is None or not transport.is_active():
                # The server closed it: replace the pooled connection.
                log.info("[%s] pooled SSH connection is closed (%s), reconnecting", host, exc)
                self._drop(host, client)
                client, owned = self._client(host), None
            else:
                # Alive but refused another session (sshd MaxSessions): other commands
                # still run on it, so use a separate connection for this one.
                log.info("[%s] pooled SSH connection refused a session (%s), using a new one", host, exc)
                client = owned = self._connect(host)
        try:
            return self._session(client), owned
        except Exception as exc:
            if owned:
                owned.close()
            else:
                self._drop(host, client)
            raise RemoteError(f"SSH connection to {host} failed: {exc}") from exc

    def close(self) -> None:
        """Close every pooled connection."""
        with self._locks_lock:
            entries, self._pool = list(self._pool.values()), {}
        for client, _ in entries:
            client.close()

    def run(self, host: str, command: str, sudo: bool = False, check: bool = True) -> CommandResult:
        """Run ``command`` on ``host``; raise ``RemoteError`` on non-zero exit if ``check``."""
        if sudo and self._s.use_sudo:
            command = f"sudo -n sh -c {shlex.quote(command)}"
        log.debug("[%s] $ %s", host, redact(command))
        started = time.monotonic()
        channel, owned = self._open_channel(host)
        try:
            channel.settimeout(self._s.ssh_command_timeout_s)
            channel.exec_command(command)
            out = channel.makefile("rb").read().decode("utf-8", "replace")
            err = channel.makefile_stderr("rb").read().decode("utf-8", "replace")
            code = channel.recv_exit_status()
        finally:
            channel.close()
            if owned:
                owned.close()
        result = CommandResult(host, command, code, out, err)
        log.debug("[%s] exit=%d in %.2fs stdout=%d bytes stderr=%r", host, code, time.monotonic() - started,
                  len(out), err[:500])
        if check and not result.ok:
            log.error("[%s] command failed (exit %d): %s\n%s", host, code, redact(command), err.strip())
            raise RemoteError(f"[{host}] command failed (exit {code}): {err.strip() or out.strip()}")
        return result

    def read_file(self, host: str, path: str) -> str:
        return self.run(host, f"cat {shlex.quote(path)}", sudo=True).stdout

    def write_file_with_backup(self, host: str, path: str, content: str) -> str:
        """Replace ``path`` with ``content`` after backing it up. Returns the backup path."""
        backup = f"{path}.bak.{time.strftime('%Y%m%d-%H%M%S')}"
        tmp = f"/tmp/kafka-mcp-{uuid.uuid4().hex}"
        channel, owned = self._open_channel(host)
        try:
            channel.invoke_subsystem("sftp")
            with paramiko.SFTPClient(channel) as sftp, sftp.open(tmp, "w") as fh:
                fh.write(content)
        finally:
            channel.close()
            if owned:
                owned.close()
        q = shlex.quote
        # cp onto an existing file keeps its owner/mode; the temp file is always removed.
        self.run(
            host,
            f"cp -p {q(path)} {q(backup)} && cp {q(tmp)} {q(path)}; rc=$?; rm -f {q(tmp)}; exit $rc",
            sudo=True,
        )
        log.info("[%s] wrote %s (backup: %s)", host, path, backup)
        return backup

    # ------------------------------------------------------------------ #
    # Kafka CLI (run on a cluster node, against the controllers or brokers)
    # ------------------------------------------------------------------ #
    def _cli_command(self, tool: str, args: str, target: Role) -> str:
        """Command line for a Kafka CLI tool against the ``target`` role.

        ``target`` selects ``--bootstrap-controller`` (controllers) or
        ``--bootstrap-server`` (brokers) and the matching --command-config file.
        """
        s = self._s
        if target is Role.CONTROLLER:
            bootstrap = f"--bootstrap-controller {shlex.quote(s.bootstrap_controllers)}"
            config_file = s.remote_controller_command_config
        else:
            bootstrap = f"--bootstrap-server {shlex.quote(s.bootstrap_servers)}"
            config_file = s.remote_command_config
        command_config = f" --command-config {shlex.quote(config_file)}" if config_file else ""
        jvm_opts = f"KAFKA_JVM_PERFORMANCE_OPTS={shlex.quote(s.remote_cli_jvm_opts)} " if s.remote_cli_jvm_opts else ""
        return f"{jvm_opts}{shlex.quote(s.kafka_home.rstrip('/') + '/bin/' + tool)} {bootstrap}{command_config} {args}"

    def _cli(self, tool: str, args: str, target: Role = Role.CONTROLLER) -> CommandResult:
        """Run a Kafka CLI tool on the first reachable host of the ``target`` role.

        The CLI runs on that role's hosts, so the --command-config file only has to
        exist there.
        """
        return self._run_on_role(self._cli_command(tool, args, target), target, tool)

    def _cli_many(self, tool: str, args_list: list[str], target: Role) -> list[CommandResult]:
        """Run independent calls of a Kafka CLI tool concurrently; results in input order.

        Each call is its own JVM, so running them side by side saves most of the wait.
        """
        commands = [self._cli_command(tool, args, target) for args in args_list]
        with ThreadPoolExecutor(max_workers=min(self.CLI_PARALLELISM, len(commands))) as pool:
            return list(pool.map(lambda cmd: self._run_on_role(cmd, target, tool), commands))

    def _run_on_role(self, cmd: str, target: Role, tool: str) -> CommandResult:
        last_error: Exception | None = None
        now = time.monotonic()
        # Hosts that failed to connect recently go last, so a down host does not cost
        # a connect timeout on every call.
        nodes = sorted(self._s.nodes_for(target), key=lambda n: self._down_until.get(n.host, 0.0) > now)
        for node in nodes:
            try:
                return self.run(node.host, cmd)
            except RemoteError as exc:
                # Fail over to the next host only for connectivity problems; a
                # rejected command would fail the same way everywhere.
                if "SSH connection" not in str(exc):
                    raise
                log.warning("CLI host %s unavailable, trying next: %s", node.host, exc)
                self._down_until[node.host] = time.monotonic() + self.HOST_DOWN_S
                last_error = exc
        raise RemoteError(f"No node reachable to run {tool}: {last_error}")

    @staticmethod
    def parse_kafka_configs_describe(out: str) -> dict[str, str]:
        """Parse ``kafka-configs --describe`` output into ``{key: value}``."""
        # Lines look like:  "  min.insync.replicas=2 sensitive=false synonyms={...}"
        configs: dict[str, str] = {}
        for line in out.splitlines():
            m = re.match(r"^\s+([A-Za-z0-9._-]+)=(.*?) sensitive=(true|false)", line)
            if m:
                configs[m.group(1)] = "<sensitive>" if m.group(3) == "true" else m.group(2)
        return configs

    def _describe_configs(self, entity_id: int | None, target: Role) -> dict[str, str]:
        entity = "--entity-default" if entity_id is None else f"--entity-name {int(entity_id)}"
        out = self._cli("kafka-configs.sh", f"--entity-type brokers {entity} --describe", target).stdout
        return self.parse_kafka_configs_describe(out)

    def _alter_configs(
        self,
        entity_id: int | None,
        set_configs: dict[str, str] | None,
        delete_configs: list[str] | None,
        target: Role,
    ) -> str:
        entity = "--entity-default" if entity_id is None else f"--entity-name {int(entity_id)}"
        args = f"--entity-type brokers {entity} --alter"
        if set_configs:
            # Values containing commas must be wrapped in [] for kafka-configs.
            parts = [f"{k}=[{v}]" if "," in str(v) else f"{k}={v}" for k, v in set_configs.items()]
            args += f" --add-config {shlex.quote(','.join(parts))}"
        if delete_configs:
            args += f" --delete-config {shlex.quote(','.join(delete_configs))}"
        return self._cli("kafka-configs.sh", args, target).stdout.strip()

    def describe_controller_configs(self, controller_id: int | None) -> dict[str, str]:
        """``kafka-configs --entity-type brokers --entity-name <controller id> --describe``.

        ``controller_id=None`` describes the controllers' cluster-wide default entity.
        Only dynamic overrides are returned (that is what kafka-configs prints).
        """
        return self._describe_configs(controller_id, Role.CONTROLLER)

    def alter_controller_configs(
        self,
        controller_id: int | None,
        set_configs: dict[str, str] | None,
        delete_configs: list[str] | None,
    ) -> str:
        """``kafka-configs --alter --add-config/--delete-config`` against the controllers."""
        log.info("alter_controller_configs controller=%s set=%s delete=%s", controller_id, redact(set_configs), delete_configs)
        return self._alter_configs(controller_id, set_configs, delete_configs, Role.CONTROLLER)

    def describe_broker_default_configs(self) -> dict[str, str]:
        """``kafka-configs --bootstrap-server ... --entity-type brokers --entity-default --describe``.

        Only the dynamic cluster-wide defaults are returned (DYNAMIC_DEFAULT_BROKER_CONFIG).
        """
        return self._describe_configs(None, Role.BROKER)

    def alter_broker_default_configs(
        self,
        set_configs: dict[str, str] | None,
        delete_configs: list[str] | None,
    ) -> str:
        """``kafka-configs --bootstrap-server ... --entity-default --alter`` (no validate-only mode)."""
        log.info("alter_broker_default_configs set=%s delete=%s", redact(set_configs), delete_configs)
        return self._alter_configs(None, set_configs, delete_configs, Role.BROKER)

    # ------------------------------------------------------------------ #
    # Client quotas (kafka-configs --bootstrap-server --entity-type users/clients)
    # ------------------------------------------------------------------ #
    # Every user/client-id entity shape. A name of None matches any named entity of
    # that type, DEFAULT_ENTITY the default one. kafka-configs pairs --entity-name /
    # --entity-default with the --entity-type flags in order, so typed names go first.
    _QUOTA_SHAPES: list[list[tuple[str, str | None]]] = [
        [("users", None)],
        [("users", DEFAULT_ENTITY)],
        [("clients", None)],
        [("clients", DEFAULT_ENTITY)],
        [("users", None), ("clients", None)],
        [("users", DEFAULT_ENTITY), ("clients", None)],
        [("clients", DEFAULT_ENTITY), ("users", None)],
        [("users", DEFAULT_ENTITY), ("clients", DEFAULT_ENTITY)],
    ]
    _QUOTA_CLI_TYPES = {"user": "users", "client_id": "clients"}
    _QUOTA_OUTPUT_TYPES = {"user-principal": "user", "client-id": "client_id", "ip": "ip"}

    @staticmethod
    def _quota_entity_args(parts: list[tuple[str, str | None]]) -> str:
        args = []
        for entity_type, name in parts:
            args.append(f"--entity-type {entity_type}")
            if name == DEFAULT_ENTITY:
                args.append("--entity-default")
            elif name is not None:
                args.append(f"--entity-name {shlex.quote(name)}")
        return " ".join(args)

    @classmethod
    def parse_client_quotas(cls, out: str) -> list[dict]:
        """Parse the ``Quota configs for ...`` lines of ``kafka-configs --describe``.

        Lines look like ``Quota configs for user-principal 'alice', the default client-id
        are producer_byte_rate=1048576.0, request_percentage=50.0``. SCRAM credential
        lines (printed for --entity-type users) are ignored.
        """
        entries = []
        for line in out.splitlines():
            m = re.match(r"^Quota configs for (.+?) are (\S+=.*)$", line.strip())
            if not m:
                continue
            entity = {}
            for part in re.finditer(r"(user-principal|client-id|ip) '([^']*)'|the default (user-principal|client-id|ip)", m.group(1)):
                if part.group(1):
                    entity[cls._QUOTA_OUTPUT_TYPES[part.group(1)]] = part.group(2)
                else:
                    entity[cls._QUOTA_OUTPUT_TYPES[part.group(3)]] = DEFAULT_ENTITY
            quotas = {}
            for item in m.group(2).split(", "):
                key, sep, value = item.partition("=")
                if sep:
                    quotas[key.strip()] = quota_number(value.strip())
            entries.append({"entity": entity, "quotas": quotas})
        return entries

    def describe_client_quotas(self, entity: dict[str, str] | None = None) -> list[dict]:
        """Quotas of one entity (exact match), or of every user/client-id entity if None.

        The full listing needs one kafka-configs call per entity shape; they run concurrently.
        """
        if entity:
            shapes = [[(self._QUOTA_CLI_TYPES[k], v) for k, v in entity.items()]]
        else:
            shapes = self._QUOTA_SHAPES
        results = self._cli_many(
            "kafka-configs.sh", [f"{self._quota_entity_args(p)} --describe" for p in shapes], Role.BROKER
        )
        return self.parse_client_quotas("\n".join(r.stdout for r in results))

    def alter_client_quotas(
        self,
        entity: dict[str, str],
        set_quotas: dict[str, int | float] | None,
        delete_quotas: list[str] | None,
    ) -> str:
        """``kafka-configs --entity-type users/clients --alter`` (no validate-only mode)."""
        log.info("alter_client_quotas entity=%s set=%s delete=%s", entity, set_quotas, delete_quotas)
        parts = [(self._QUOTA_CLI_TYPES[k], v) for k, v in entity.items()]
        args = f"{self._quota_entity_args(parts)} --alter"
        if set_quotas:
            args += f" --add-config {shlex.quote(','.join(f'{k}={v}' for k, v in set_quotas.items()))}"
        if delete_quotas:
            args += f" --delete-config {shlex.quote(','.join(delete_quotas))}"
        return self._cli("kafka-configs.sh", args, Role.BROKER).stdout.strip()

    # ------------------------------------------------------------------ #
    # Partition reassignments (kafka-reassign-partitions.sh; librdkafka has no API)
    # ------------------------------------------------------------------ #
    def _reassign(self, reassignment: dict[str, Any], action: str) -> str:
        """Run kafka-reassign-partitions with ``reassignment`` in a temp file on the CLI host."""
        payload = json.dumps(reassignment, separators=(",", ":"))
        cli = self._cli_command("kafka-reassign-partitions.sh", f'--reassignment-json-file "$f" {action}', Role.BROKER)
        cmd = (f"f=$(mktemp /tmp/kafka-mcp-reassign.XXXXXX) && printf %s {shlex.quote(payload)} > \"$f\" && "
               f"{cli}; rc=$?; rm -f \"$f\"; exit $rc")
        return self._run_on_role(cmd, Role.BROKER, "kafka-reassign-partitions.sh").stdout.strip()

    def execute_reassignment(self, reassignment: dict[str, Any], throttle_bytes: int | None = None) -> str:
        action = "--execute" + (f" --throttle {int(throttle_bytes)}" if throttle_bytes else "")
        return self._reassign(reassignment, action)

    def verify_reassignment(self, reassignment: dict[str, Any]) -> str:
        """``--verify``: reports progress and removes the throttle once everything is done."""
        return self._reassign(reassignment, "--verify")

    @staticmethod
    def parse_reassignment_list(out: str) -> list[str]:
        """``--list`` output → ``["topic-0: replicas: 1,2,3. adding: 4. removing: 1.", ...]``."""
        return [ln.strip() for ln in out.splitlines() if re.match(r"^\s*\S+-\d+: ", ln)]

    def list_reassignments(self) -> list[str]:
        """Partition reassignments currently in progress (empty list = none)."""
        return self.parse_reassignment_list(self._cli("kafka-reassign-partitions.sh", "--list", Role.BROKER).stdout)

    def describe_metadata_quorum(self) -> dict:
        """Parse ``kafka-metadata-quorum.sh describe --status`` and ``--replication``."""
        status_res, repl_res = self._cli_many(
            "kafka-metadata-quorum.sh", ["describe --status", "describe --replication"], Role.CONTROLLER
        )
        status_out, repl_out = status_res.stdout, repl_res.stdout
        status: dict[str, str] = {}
        for line in status_out.splitlines():
            if ":" in line:
                key, _, value = line.partition(":")
                status[key.strip()] = value.strip()

        lines = [ln for ln in repl_out.splitlines() if ln.strip()]
        replication: list[dict[str, str]] = []
        if lines:
            # Column set differs between Kafka versions (DirectoryId appeared in 3.8),
            # so map columns by header name instead of position.
            header = lines[0].split()
            for ln in lines[1:]:
                replication.append(dict(zip(header, ln.split())))
        return {"status": status, "replication": replication}

    # ------------------------------------------------------------------ #
    # JVM options (systemd EnvironmentFile or unit Environment= lines)
    # ------------------------------------------------------------------ #
    @staticmethod
    def parse_env_file(content: str) -> dict[str, str]:
        """Parse ``KEY="value"`` / ``KEY=value`` lines (comments ignored)."""
        env: dict[str, str] = {}
        for line in content.splitlines():
            m = re.match(r'^\s*(?:export\s+)?([A-Z_][A-Z0-9_]*)\s*=\s*(.*?)\s*$', line)
            if m:
                value = m.group(2)
                if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
                    value = value[1:-1]
                env[m.group(1)] = value
        return env

    @staticmethod
    def render_env_update(content: str, variable: str, value: str | None) -> str:
        """Return ``content`` with ``variable`` set to ``value`` (or removed if None)."""
        pattern = re.compile(rf"^\s*(?:export\s+)?{re.escape(variable)}\s*=.*$")
        new_line = f'{variable}="{value}"' if value is not None else None
        lines, replaced = [], False
        for line in content.splitlines():
            if pattern.match(line):
                replaced = True
                if new_line is not None:
                    lines.append(new_line)
                continue
            lines.append(line)
        if not replaced and new_line is not None:
            lines.append(new_line)
        return "\n".join(lines) + "\n"

    # systemd unit files (or drop-ins) that set the variables with Environment= lines
    _UNIT_ENV_RE = re.compile(r"^\s*Environment\s*=\s*(.*?)\s*$")
    _UNIT_SECTION_RE = re.compile(r"^\s*\[([^\]]+)\]\s*$")

    @staticmethod
    def is_unit_file(path: str) -> bool:
        """True for a systemd unit (``kafka.service``) or drop-in (``kafka.service.d/x.conf``)."""
        return path.endswith(".service") or ".service.d/" in path

    @staticmethod
    def _unit_assignments(rest: str) -> list[tuple[str, str]]:
        """``"A=1 2" B=3`` (the part after ``Environment=``) → ``[("A", "1 2"), ("B", "3")]``."""
        try:
            tokens = shlex.split(rest)
        except ValueError:
            return []
        pairs = []
        for tok in tokens:
            name, sep, value = tok.partition("=")
            if sep:
                pairs.append((name, value.replace("%%", "%")))
        return pairs

    @classmethod
    def _unit_env_lines(cls, content: str):
        """Yield ``(index, assignments)`` for each Environment= line in the [Service] section."""
        section = None
        for i, line in enumerate(content.splitlines()):
            sm = cls._UNIT_SECTION_RE.match(line)
            if sm:
                section = sm.group(1).strip()
                continue
            em = cls._UNIT_ENV_RE.match(line)
            if em and section == "Service":
                yield i, cls._unit_assignments(em.group(1))

    @classmethod
    def parse_unit_environment(cls, content: str) -> dict[str, str]:
        """Variables set by ``Environment=`` in [Service] (later lines win, like systemd)."""
        env: dict[str, str] = {}
        for _, pairs in cls._unit_env_lines(content):
            env.update(pairs)
        return env

    @classmethod
    def render_unit_environment_update(cls, content: str, variable: str, value: str | None) -> str:
        """Return the unit ``content`` with ``Environment="variable=value"`` set (or removed if None).

        Edits a line that sets only ``variable``; refuses a line that also sets other
        variables. A new line goes after the last Environment= line of [Service]. Bare
        ``VAR=...`` lines (not valid in a unit, e.g. appended by an EnvironmentFile edit)
        are removed.
        """
        lines = content.splitlines()
        new_line = f'Environment="{variable}={value.replace("%", "%%")}"' if value is not None else None
        matches, last_env, service_hdr = [], None, None
        for i, pairs in cls._unit_env_lines(content):
            last_env = i
            names = [n for n, _ in pairs]
            if variable in names:
                if len(names) > 1:
                    raise ValueError(
                        f"Line {i + 1} sets {variable} together with {', '.join(n for n in names if n != variable)}; "
                        f"split it into one Environment= line per variable first."
                    )
                matches.append(i)
        for i, line in enumerate(lines):
            sm = cls._UNIT_SECTION_RE.match(line)
            if sm and sm.group(1).strip() == "Service":
                service_hdr = i
                break
        if service_hdr is None:
            raise ValueError("No [Service] section in the unit file.")

        stray = re.compile(rf"^\s*(?:export\s+)?{re.escape(variable)}\s*=")
        out: list[str] = []
        for i, line in enumerate(lines):
            if i in matches:
                if new_line is not None and i == matches[0]:
                    out.append(new_line)
                continue
            if stray.match(line):
                continue
            out.append(line)
            if not matches and new_line is not None and i == (last_env if last_env is not None else service_hdr):
                out.append(new_line)
        return "\n".join(out) + "\n"

    def parse_jvm_env(self, path: str, content: str) -> dict[str, str]:
        """Variables configured in ``path``: a systemd unit/drop-in or an EnvironmentFile."""
        return self.parse_unit_environment(content) if self.is_unit_file(path) else self.parse_env_file(content)

    def render_jvm_env_update(self, path: str, content: str, variable: str, value: str | None) -> str:
        if self.is_unit_file(path):
            return self.render_unit_environment_update(content, variable, value)
        return self.render_env_update(content, variable, value)

    def daemon_reload(self, host: str) -> None:
        """Reload unit files after editing one (the running process is not affected)."""
        self.run(host, "systemctl daemon-reload", sudo=True)

    def running_jvm_args(self, host: str, role: Role) -> str | None:
        """Command line of the running Kafka JVM (what is *actually* in effect)."""
        service = shlex.quote(self._s.service_for(role))
        res = self.run(
            host,
            f"pid=$(systemctl show -p MainPID --value {service}); "
            f'[ "$pid" -gt 0 ] 2>/dev/null && tr "\\0" " " < /proc/$pid/cmdline',
            sudo=True,
            check=False,
        )
        return res.stdout.strip() or None

    # ------------------------------------------------------------------ #
    # Static .properties files
    # ------------------------------------------------------------------ #
    @staticmethod
    def parse_properties(content: str) -> dict[str, str]:
        props: dict[str, str] = {}
        for line in content.splitlines():
            stripped = line.strip()
            if not stripped or stripped[0] in "#!":
                continue
            m = re.match(r"^([^=:\s]+)\s*[=:]\s*(.*)$", stripped)
            if m:
                props[m.group(1)] = m.group(2)
        return props

    @staticmethod
    def render_properties_update(content: str, key: str, value: str | None) -> str:
        """Set/replace ``key`` (or remove it if value is None), preserving comments/order."""
        pattern = re.compile(rf"^\s*{re.escape(key)}\s*[=:]")
        lines, replaced = [], False
        for line in content.splitlines():
            if pattern.match(line):
                replaced = True
                if value is not None:
                    lines.append(f"{key}={value}")
                continue
            lines.append(line)
        if not replaced and value is not None:
            lines.append(f"{key}={value}")
        return "\n".join(lines) + "\n"

    # ------------------------------------------------------------------ #
    # Service control
    # ------------------------------------------------------------------ #
    def service_state(self, host: str, role: Role) -> str:
        res = self.run(host, f"systemctl is-active {shlex.quote(self._s.service_for(role))}", check=False)
        return res.stdout.strip() or "unknown"

    def restart_service(self, host: str, role: Role) -> None:
        service = self._s.service_for(role)
        log.warning("[%s] Restarting %s (%s)", host, service, role.value)
        # daemon-reload first, so an edited unit file (Environment= JVM options) is used
        self.run(host, f"systemctl daemon-reload && systemctl restart {shlex.quote(service)}", sudo=True)

    # ------------------------------------------------------------------ #
    # Helpers
    # ------------------------------------------------------------------ #
    @staticmethod
    def _mask_line(line: str) -> str:
        """Hide the value of a ``key=value`` line whose key is sensitive."""
        m = re.match(r"^(\s*(?:export\s+)?([^=:\s#!]+)\s*[=:]\s*)", line)
        if m and SENSITIVE_KEY_RE.search(m.group(2)):
            return m.group(1) + REDACTED + "\n"
        return redact(line)

    @classmethod
    def unified_diff(cls, before: str, after: str, path: str) -> str:
        """Diff returned to the agent; secrets on changed *and* context lines are masked."""
        return "".join(
            difflib.unified_diff(
                [cls._mask_line(ln) for ln in before.splitlines(keepends=True)],
                [cls._mask_line(ln) for ln in after.splitlines(keepends=True)],
                fromfile=f"{path} (current)",
                tofile=f"{path} (proposed)",
            )
        )
