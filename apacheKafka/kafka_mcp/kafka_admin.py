"""
Thin, logged wrapper around ``confluent_kafka.admin.AdminClient``.

Everything that talks to the *broker* listener lives here:
    * cluster / topic metadata and health (under-replicated, offline, under-min-ISR)
    * describing and incrementally altering dynamic configs of
        - topics                      (kafka-configs --entity-type topics)
        - a single broker             (kafka-configs --entity-type brokers --entity-name <id>)
        - the cluster-wide default    (kafka-configs --entity-type brokers --entity-default)
    * creating / deleting topics and adding partitions (kafka-topics)
    * ACLs (kafka-acls) and SCRAM credentials (kafka-configs --entity-type users)

Controller processes are not reachable through librdkafka, so controller configs and
the metadata quorum are handled by ``remote.py`` via the Kafka CLI over SSH.

Dry runs use Kafka's own ``validate_only`` flag: the request is sent to the cluster,
fully validated (unknown key, bad type, read-only config ...) but not applied.
"""

from __future__ import annotations

import logging
import threading
from typing import Any

from confluent_kafka import ElectionType, KafkaError, KafkaException, TopicPartition
from confluent_kafka.admin import (
    AclBinding,
    AclBindingFilter,
    AdminClient,
    AlterConfigOpType,
    ConfigEntry,
    ConfigResource,
    ConfigSource,
    NewPartitions,
    NewTopic,
    ResourceType,
    UserScramCredentialAlteration,
)

from .logging_config import redact
from .settings import KafkaMCPSettings
from .specs import SCRAM_MECHANISM_NAMES

log = logging.getLogger(__name__)


class KafkaAdmin:
    """Lazily-created, thread-safe AdminClient plus helper methods."""

    def __init__(self, settings: KafkaMCPSettings) -> None:
        self._settings = settings
        self._client: AdminClient | None = None
        self._lock = threading.Lock()

    # ------------------------------------------------------------------ #
    # Client lifecycle
    # ------------------------------------------------------------------ #
    @property
    def client(self) -> AdminClient:
        """Create the AdminClient on first use (the server can start while Kafka is down)."""
        if self._client is None:
            with self._lock:
                if self._client is None:
                    conf = self._settings.admin_client_config()
                    log.info(
                        "Creating AdminClient bootstrap=%s security.protocol=%s",
                        conf["bootstrap.servers"],
                        conf["security.protocol"],
                    )
                    # librdkafka's own log lines are routed into our logger.
                    conf_with_logger: dict[str, Any] = dict(conf)
                    conf_with_logger["logger"] = logging.getLogger(__name__ + ".librdkafka")
                    self._client = AdminClient(conf_with_logger)
        return self._client

    @property
    def timeout(self) -> float:
        return self._settings.request_timeout_s

    # ------------------------------------------------------------------ #
    # Cluster & topic metadata
    # ------------------------------------------------------------------ #
    def describe_cluster(self) -> dict[str, Any]:
        """Cluster id, active controller (as seen by brokers) and live brokers."""
        log.debug("describe_cluster()")
        result = self.client.describe_cluster(request_timeout=self.timeout).result()
        brokers = sorted(
            ({"id": n.id, "host": n.host, "port": n.port, "rack": n.rack} for n in result.nodes),
            key=lambda b: b["id"],
        )
        controller = result.controller
        info = {
            "cluster_id": result.cluster_id,
            # In KRaft, brokers report a random live broker here, not the quorum
            # leader. Use describe_metadata_quorum for the real active controller.
            "controller_reported_by_brokers": controller.id if controller else None,
            "live_brokers": brokers,
        }
        log.debug("describe_cluster -> %s", info)
        return info

    def list_topics(self, include_internal: bool = False) -> list[dict[str, Any]]:
        """Topic names with partition count and replication factor."""
        log.debug("list_topics(include_internal=%s)", include_internal)
        md = self.client.list_topics(timeout=self.timeout)
        topics = []
        for name, t in sorted(md.topics.items()):
            if not include_internal and name.startswith("__"):
                continue
            rf = max((len(p.replicas) for p in t.partitions.values()), default=0)
            topics.append({"topic": name, "partitions": len(t.partitions), "replication_factor": rf})
        log.debug("list_topics -> %d topics", len(topics))
        return topics

    def topic_partitions(self, topic: str) -> list[dict[str, Any]]:
        """Leader / replicas / ISR of every partition of ``topic``."""
        log.debug("topic_partitions(%s)", topic)
        md = self.client.list_topics(topic=topic, timeout=self.timeout)
        t = md.topics.get(topic)
        if t is None or t.error is not None:
            raise ValueError(f"Topic '{topic}' not found: {t.error if t else 'no metadata'}")
        return [
            {"partition": p.id, "leader": p.leader, "replicas": list(p.replicas), "isr": list(p.isrs)}
            for p in sorted(t.partitions.values(), key=lambda p: p.id)
        ]

    def replication_factor(self, topic: str) -> int:
        return max(len(p["replicas"]) for p in self.topic_partitions(topic))

    # ------------------------------------------------------------------ #
    # Dynamic configs
    # ------------------------------------------------------------------ #
    @staticmethod
    def _resource(resource_type: ResourceType, name: str) -> ConfigResource:
        return ConfigResource(resource_type, name)

    @staticmethod
    def _entry_to_dict(entry: ConfigEntry) -> dict[str, Any]:
        try:
            source = ConfigSource(entry.source).name
        except ValueError:
            source = str(entry.source)
        return {
            "value": None if entry.is_sensitive else entry.value,
            "source": source,
            "is_default": entry.is_default,
            "read_only": entry.is_read_only,
            "sensitive": entry.is_sensitive,
        }

    def describe_configs(
        self,
        resource_type: ResourceType,
        name: str,
        only_overrides: bool = True,
        keys: list[str] | None = None,
    ) -> dict[str, dict[str, Any]]:
        """Describe configs of a topic or broker.

        ``only_overrides`` keeps only non-default values (what
        ``kafka-configs --describe`` prints); ``keys`` narrows the result.
        """
        log.debug("describe_configs(type=%s name=%r overrides=%s keys=%s)", resource_type, name, only_overrides, keys)
        resource = self._resource(resource_type, name)
        future = self.client.describe_configs([resource], request_timeout=self.timeout)[resource]
        entries: dict[str, ConfigEntry] = future.result()
        out = {}
        for key, entry in sorted(entries.items()):
            if keys and key not in keys:
                continue
            if only_overrides and entry.is_default and not keys:
                continue
            out[key] = self._entry_to_dict(entry)
        log.debug("describe_configs -> %d entries", len(out))
        return out

    def current_values(self, resource_type: ResourceType, name: str, keys: list[str]) -> dict[str, str | None]:
        """Current effective value of each key (used for before/after reports)."""
        described = self.describe_configs(resource_type, name, only_overrides=False, keys=keys)
        return {k: described.get(k, {}).get("value") for k in keys}

    def incremental_alter_configs(
        self,
        resource_type: ResourceType,
        name: str,
        set_configs: dict[str, str] | None,
        delete_configs: list[str] | None,
        validate_only: bool,
    ) -> None:
        """SET and/or DELETE dynamic configs (``kafka-configs --alter``).

        ``validate_only=True`` is a server-side dry run: nothing is changed.
        Raises ``KafkaException`` if the cluster rejects the request.
        """
        entries = [
            ConfigEntry(k, str(v), incremental_operation=AlterConfigOpType.SET)
            for k, v in (set_configs or {}).items()
        ] + [ConfigEntry(k, None, incremental_operation=AlterConfigOpType.DELETE) for k in (delete_configs or [])]
        resource = ConfigResource(resource_type, name, incremental_configs=entries)
        log.info(
            "incremental_alter_configs type=%s name=%r set=%s delete=%s validate_only=%s",
            resource_type.name,
            name or "<cluster-default>",
            redact(set_configs),
            delete_configs,
            validate_only,
        )
        futures = self.client.incremental_alter_configs(
            [resource], validate_only=validate_only, request_timeout=self.timeout
        )
        try:
            futures[resource].result()
        except KafkaException as exc:
            log.error("incremental_alter_configs rejected by cluster: %s", exc)
            raise

    # ------------------------------------------------------------------ #
    # Batch operations: one result per item (None = success, else the error)
    # ------------------------------------------------------------------ #
    _BATCH = 100  # items per AdminClient request

    @staticmethod
    def error_text(exc: Exception) -> str:
        err = exc.args[0] if exc.args else None
        if isinstance(err, KafkaError):
            return f"{err.name()}: {err.str()}"
        return str(exc)

    def _collect(self, futures: dict[Any, Any]) -> dict[Any, str | None]:
        results: dict[Any, str | None] = {}
        for key, future in futures.items():
            try:
                future.result()
                results[key] = None
            except KafkaException as exc:
                results[key] = self.error_text(exc)
        return results

    def topics_metadata(self) -> dict[str, dict[str, int]]:
        """Every topic (internal ones included) with its partition count and replication factor."""
        md = self.client.list_topics(timeout=self.timeout)
        return {
            name: {
                "partitions": len(t.partitions),
                "replication_factor": max((len(p.replicas) for p in t.partitions.values()), default=0),
            }
            for name, t in md.topics.items()
        }

    def create_topics(self, specs: list[dict[str, Any]], validate_only: bool) -> dict[str, str | None]:
        """``specs``: ``[{name, partitions, replication_factor, configs}]``."""
        results: dict[str, str | None] = {}
        for i in range(0, len(specs), self._BATCH):
            batch = [
                NewTopic(s["name"], num_partitions=s["partitions"], replication_factor=s["replication_factor"],
                         config=s["configs"])
                for s in specs[i : i + self._BATCH]
            ]
            log.info("create_topics %d topics validate_only=%s", len(batch), validate_only)
            futures = self.client.create_topics(
                batch, validate_only=validate_only, operation_timeout=self.timeout, request_timeout=self.timeout
            )
            results.update(self._collect(futures))
        return results

    def delete_topics(self, names: list[str]) -> dict[str, str | None]:
        results: dict[str, str | None] = {}
        for i in range(0, len(names), self._BATCH):
            batch = names[i : i + self._BATCH]
            log.info("delete_topics %d topics: %s", len(batch), batch)
            futures = self.client.delete_topics(batch, operation_timeout=self.timeout, request_timeout=self.timeout)
            results.update(self._collect(futures))
        return results

    def create_partitions(self, new_totals: dict[str, int], validate_only: bool) -> dict[str, str | None]:
        items = [NewPartitions(t, n) for t, n in new_totals.items()]
        results: dict[str, str | None] = {}
        for i in range(0, len(items), self._BATCH):
            batch = items[i : i + self._BATCH]
            log.info("create_partitions %d topics validate_only=%s", len(batch), validate_only)
            futures = self.client.create_partitions(
                batch, validate_only=validate_only, operation_timeout=self.timeout, request_timeout=self.timeout
            )
            results.update(self._collect(futures))
        return results

    def describe_acls(self, acl_filter: AclBindingFilter) -> list[AclBinding]:
        log.debug("describe_acls(%s)", acl_filter)
        return list(self.client.describe_acls(acl_filter, request_timeout=self.timeout).result())

    def create_acls(self, bindings: list[AclBinding]) -> dict[AclBinding, str | None]:
        results: dict[AclBinding, str | None] = {}
        for i in range(0, len(bindings), self._BATCH):
            batch = bindings[i : i + self._BATCH]
            log.info("create_acls %d entries", len(batch))
            results.update(self._collect(self.client.create_acls(batch, request_timeout=self.timeout)))
        return results

    def delete_acls(self, filters: list[AclBindingFilter]) -> dict[AclBindingFilter, str | None]:
        results: dict[AclBindingFilter, str | None] = {}
        for i in range(0, len(filters), self._BATCH):
            batch = filters[i : i + self._BATCH]
            log.info("delete_acls %d filters", len(batch))
            results.update(self._collect(self.client.delete_acls(batch, request_timeout=self.timeout)))
        return results

    def scram_users(self) -> dict[str, list[dict[str, Any]]]:
        """``{user: [{mechanism, iterations}]}`` for every SCRAM user (Kafka never returns passwords)."""
        described = self.client.describe_user_scram_credentials(request_timeout=self.timeout).result()
        return {
            user: [
                {"mechanism": SCRAM_MECHANISM_NAMES.get(info.mechanism, str(info.mechanism)),
                 "iterations": info.iterations}
                for info in desc.scram_credential_infos
            ]
            for user, desc in described.items()
        }

    def alter_scram(self, alterations: list[UserScramCredentialAlteration]) -> dict[str, str | None]:
        # Never log the alteration objects: upsertions carry the password.
        log.info("alter_user_scram_credentials %d alterations", len(alterations))
        return self._collect(self.client.alter_user_scram_credentials(alterations, request_timeout=self.timeout))

    # ------------------------------------------------------------------ #
    # Health
    # ------------------------------------------------------------------ #
    def partition_layout(self) -> dict[tuple[str, int], dict[str, Any]]:
        """``{(topic, partition): {"leader": id, "replicas": [ids]}}`` of every partition."""
        md = self.client.list_topics(timeout=self.timeout)
        return {
            (name, p.id): {"leader": p.leader, "replicas": list(p.replicas)}
            for name, t in md.topics.items()
            for p in t.partitions.values()
        }

    def elect_preferred_leaders(self, partitions: list[tuple[str, int]]) -> dict[str, str | None]:
        """Preferred leader election → ``{"topic-p": None | error}`` (not needed counts as done)."""
        tps = [TopicPartition(t, p) for t, p in partitions]
        fut = self.client.elect_leaders(ElectionType.PREFERRED, tps, request_timeout=self.timeout)
        out: dict[str, str | None] = {}
        for tp, err in fut.result().items():
            code = err.args[0].code() if isinstance(err, KafkaException) and err.args else None
            out[f"{tp.topic}-{tp.partition}"] = (
                None if err is None or code == KafkaError.ELECTION_NOT_NEEDED else self.error_text(err)
            )
        return out

    def health(self) -> dict[str, Any]:
        """Partition health of the whole cluster.

        * under_replicated: ISR smaller than the replica set
        * offline:          no leader
        * under_min_isr:    ISR smaller than the topic's min.insync.replicas, i.e.
                            producers with acks=all are currently failing
        """
        log.debug("health()")
        md = self.client.list_topics(timeout=self.timeout)
        live_brokers = sorted(md.brokers.keys())
        expected = sorted(p.id for p in self._settings.broker_nodes)

        # Fetch min.insync.replicas of every topic in one round-trip.
        resources = [ConfigResource(ResourceType.TOPIC, name) for name in md.topics]
        min_isr: dict[str, int] = {}
        if resources:
            for res, fut in self.client.describe_configs(resources, request_timeout=self.timeout).items():
                try:
                    entry = fut.result().get("min.insync.replicas")
                    min_isr[res.name] = int(entry.value) if entry and entry.value else 1
                except KafkaException as exc:  # one bad topic must not hide the rest
                    log.warning("Could not read min.insync.replicas of %s: %s", res.name, exc)
                    min_isr[res.name] = 1

        urp, offline, under_min = [], [], []
        layout = {b: {"leaders": 0, "replicas": 0} for b in sorted(set(expected) | set(live_brokers))}
        for name, t in md.topics.items():
            for p in t.partitions.values():
                for r in p.replicas:
                    layout.setdefault(r, {"leaders": 0, "replicas": 0})["replicas"] += 1
                if p.leader >= 0:
                    layout.setdefault(p.leader, {"leaders": 0, "replicas": 0})["leaders"] += 1
                ref = {"topic": name, "partition": p.id, "replicas": list(p.replicas), "isr": list(p.isrs)}
                if p.leader < 0:
                    offline.append(ref)
                if len(p.isrs) < len(p.replicas):
                    urp.append(ref)
                if len(p.isrs) < min_isr.get(name, 1):
                    under_min.append({**ref, "min_insync_replicas": min_isr.get(name, 1)})

        report = {
            "healthy": not urp and not offline and not under_min and live_brokers == expected,
            "live_brokers": live_brokers,
            "missing_brokers": sorted(set(expected) - set(live_brokers)),
            "topics": len(md.topics),
            "under_replicated_partitions": len(urp),
            "offline_partitions": len(offline),
            "under_min_isr_partitions": len(under_min),
            # Partition replicas / leaders hosted per broker id (internal topics included).
            "partitions_per_broker": {str(k): v for k, v in layout.items()},
            "partition_soft_limit": self._settings.partition_soft_limit,
            "brokers_over_partition_soft_limit": [
                k for k, v in layout.items() if v["replicas"] > self._settings.partition_soft_limit
            ],
            # Cap the detail lists so a sick cluster doesn't flood the agent's context.
            "details": {"under_replicated": urp[:50], "offline": offline[:50], "under_min_isr": under_min[:50]},
        }
        level = logging.INFO if report["healthy"] else logging.WARNING
        log.log(
            level,
            "Cluster health: healthy=%s brokers=%s urp=%d offline=%d under_min_isr=%d",
            report["healthy"],
            live_brokers,
            len(urp),
            len(offline),
            len(under_min),
        )
        return report
