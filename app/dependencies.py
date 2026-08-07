"""Process-wide component container.

One `Container` is built at startup and read by the API modules. Assembling everything
here rather than with FastAPI `Depends` factories keeps the wiring visible in one file and
makes the container trivial to construct in tests without an HTTP app.
"""
from __future__ import annotations

import logging
from typing import Any

from app.core.accounts import (
    OrgRepository,
    RefreshTokenRepository,
    UserRepository,
    UserTokenRepository,
)
from app.core.agents import AgentRepository
from app.core.audit import AuditLog, AuditRepository
from app.core.auth import TokenService
from app.core.chat import ChatRepository
from app.core.cluster import ClusterBus, ClusterGateway, ClusterRegistry
from app.core.config_maps import ConfigMapRepository, build_resolver
from app.core.crypto import Vault, WrappedDEK
from app.core.engine import ExecutionEngine
from app.core.executions import ExecutionRepository, TaskRepository
from app.core.hub_sync import HubSync
from app.core.hubs import HubRepository, ResourceResolver
from app.core.infrastructure import Infrastructure
from app.core.llm_config import LLMConfigRepository, LLMService
from app.core.logstore import DiskLogStore, LogBroadcaster, LogStore, build_log_store
from app.core.notifications import Notifier, SMTPConfig
from app.core.reconciler import LeaseManager, Reconciler
from app.core.registry import AgentRegistry
from app.core.repository import Repository
from app.core.retention import RetentionSweeper
from app.core.schedules import ScheduleRepository, SchedulerService
from app.core.scripts import ScriptRepository
from app.core.skill_compiler import (
    CompiledPlanRepository,
    SkillCompiler,
    SkillRuntime,
)
from app.core.skills import SkillRepository
from app.core.workflows import WorkflowRepository
from app.settings import Settings, get_settings
from app.ws.agent_ws import AgentGateway

logger = logging.getLogger("zidane.container")


class _DEKRepository(Repository[WrappedDEK]):
    """Persistence for KEK-wrapped data encryption keys."""

    collection = "deks"
    key_field = "dek_id"

    def _decode(self, data: dict[str, Any]) -> WrappedDEK:
        return WrappedDEK(dek_id=data["dek_id"], org_id=data.get("org_id", ""),
                          wrapped=data.get("wrapped", ""), nonce=data.get("nonce", ""),
                          created_at=data.get("created_at", 0.0))

    def _encode(self, record: WrappedDEK) -> dict[str, Any]:
        return record.to_dict()

# Resources created in the UI belong to this implicit hub until a git repo is attached,
# so `hub_id` is never null and attaching a hub later is not a migration.
DEFAULT_HUB_ID = "local"


class Container:
    def __init__(self, settings: Settings | None = None,
                 infrastructure: Infrastructure | None = None,
                 log_store: LogStore | None = None,
                 start_scheduler: bool = True):
        self.settings = settings or get_settings()
        self.infrastructure = infrastructure or Infrastructure(
            mongo_uri=self.settings.mongo_uri,
            mongo_db_name=self.settings.mongo_db,
            redis_url=self.settings.redis_url,
            mongo_username=self.settings.mongo_username,
            mongo_password=self.settings.mongo_password,
            mongo_auth_source=self.settings.mongo_auth_source,
            redis_username=self.settings.redis_username,
            redis_password=self.settings.redis_password,
            require_mongo=self.settings.require_mongo)
        self._log_store_override = log_store
        self._start_scheduler = start_scheduler
        self._started = False

    async def start(self) -> "Container":
        if self._started:
            return self
        await self.infrastructure.connect()
        await self.infrastructure.ensure_indexes()
        db = self.infrastructure.mongo_db

        self.orgs = OrgRepository(db)
        self.users = UserRepository(db)
        self.user_tokens = UserTokenRepository(db)
        self.refresh_tokens = RefreshTokenRepository(db)
        self.agents = AgentRepository(db)
        self.hubs = HubRepository(db)
        self.scripts = ScriptRepository(db)
        self.skills = SkillRepository(db)
        self.workflows = WorkflowRepository(db)
        self.config_maps = ConfigMapRepository(db)
        self.schedules = ScheduleRepository(db)
        self.executions = ExecutionRepository(db)
        self.tasks = TaskRepository(db)
        self.llm_configs = LLMConfigRepository(db)
        self.deks = _DEKRepository(db)
        self.vault = Vault(self.settings.master_key, dek_store=self.deks)
        self.llm_service = LLMService(self.llm_configs, self.vault)
        self.plans = CompiledPlanRepository(db)
        self.chats = ChatRepository(db)
        self.audit_records = AuditRepository(db)
        self.audit = AuditLog(self.audit_records,
                              enabled=self.settings.audit_enabled)

        self.token_service = TokenService(
            self.settings.jwt_secret,
            access_ttl=self.settings.access_token_ttl,
            session_ttl=self.settings.session_token_ttl,
            refresh_ttl=self.settings.refresh_token_ttl)

        self.resolver = ResourceResolver(self.hubs, {
            "script": self.scripts, "skill": self.skills,
            "workflow": self.workflows, "config_map": self.config_maps,
            "schedule": self.schedules})

        self.compiler = SkillCompiler(
            plans=self.plans, scripts=self.scripts, resolver=self.resolver,
            policy=self.settings.skill_policy)
        self.skill_runtime = SkillRuntime(
            skills=self.skills, compiler=self.compiler, llm_service=self.llm_service,
            plans=self.plans, resolver=self.resolver)

        self.hub_sync = HubSync(
            hubs=self.hubs, scripts=self.scripts, skills=self.skills,
            workflows=self.workflows, config_maps=self.config_maps,
            schedules=self.schedules)

        redis = self.infrastructure.redis_client
        # With Redis the registry is cluster-wide and dispatch can cross replicas;
        # without it the in-process implementation is used unchanged (single replica).
        if redis is not None:
            self.registry = ClusterRegistry(
                redis, self.settings.replica_id,
                heartbeat_miss_limit=self.settings.heartbeat_miss_limit)
        else:
            self.registry = AgentRegistry(
                heartbeat_miss_limit=self.settings.heartbeat_miss_limit)
        self.leases = LeaseManager(redis, self.settings.replica_id)
        self.log_store = self._log_store_override or build_log_store(
            self.settings.log_store, self.settings.log_dir,
            bucket=self.settings.log_bucket, prefix=self.settings.log_prefix,
            region=self.settings.log_region,
            endpoint_url=self.settings.log_endpoint_url,
            connection_string=self.settings.log_connection_string)
        self.broadcaster = LogBroadcaster()

        self.local_gateway = AgentGateway(
            token_svc=self.token_service, token_repo=self.user_tokens,
            agent_repo=self.agents, registry=self.registry,
            heartbeat_interval=self.settings.heartbeat_interval)
        self.bus: ClusterBus | None = None
        self.gateway: Any = self.local_gateway
        if redis is not None:
            self.bus = ClusterBus(redis, self.settings.replica_id, self.local_gateway)
            self.gateway = ClusterGateway(self.local_gateway, self.registry, self.bus)

        self.notifier = Notifier(
            smtp=SMTPConfig(host=self.settings.smtp_host, port=self.settings.smtp_port,
                            username=self.settings.smtp_username,
                            password=self.settings.smtp_password,
                            sender=self.settings.smtp_from,
                            use_tls=self.settings.smtp_tls),
            public_url=self.settings.public_url)

        async def _owner_email(user_id: str) -> str:
            user = await self.users.get(user_id) if user_id else None
            return user.email if user is not None else ""

        self.engine = ExecutionEngine(
            registry=self.registry, gateway=self.gateway, log_store=self.log_store,
            broadcaster=self.broadcaster, execution_repo=self.executions,
            task_repo=self.tasks, script_repo=self.scripts,
            config_map_resolver=build_resolver(self.config_maps),
            resolver=self.resolver, workflow_repo=self.workflows,
            notifier=self.notifier, user_email_resolver=_owner_email,
            skill_runtime=self.skill_runtime, leases=self.leases,
            unschedulable_timeout=self.settings.unschedulable_timeout,
            placement_poll_interval=self.settings.placement_poll_interval,
            dispatch_grace_seconds=self.settings.dispatch_grace_seconds,
            max_concurrent_executions=self.settings.max_concurrent_executions)

        self.scheduler = SchedulerService(
            schedules=self.schedules, workflows=self.workflows, engine=self.engine,
            resolver=self.resolver)

        self.sweeper = RetentionSweeper(
            orgs=self.orgs, executions=self.executions, tasks=self.tasks,
            audit_records=self.audit_records, log_store=self.log_store,
            default_log_days=self.settings.log_retention_days,
            default_audit_days=self.settings.audit_retention_days)

        self.reconciler = Reconciler(
            executions=self.executions, tasks=self.tasks, registry=self.registry,
            engine=self.engine, leases=self.leases, redis=redis,
            replica_id=self.settings.replica_id, sweeper=self.sweeper)

        self.local_gateway.set_sink(self.engine)
        await self.local_gateway.start()
        await self.leases.start()
        if self.bus is not None:
            await self.bus.start()
        if self._start_scheduler:
            await self.reconciler.start()
        if self._start_scheduler:
            await self.scheduler.start()
        await self._bootstrap()
        self._started = True
        return self

    async def stop(self) -> None:
        if not self._started:
            return
        await self.scheduler.stop()
        await self.reconciler.stop()
        await self.leases.stop()
        if self.bus is not None:
            await self.bus.stop()
        await self.local_gateway.stop()
        await self.notifier.close()
        await self.infrastructure.close()
        self._started = False

    async def _bootstrap(self) -> None:
        """Seed the first org and owner so a fresh install is usable.

        Only runs when there are no users at all, and only when credentials were supplied
        — a default admin password baked into a running service is a liability.
        """
        if await self.users.count() > 0:
            return
        email = self.settings.bootstrap_email
        password = self.settings.bootstrap_password
        if not email or not password:
            logger.warning(
                "no users exist; set ZIDANE_BOOTSTRAP_EMAIL and ZIDANE_BOOTSTRAP_PASSWORD "
                "to create the first owner account")
            return
        org = await self.orgs.create("default")
        await self.users.create(org.org_id, email, password, role="owner")
        await self.hubs.ensure_local_hub(org.org_id)
        logger.info("bootstrapped org %s with owner %s", org.org_id, email)

    async def default_org_id(self) -> str:
        orgs = await self.orgs.find({})
        if orgs:
            return orgs[0].org_id
        return (await self.orgs.create("default")).org_id


_container: Container | None = None


def set_container(container: Container | None) -> None:
    global _container
    _container = container


def get_container() -> Container:
    if _container is None:
        raise RuntimeError("container not initialised")
    return _container


async def build_test_container(log_root: str = "task_logs_test") -> Container:
    """Fully in-memory container for tests: no Mongo, no Redis, disk logs under a tmp
    root. Exercises the same code paths the server uses."""
    container = Container(infrastructure=Infrastructure(),
                          log_store=DiskLogStore(log_root),
                          start_scheduler=False)
    await container.start()
    return container


def dependency(name: str) -> Any:
    return getattr(get_container(), name)
