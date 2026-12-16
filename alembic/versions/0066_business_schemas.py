"""按业务域迁移固定表，保留 public 中的迁移记录和 lake 中的动态表。"""

from alembic import op

revision = "0066_business_schemas"
down_revision = "0065_workspace_rbac"
branch_labels = None
depends_on = None

# 固化本次迁移的表清单，后续增删模型不应改变历史迁移的行为。
_TABLES_BY_SCHEMA: dict[str, tuple[str, ...]] = {
    "agent": (
        "agent_mcp_servers",
        "agent_skills",
        "agent_tools",
        "agents",
        "mcp_oauth_clients",
        "mcp_oauth_tokens",
        "mcp_server_secrets",
        "mcp_servers",
        "model_providers",
        "model_roles",
        "skills",
        "team_definition_members",
        "team_definitions",
        "tools",
        "workflow_agents",
        "workflows",
    ),
    "application": (
        "application_artifacts",
        "application_builds",
        "application_draft_revisions",
        "application_runtimes",
        "application_versions",
        "applications",
    ),
    "dataset": (
        "dataset_changeset_rows",
        "dataset_changesets",
        "dataset_import_jobs",
        "dataset_migration_jobs",
        "dataset_review_edits",
        "dataset_share_changes",
        "dataset_shares",
        "dataset_version_events",
        "dataset_versions",
        "dataset_write_locks",
        "datasets",
    ),
    "market": (
        "market_installs",
        "market_listings",
        "market_versions",
    ),
    "memory": (
        "memory_items",
        "memory_jobs",
        "memory_revisions",
        "memory_sources",
        "memory_spaces",
    ),
    "ontology": (
        "ontologies",
        "ontology_action_logs",
        "ontology_action_runtimes",
        "ontology_cdc_outbox",
        "ontology_domains",
        "ontology_dynamic_sentinels",
        "ontology_exploration_documents",
        "ontology_exploration_drafts",
        "ontology_exploration_questions",
        "ontology_facts",
        "ontology_link_instances",
        "ontology_mapping_sources",
        "ontology_notifications",
        "ontology_object_instances",
        "ontology_sentinel_events",
        "ontology_sentinel_firings",
        "ontology_sentinel_matches",
        "ontology_sentinel_pattern_cursors",
        "ontology_sentinel_pattern_states",
        "ontology_sentinel_runtimes",
        "ontology_trial_links",
        "ontology_trial_objects",
        "ontology_trial_runs",
        "ontology_versions",
    ),
    "organization": (
        "departments",
        "group_members",
        "groups",
        "users",
        "workspace_members",
        "workspaces",
    ),
    "permission": (
        "permission_rules",
        "permissions",
        "role_permissions",
        "roles",
        "workspace_member_roles",
    ),
    "pipeline": (
        "pipeline_file_assets",
        "pipeline_runs",
        "pipeline_script_versions",
        "pipeline_tasks",
        "pipeline_versions",
        "pipelines",
    ),
    "runtime": (
        "artifacts",
        "interaction_requests",
        "run_event_offsets",
        "runtime_suspensions",
        "sandbox_commands",
        "sandbox_releases",
        "sandboxes",
        "session_contexts",
        "session_inputs",
        "session_messages",
        "session_plans",
        "session_snapshots",
        "session_turns",
        "sessions",
        "subagent_runs",
        "tasks",
        "team_activations",
        "team_member_messages",
        "team_members",
        "team_messages",
        "team_requests",
        "teams",
        "tool_calls",
        "turn_memory_contexts",
        "workflow_turns",
    ),
}


def upgrade() -> None:
    # 若目标 schema 已被占用则终止，确保降级只删除本迁移创建的空 schema。
    for schema, tables in _TABLES_BY_SCHEMA.items():
        op.execute(f'CREATE SCHEMA "{schema}"')
        for table in tables:
            # 原地移动，保留表 OID、外键和数据，索引与表列拥有的序列随表移动。
            op.execute(f'ALTER TABLE public."{table}" SET SCHEMA "{schema}"')


def downgrade() -> None:
    for schema, tables in reversed(_TABLES_BY_SCHEMA.items()):
        for table in reversed(tables):
            op.execute(f'ALTER TABLE "{schema}"."{table}" SET SCHEMA public')
        op.execute(f'DROP SCHEMA "{schema}"')
