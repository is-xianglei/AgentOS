"""工作区业务接口白名单。接口按模块及函数精确匹配，新增入口未声明权限时拒绝。"""

from authorization.catalog import Permission
from core.errors import AgentException

# 这些接口在服务或依赖中按目标成员、请求作用域鉴权。值只用于展示关联的权限点。
SCOPED_ENDPOINTS: dict[str, dict[str, tuple[Permission, ...]]] = {
    "model_service.api": {
        "capabilities": (),
        "setup_status": (),
    },
    "model_usage.api": {
        "get_model_usage": (),
        "list_model_calls": (),
    },
    "workspace.api": {
        "get_workspace": (Permission.WORKSPACE_READ,),
        "update_workspace": (Permission.WORKSPACE_UPDATE,),
        "delete_workspace": (Permission.WORKSPACE_DELETE,),
        "list_members": (Permission.MEMBER_READ,),
        "invite_member": (Permission.MEMBER_INVITE,),
        "remove_member": (Permission.MEMBER_REMOVE,),
    },
    "authorization.api": {
        "list_permissions": (Permission.ROLE_MANAGE,),
        "list_roles": (Permission.ROLE_MANAGE,),
        "create_role": (Permission.ROLE_MANAGE,),
        "update_role": (Permission.ROLE_MANAGE,),
        "delete_role": (Permission.ROLE_MANAGE,),
        "set_member_roles": (Permission.ROLE_MANAGE,),
        "list_role_members": (Permission.ROLE_MANAGE,),
        "replace_role_members": (Permission.ROLE_MANAGE,),
    },
    "user.api": {
        "list_users": (Permission.ROLE_MANAGE,),
        "get_user": (Permission.ROLE_MANAGE,),
    },
    "permission.api": {
        "list_rules": (Permission.TOOL_RULE_SESSION, Permission.TOOL_RULE_MANAGE),
        "upsert_rule": (Permission.TOOL_RULE_SESSION, Permission.TOOL_RULE_MANAGE),
        "delete_rule": (Permission.TOOL_RULE_SESSION, Permission.TOOL_RULE_MANAGE),
    },
}

ENDPOINTS: dict[str, dict[Permission, set[str]]] = {
    "mail_service.api": {
        Permission.MAIL_MANAGE: {"read_settings", "save_settings", "skip_setup", "test_connection"},
    },
    "datasource.api": {
        Permission.DATASOURCE_READ: {"list_data_sources"},
        Permission.DATASOURCE_MANAGE: {
            "create_data_source",
            "update_data_source",
            "delete_data_source",
            "test_data_source",
            "list_data_source_grants",
            "replace_data_source_grants",
        },
        Permission.DATASOURCE_USE: {"data_source_metadata"},
    },
    "workspace.api": {
        Permission.MEMORY_MANAGE: {"get_memory_settings", "save_memory_settings"},
        Permission.MEMBER_READ: {"list_join_requests"},
        Permission.MEMBER_INVITE: {
            "send_registration_invitation",
            "create_invitation_link",
            "list_invitation_links",
            "delete_invitation_link",
        },
        Permission.MEMBER_REVIEW: {"approve_join_request", "reject_join_request"},
    },
    "agent.api": {
        Permission.AGENT_WRITE: {
            "create_agent", "update_agent", "delete_agent", "replace_agent_tools",
            "replace_agent_skills", "replace_agent_mcp_servers",
        },
        Permission.AGENT_READ: {
            "list_agents", "get_agent",
        },
    },
    "application.api": {
        Permission.APPLICATION_WRITE: {
            "create_application", "create_application_development_session",
            "bind_application_development_context", "retry_application_build", "upload_source",
            "save_draft", "develop", "publish", "rollback", "confirm_build",
            "delete_application", "delete_application_version",
        },
        Permission.APPLICATION_READ: {
            "list_applications", "get_application", "list_application_sessions",
            "list_application_session_groups",
            "get_application_runtime", "open_version_window",
            "get_application_build", "subscribe_application_build_logs", "get_draft",
            "list_versions", "get_version", "release_events",
        },
    },
    "application.runtime_api": {
        Permission.APPLICATION_READ: {
            "create_runtime_session", "bootstrap", "object_list", "object_detail", "object_aggregate",
            "related_objects", "run_action", "action_status",
        },
    },
    "application.commands": {
        Permission.APPLICATION_READ: {"submit_command_result"},
    },
    "application.preview_api": {
        Permission.APPLICATION_READ: {
            "create_preview_url",
        },
    },
    "artifact.api": {
        Permission.ARTIFACT_READ: {
            "lookup",
        },
        Permission.ARTIFACT_WRITE: {
            "upload",
        },
    },
    "dataset.api": {
        Permission.DATASET_READ: {
            "list_datasets", "get_import", "list_migrations", "get_migration", "get_schema",
            "list_versions", "preview", "list_curated", "get_curated", "get_curated_quality",
            "review_diff",
        },
        Permission.DATASET_WRITE: {
            "start_import", "commit_import", "submit_migration", "create_table",
            "upload_dataset", "upload_manual_version", "declare_primary_key", "edit_rows",
            "save_review_edits", "start_review",
        },
        Permission.DATASET_EXPORT: {
            "export_dataset", "export_curated",
        },
        Permission.DATASET_MANAGE: {
            "delete_dataset", "approve_review", "reject_review", "delete_curated",
        },
        Permission.DATASET_SHARE: {
            "create_share", "list_shares", "revoke_share", "list_changes", "review_change",
        },
    },
    "dataset.assets.api": {
        Permission.PIPELINE_READ: {
            "get_asset",
        },
        Permission.DATASET_EXPORT: {
            "download_asset",
        },
        Permission.DATASET_SHARE: {
            "get_share", "create_share", "revoke_share",
        },
    },
    "dataset.pipeline.api": {
        Permission.PIPELINE_READ: {
            "list_pipelines", "get_run", "get_pipeline", "dry_run_rows", "list_runs",
            "script_versions", "steward_status",
        },
        Permission.PIPELINE_WRITE: {
            "create_pipeline", "update_pipeline", "archive_pipeline", "clone_pipeline",
            "publish_pipeline", "set_enabled", "validate_definitions", "save_script",
            "bootstrap_pipeline",
        },
        Permission.PIPELINE_RUN: {
            "dry_run", "execute_script", "cancel_script",
        },
    },
    "dataset.tasks.api": {
        Permission.PIPELINE_READ: {
            "task_stats", "pipeline_options", "selectable_pipelines", "all_histories",
            "list_tasks", "get_task", "task_histories", "run_audit",
        },
        Permission.PIPELINE_WRITE: {
            "create_task", "update_task", "delete_task", "toggle_task",
        },
        Permission.PIPELINE_RUN: {
            "trigger_task",
        },
    },
    "department.api": {
        Permission.DEPARTMENT_MANAGE: {
            "create_department", "delete_department", "batch_update_department_status",
        },
        Permission.DEPARTMENT_READ: {
            "list_departments", "get_department_tree", "get_department",
            "list_department_ancestors", "list_department_descendants",
            "list_department_members",
        },
        Permission.DEPARTMENT_WRITE: {
            "update_department", "set_member_department",
        },
    },
    "group.api": {
        Permission.GROUP_WRITE: {
            "create_group", "update_group", "delete_group", "invite_group_member", "join_group",
            "leave_group", "approve_group_member", "reject_group_member",
            "update_group_member_role", "remove_group_member", "transfer_group_owner",
        },
        Permission.GROUP_READ: {
            "list_groups", "get_group", "list_group_members", "list_my_groups",
        },
    },
    "interaction.api": {
        Permission.SESSION_READ: {
            "get_pending_interaction",
        },
        Permission.SESSION_WRITE: {
            "resolve_interaction", "cancel_interaction",
        },
    },
    "market.api": {
        Permission.MARKET_READ: {
            "list_categories", "list_listings", "get_listing_detail", "get_install_by_target",
        },
        Permission.MARKET_WRITE: {
            "submit", "withdraw_version", "delist_listing", "relist_listing",
            "list_my_listings", "get_my_listing_by_source", "install_listing",
            "upgrade_listing",
        },
    },
    "mcp_server.api": {
        Permission.MCP_READ: {
            "list_servers", "get_server", "list_tools",
        },
        Permission.MCP_WRITE: {
            "create_server", "update_server", "delete_server", "probe_server",
            "authorize_oauth", "complete_oauth", "revoke_oauth",
        },
    },
    "memory.api": {
        Permission.MEMORY_READ: {
            "list_memories", "search_memories", "export_memories", "get_memory",
        },
        Permission.MEMORY_WRITE: {
            "create_memory", "issue_purge_confirmation", "purge_memories", "rollback_dream",
            "update_memory", "delete_memory",
        },
    },
    "model_service.api": {
        Permission.MODEL_MANAGE: {
            "schemas", "providers", "create_provider", "update_provider", "delete_provider",
            "policy", "update_policy",
            "detect_models", "batch_create_providers",
            "test_provider", "detect_context", "detect_reasoning", "roles", "assign_role",
            "unassign_role",
        },
        Permission.MODEL_READ: {
            "preferences", "update_preferences",
        },
    },
    "ontology.api": {
        Permission.ONTOLOGY_READ: {
            "list_ontologies", "get_ontology", "export_ontology", "list_domains",
            "version_tree", "get_trial", "impact", "current_workspace", "version_workspace",
            "version_semantic", "business_model", "dynamic_sentinels", "export_sentinel_skill",
        },
        Permission.ONTOLOGY_WRITE: {
            "create_ontology", "preview_import", "import_ontology", "update_ontology", "delete_ontology",
            "create_domain", "update_domain", "delete_domain", "create_draft", "delete_draft",
            "save_workspace", "save_mappings", "save_layout",
            "upsert_dynamic_sentinel", "update_dynamic_sentinel",
        },
        Permission.ONTOLOGY_EXECUTE: {
            "trial_preflight", "run_trial", "trial_dynamic_sentinel",
        },
        Permission.ONTOLOGY_MANAGE: {
            "promote", "set_dynamic_sentinel_state", "delete_dynamic_sentinel",
        },
    },
    "ontology.mapping_suggestions.api": {
        Permission.ONTOLOGY_READ: {
            "mapping_suggestions",
        },
    },
    "ontology.exploration.api": {
        Permission.ONTOLOGY_WRITE: {
            "create_exploration_session", "create_exploration_document",
            "create_exploration_draft", "apply_exploration_draft",
            "activate_exploration_context", "resolve_exploration_question",
        },
        Permission.ONTOLOGY_READ: {
            "list_exploration_sessions", "get_exploration_session", "get_exploration_canvas",
            "list_exploration_questions", "get_exploration_readiness", "get_exploration_diagram",
            "list_exploration_documents", "get_exploration_document", "list_exploration_drafts",
            "get_exploration_draft",
        },
    },
    "ontology_runtime.api": {
        Permission.ONTOLOGY_READ: {
            "overview", "runtime_summary", "catalog", "list_objects", "list_links",
            "instance_stats", "instance_detail", "instance_facts", "instance_as_of",
            "pending_actions", "autonomy",
            "sentinels", "object_set_aggregates", "sentinel_notifications", "sentinel_cdc_status",
            "sentinel_firings", "recent_facts", "action_logs", "graph",
            "graph_neighbors", "graph_path", "graph_degree", "graph_top_nodes", "graph_ask",
            "network_overview", "network_graph", "network_instance", "network_paths",
            "network_impact",
        },
        Permission.ONTOLOGY_MANAGE: {
            "adopt_legacy", "apply_mapping", "set_sentinel_state", "decide", "set_autonomy",
            "graph_cypher", "graph_sync",
        },
        Permission.ONTOLOGY_EXECUTE: {
            "run_sentinels", "run_action", "test_function", "replay_sentinel_event",
        },
    },
    "plan.api": {
        Permission.SESSION_READ: {
            "get_session_plan",
        },
    },
    "session.api": {
        Permission.SESSION_READ: {
            "list_sessions", "get_session", "get_active_turn", "subscribe_turn_events",
            "list_messages", "list_session_turns", "list_pending_inputs",
        },
        Permission.SESSION_WRITE: {
            "send_message", "compact_session", "cancel_turn_execution", "batch_delete_sessions",
            "archive_session", "rename_session", "share_session",
        },
    },
    "skill.api": {
        Permission.SKILL_WRITE: {
            "upload_skill", "validate_skill", "create_skill", "update_skill",
            "replace_skill_bundle", "set_skill_enabled", "delete_skill",
        },
        Permission.SKILL_READ: {
            "list_skills", "get_skill", "export_skill",
        },
    },
    "task.api": {
        Permission.SESSION_READ: {
            "list_tasks",
        },
    },
    "team.api": {
        Permission.SESSION_READ: {
            "list_members", "list_team_messages", "list_subagent_runs", "list_activations",
            "subscribe_activation_events", "subscribe_team_stream",
        },
    },
    "team_definition.api": {
        Permission.TEAM_DEFINITION_WRITE: {
            "create_team_definition", "update_team_definition", "delete_team_definition",
        },
        Permission.TEAM_DEFINITION_READ: {
            "list_team_definitions", "get_team_definition",
        },
    },
    "tools.api": {
        Permission.TOOL_READ: {
            "list_tools", "get_tool",
        },
    },
    "workflow.api": {
        Permission.WORKFLOW_WRITE: {
            "create_workflow", "update_workflow", "delete_workflow",
        },
        Permission.WORKFLOW_READ: {
            "list_workflows", "list_workflow_modes", "get_workflow",
        },
    },
}


def required_permission(module: str, name: str) -> Permission | None:
    if name in SCOPED_ENDPOINTS.get(module, ()):
        return None
    for permission, names in ENDPOINTS.get(module, {}).items():
        if name in names:
            return permission
    raise AgentException.message("接口尚未配置工作区权限", status_code=403)
