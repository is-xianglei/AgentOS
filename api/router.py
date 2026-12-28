from typing import Any

from fastapi import APIRouter

from agent import api as agent_api
from application import api as application_api
from artifact import api as artifact_api
from auth import api as auth_api
from authorization import api as authorization_api
from core.responses import ApiResponse
from dataset import api as dataset_api
from dataset.assets import api as asset_api
from dataset.pipeline import api as pipeline_api
from dataset.tasks import api as pipeline_task_api
from datasource import api as datasource_api
from department import api as department_api
from group import api as group_api
from interaction import api as interaction_api
from mail_service import api as mail_service_api
from market import api as market_api
from mcp_server import api as mcp_server_api
from memory import api as memory_api
from model_service import api as model_service_api
from model_usage import api as model_usage_api
from ontology import api as ontology_api
from ontology.exploration import api as exploration_api
from ontology_runtime import api as ontology_runtime_api
from permission import api as permission_api
from plan import api as plan_api
from session import api as session_api
from skill import api as skill_api
from task import api as task_api
from team import api as team_api
from team_definition import api as team_definition_api
from tools import api as tools_api
from user import api as user_api
from workflow import api as workflow_api
from workspace import api as workspace_api

# 业务异常和参数校验都由全局处理器包装成同一响应外壳。把这些状态码放在
# 顶层路由上，所有子路由的 OpenAPI 都会声明真实的错误结构。
_ERROR_RESPONSES: dict[int | str, dict[str, Any]] = {
    400: {"model": ApiResponse[None], "description": "请求参数或业务规则错误"},
    401: {"model": ApiResponse[None], "description": "未认证"},
    403: {"model": ApiResponse[None], "description": "无权执行此操作"},
    404: {"model": ApiResponse[None], "description": "资源不存在"},
    409: {"model": ApiResponse[None], "description": "资源冲突"},
    422: {"model": ApiResponse[None], "description": "参数校验失败"},
    500: {"model": ApiResponse[None], "description": "内部错误"},
    503: {"model": ApiResponse[None], "description": "服务暂不可用"},
}

api_router = APIRouter(prefix="/api", responses=_ERROR_RESPONSES)
api_router.include_router(authorization_api.router, tags=["authorization"])
api_router.include_router(
    mail_service_api.router, prefix="/workspaces/{workspace_id}/mail", tags=["mail"],
)
api_router.include_router(model_service_api.router, prefix="/models", tags=["models"])
api_router.include_router(model_usage_api.router, prefix="/me/model-usage", tags=["model usage"])
api_router.include_router(agent_api.router, prefix="/agents", tags=["agents"])
api_router.include_router(application_api.router, prefix="/applications", tags=["applications"])
api_router.include_router(artifact_api.router, prefix="/artifacts", tags=["artifacts"])
api_router.include_router(auth_api.router, prefix="/auth", tags=["auth"])
api_router.include_router(
    department_api.router,
    prefix="/workspaces",
    tags=["departments"],
)
api_router.include_router(group_api.router, tags=["groups"])
api_router.include_router(interaction_api.router, prefix="/interactions", tags=["interactions"])
api_router.include_router(market_api.router, prefix="/market", tags=["market"])
api_router.include_router(mcp_server_api.router, prefix="/mcp", tags=["mcp"])
api_router.include_router(memory_api.router, prefix="/memories", tags=["memories"])
api_router.include_router(plan_api.router, prefix="/plans", tags=["plans"])
api_router.include_router(session_api.router, prefix="/sessions", tags=["sessions"])
api_router.include_router(tools_api.router, prefix="/tools", tags=["tools"])
api_router.include_router(task_api.router, prefix="/tasks", tags=["tasks"])
api_router.include_router(team_api.router, prefix="/teams", tags=["teams"])
api_router.include_router(
    team_definition_api.router,
    prefix="/team-definitions",
    tags=["team-definitions"],
)
api_router.include_router(permission_api.router, prefix="/permissions", tags=["permissions"])
api_router.include_router(skill_api.router, prefix="/skills", tags=["skills"])
api_router.include_router(user_api.router, prefix="/users", tags=["users"])
api_router.include_router(workflow_api.router, prefix="/workflows", tags=["workflows"])
api_router.include_router(workspace_api.router, prefix="/workspaces", tags=["workspaces"])
api_router.include_router(workspace_api.public_router, tags=["workspace invitations"])
api_router.include_router(ontology_api.router, prefix="/ontologies", tags=["ontologies"])
api_router.include_router(
    exploration_api.router, prefix="/ontologies", tags=["ontology-exploration"]
)
api_router.include_router(ontology_runtime_api.router, prefix="/ontologies", tags=["ontologies"])
api_router.include_router(ontology_api.domain_router, prefix="/ontology-domains", tags=["ontologies"])
api_router.include_router(
    ontology_runtime_api.network_router,
    prefix="/ontology-network",
    tags=["ontology-network"],
)
api_router.include_router(dataset_api.router, prefix="/datasets", tags=["datasets"])
api_router.include_router(pipeline_api.router, prefix="/pipelines", tags=["pipelines"])
api_router.include_router(pipeline_api.steward_router, prefix="/steward", tags=["pipelines"])
api_router.include_router(pipeline_task_api.router, prefix="/pipeline-tasks", tags=["pipelines"])
api_router.include_router(asset_api.transfer_router, prefix="/file-transfer", tags=["pipelines"])
api_router.include_router(asset_api.asset_router, prefix="/file-assets", tags=["pipelines"])
api_router.include_router(
    asset_api.public_router, prefix="/public/file-assets", tags=["pipelines"]
)
api_router.include_router(
    dataset_api.share_router, prefix="/manual-dataset-sharing", tags=["datasets"]
)
api_router.include_router(
    dataset_api.public_router, prefix="/public/manual-datasets", tags=["datasets"]
)
api_router.include_router(dataset_api.curated_router, prefix="/curated", tags=["datasets"])
api_router.include_router(datasource_api.router, prefix="/data-sources", tags=["data-sources"])
