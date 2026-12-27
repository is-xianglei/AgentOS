"""应用动作提交与执行状态查询。"""

from typing import Any
from uuid import UUID

from pydantic import ValidationError

from application.runtime_service import (
    ActionInput,
    ApplicationRuntimeService,
    RuntimeAccess,
    access_denied,
)
from core.errors import AgentException
from ontology.snapshot import canonical_json, sha256_text
from ontology_runtime.governance import ActionOutcome, GovernanceService


class ApplicationActionService(ApplicationRuntimeService):
    async def run_action(
        self,
        access: RuntimeAccess,
        ontology_id: UUID,
        action_id: str,
        payload: dict[str, Any],
    ) -> ActionOutcome:
        action_id = str(action_id)
        contract = self.require_action(access, ontology_id, action_id)
        try:
            request = ActionInput.model_validate(payload)
        except ValidationError as exc:
            raise AgentException.message("动作请求参数不正确", status_code=422) from exc
        scope = [
            access.application_version_id,
            access.session_id,
            ontology_id,
            action_id,
            request.client_request_id,
        ]
        return await GovernanceService(self.db).run_action(
            access.workspace_id,
            ontology_id,
            action_id,
            request.target_instance_id,
            request.parameters,
            False,
            access.user_id,
            trigger_source=f"application:{access.application_version_id}",
            session_id=access.session_id,
            expected_release_id=contract.current_release_id,
            idempotency_key="application:" + sha256_text(canonical_json(scope)),
        )

    async def action_status(
        self, access: RuntimeAccess, ontology_id: UUID, action_id: str, log_id: UUID
    ) -> dict[str, Any]:
        # 旧版本可以读取原发起结果，即使当前版本已禁止再次执行该动作。
        if ontology_id not in access.contracts or access.mode != "production":
            raise access_denied(access, ontology_id, action_id, "action_not_allowed")
        return await GovernanceService(self.db).application_status(
            ontology_id,
            str(action_id),
            log_id,
            access.application_version_id,
            access.session_id,
            access.user_id,
        )
