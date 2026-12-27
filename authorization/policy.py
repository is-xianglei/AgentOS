"""从当前事务取得的授权关系在内存中交由 PyCasbin 判定。"""

from collections.abc import Iterable
from uuid import UUID

from casbin import Enforcer
from casbin.model import Model

from authorization.catalog import Permission

MODEL = """
[request_definition]
r = sub, dom, obj, act
[policy_definition]
p = sub, dom, obj, act
[role_definition]
g = _, _, _
[policy_effect]
e = some(where (p.eft == allow))
[matchers]
m = r.dom == p.dom && r.obj == p.obj && r.act == p.act && g(r.sub, p.sub, r.dom)
"""


def allows(
    workspace_id: UUID,
    member_id: UUID,
    permission: Permission,
    grants: Iterable[tuple[UUID, str]],
) -> bool:
    """没有匹配授权时拒绝；不同请求之间不共享可变策略。"""
    domain = str(workspace_id)
    subject = f"member:{member_id}"
    resource, action = permission.value.split(".", 1)
    policies: list[list[str]] = []
    role_ids: set[UUID] = set()
    for role_id, code in grants:
        if code not in Permission:
            continue
        policy_resource, policy_action = code.split(".", 1)
        policies.append([f"role:{role_id}", domain, policy_resource, policy_action])
        role_ids.add(role_id)
    if not policies:
        return False

    model = Model()
    model.load_model_from_text(MODEL)
    enforcer = Enforcer(model)
    enforcer.add_policies(policies)
    groups = [[subject, f"role:{role_id}", domain] for role_id in role_ids]
    enforcer.add_grouping_policies(groups)
    return enforcer.enforce(subject, domain, resource, action) is True
