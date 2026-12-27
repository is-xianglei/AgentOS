"""归档只统计候选的历史提取任务，避免误重放或占用整理进度。"""

from alembic import op

revision = "0019_memory_extraction"
down_revision = "0018_team_mailbox"
branch_labels = None
depends_on = None

_SCHEMA = "memory"


def upgrade() -> None:
    # 同一轮次可能已另有写入任务，保留原幂等键。仅备份降级所需的任务状态。
    op.execute(f"""
        UPDATE {_SCHEMA}.memory_jobs
        SET is_deleted = true, deleted_at = now(), updated_at = now(),
            payload = (payload - 'mode') || jsonb_build_object(
                'archived_0019', jsonb_strip_nulls(jsonb_build_object(
                    'status', status, 'worker_id', worker_id,
                    'lease_until', lease_until, 'finished_at', finished_at
                ))
            ),
            status = CASE WHEN status = 'succeeded' THEN status ELSE 'dead' END,
            worker_id = NULL, lease_until = NULL, finished_at = coalesce(finished_at, now())
        WHERE job_type = 'extract' AND payload->>'mode' = 'shadow' AND NOT is_deleted
    """)


def downgrade() -> None:
    # 只恢复本次归档且尚在保留期内的任务，不恢复原本就被删除的记录。
    op.execute(f"""
        UPDATE {_SCHEMA}.memory_jobs
        SET is_deleted = false, deleted_at = NULL, updated_at = now(),
            status = payload->'archived_0019'->>'status',
            worker_id = payload->'archived_0019'->>'worker_id',
            lease_until = CAST(payload->'archived_0019'->>'lease_until' AS timestamptz),
            finished_at = CAST(payload->'archived_0019'->>'finished_at' AS timestamptz),
            payload = (payload - 'archived_0019') || jsonb_build_object('mode', 'shadow')
        WHERE job_type = 'extract' AND is_deleted AND payload ? 'archived_0019'
    """)
