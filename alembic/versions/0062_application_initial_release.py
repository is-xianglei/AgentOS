"""在应用创建时保存本体发布版，源码就绪后再创建首个草稿。

Revision ID: 0062_application_initial_release
Revises: 0061_application_core
"""

import sqlalchemy as sa

from alembic import op

revision = "0062_application_initial_release"
down_revision = "0061_application_core"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "applications",
        sa.Column(
            "initial_ontology_release_id",
            sa.BigInteger(),
            nullable=True,
            comment="创建应用时绑定的本体发布版 ID",
        ),
    )
    op.execute(
        sa.text(
            "UPDATE applications AS application "
            "SET initial_ontology_release_id = first_revision.ontology_release_id "
            "FROM ("
            "SELECT DISTINCT ON (application_id) application_id, ontology_release_id "
            "FROM application_draft_revisions ORDER BY application_id, revision_number"
            ") AS first_revision "
            "WHERE application.id = first_revision.application_id"
        )
    )
    op.alter_column(
        "applications", "initial_ontology_release_id", existing_type=sa.BigInteger(), nullable=False
    )
    op.create_foreign_key(
        "fk_applications_initial_ontology_release",
        "applications",
        "ontology_versions",
        ["initial_ontology_release_id"],
        ["id"],
        ondelete="RESTRICT",
    )
    op.create_index(
        "ix_applications_initial_ontology_release_id",
        "applications",
        ["initial_ontology_release_id"],
    )


def downgrade() -> None:
    op.drop_index("ix_applications_initial_ontology_release_id", table_name="applications")
    op.drop_constraint(
        "fk_applications_initial_ontology_release", "applications", type_="foreignkey"
    )
    op.drop_column("applications", "initial_ontology_release_id")
