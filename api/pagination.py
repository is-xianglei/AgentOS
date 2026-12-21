"""工作区资源列表共用的分页查询参数。"""

from dataclasses import dataclass
from typing import Annotated

from fastapi import Depends, Query

PageLimit = Annotated[int, Query(ge=1, le=200, description="当前页最多返回的条目数")]
PageOffset = Annotated[int, Query(ge=0, description="跳过的匹配条目数")]


@dataclass(frozen=True)
class PaginationQuery:
    limit: PageLimit = 50
    offset: PageOffset = 0


Pagination = Annotated[PaginationQuery, Depends()]
