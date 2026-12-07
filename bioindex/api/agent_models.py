"""
The structured arguments an agent passes to query, as models so the tool's
input schema spells them out and the SDK rejects a malformed one before any
read. Unknown keys are refused rather than dropped: a misspelt "direction"
silently ignored would rank the wrong way with no sign anything was wrong.
"""
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from ..lib.shape import OPS


class WhereClause(BaseModel):
    model_config = ConfigDict(extra='forbid')

    field: str
    op: Literal[OPS]
    value: Any = Field(default=None, description='omit for is_null/not_null; a list for in')


class OrderBy(BaseModel):
    model_config = ConfigDict(extra='forbid')

    field: str
    desc: bool = False
