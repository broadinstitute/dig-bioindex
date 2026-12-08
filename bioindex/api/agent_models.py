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


def where_dicts(where: list[WhereClause] | None) -> list[dict] | None:
    """
    A where as the plain dicts the shaping layer takes. Unset fields stay out,
    so a clause missing its value is refused there rather than read as a
    comparison with null.
    """
    return None if where is None else [clause.model_dump(exclude_unset=True) for clause in where]
