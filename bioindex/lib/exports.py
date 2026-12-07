import dataclasses
import hashlib

import orjson


@dataclasses.dataclass(frozen=True)
class ExportSpec:
    """
    Everything that determines the bytes of an export. The id is derived from
    it, so identical requests share one cached file; the index generation is
    part of the identity so a rebuilt index never serves a stale export.

    keys, fields and where are None for "not restricted", which is a different
    export from an empty selection and must never share its id.
    """
    portal: str
    index: str
    arity: int
    keys: tuple[str, ...] | None
    fields: tuple[str, ...] | None
    where: tuple[dict, ...] | None
    generation: str
    format: str = 'jsonl.gz'

    @property
    def export_id(self) -> str:
        # hashed as a json list rather than a joined string so ("a,b",) and
        # ("a", "b") differ; sorted keys make a clause's field order irrelevant
        # while keys/where order, which the caller chose, stays significant
        identity = [self.portal, self.index, self.arity, self.keys, self.fields,
                    self.where, self.format, self.generation]
        digest = hashlib.sha256(orjson.dumps(identity, option=orjson.OPT_SORT_KEYS))
        return digest.hexdigest()[:24]

    def to_json(self) -> dict:
        return {
            'portal': self.portal,
            'index': self.index,
            'arity': self.arity,
            'keys': None if self.keys is None else list(self.keys),
            'fields': None if self.fields is None else list(self.fields),
            'where': None if self.where is None else [dict(clause) for clause in self.where],
            'generation': self.generation,
            'format': self.format,
        }

    @classmethod
    def from_json(cls, d: dict) -> 'ExportSpec':
        known = {f.name for f in dataclasses.fields(cls)}
        required = {f.name for f in dataclasses.fields(cls) if f.default is dataclasses.MISSING}
        if unknown := set(d) - known:
            raise ValueError(f"unknown export spec fields: {', '.join(sorted(unknown))}")
        if missing := required - set(d):
            raise ValueError(f"missing export spec fields: {', '.join(sorted(missing))}")

        # json has no tuples; restore them so the spec compares equal to the original
        def as_tuple(value):
            return None if value is None else tuple(value)

        values = dict(d)
        values['keys'] = as_tuple(d['keys'])
        values['fields'] = as_tuple(d['fields'])
        values['where'] = None if d['where'] is None else tuple(dict(clause) for clause in d['where'])
        return cls(**values)


@dataclasses.dataclass(frozen=True)
class ExportKeys:
    """
    Where one export lives in the store. Every object of an export shares a
    directory named by its id, so a request can find the spec, manifest or
    error of a job from the id alone.
    """
    prefix: str
    portal: str
    export_id: str

    @property
    def _base(self) -> str:
        return f"{self.prefix}/{self.portal}/{self.export_id}"

    @property
    def spec(self) -> str:
        return f"{self._base}/spec.json"

    @property
    def manifest(self) -> str:
        return f"{self._base}/manifest.json"

    @property
    def error(self) -> str:
        return f"{self._base}/error.json"

    def data(self, index: str) -> str:
        return f"{self._base}/{index}.jsonl.gz"
