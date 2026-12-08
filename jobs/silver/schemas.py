"""Explicit payload schemas per event type (chosen from docs/data/payload_schemas_2025-03-12-15.txt).

Only the fields used by the analyses are declared; from_json ignores everything else, so
GitHub adding fields never breaks the job, and a removed field simply becomes null.
"""
from pyspark.sql import types as T

S, L, B, I = T.StringType(), T.LongType(), T.BooleanType(), T.IntegerType()


def struct(**fields):
    return T.StructType([T.StructField(k, v) for k, v in fields.items()])


PUSH = struct(push_id=L, ref=S, head=S, before=S, size=I, distinct_size=I)

PULL_REQUEST = struct(
    action=S, number=I,
    pull_request=struct(id=L, state=S, merged=B, draft=B, created_at=S, closed_at=S, merged_at=S,
                        additions=I, deletions=I, changed_files=I, commits=I, comments=I,
                        base=struct(repo=struct(id=L))))

ISSUES = struct(
    action=S,
    issue=struct(id=L, number=I, state=S, created_at=S, closed_at=S, comments=I,
                 labels=T.ArrayType(struct(name=S))))

ISSUE_COMMENT = struct(
    action=S,
    issue=struct(id=L, number=I, pull_request=struct(url=S)),
    comment=struct(id=L, created_at=S))

FORK = struct(forkee=struct(id=L, full_name=S))

WATCH = struct(action=S)
