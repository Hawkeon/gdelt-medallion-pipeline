"""Status-invariant checker (task 1.7).

Spec rule 4, executable: a manifest row may carry status='downloaded' only
when the verified Bronze object exists at the same path the downloader
writes, with etag equal to source_md5 (single-part uploads keep
etag == md5). Detects forged statuses, lost objects, and tampered content.

The downloader commits status only AFTER the stat_object gate (see
pipeline.downloader), so a clean pipeline never trips this checker —
that is exactly the invariant under test.
"""
from datetime import datetime
from typing import Any

from minio import Minio

from pipeline.downloader import bronze_key


def check_downloaded_invariant(
    conn,
    client: Minio,
    bucket: str,
    batch_ts: datetime | None = None,
) -> list[dict[str, Any]]:
    """Return violations for downloaded rows: missing or md5-mismatched objects.

    `batch_ts` scopes the check to one batch (tests share a session DB);
    None checks every downloaded row.
    """
    params: list[Any] = []
    where = ["status = 'downloaded'"]
    if batch_ts is not None:
        where.append("batch_ts = %s")
        params.append(batch_ts)
    with conn.cursor() as cur:
        cur.execute(
            "SELECT batch_ts, source_md5 FROM bronze_manifest "
            f"WHERE {' AND '.join(where)}",
            params,
        )
        rows = cur.fetchall()
    violations = []
    for row_ts, source_md5 in rows:
        key = bronze_key(row_ts, source_md5)
        try:
            stat = client.stat_object(bucket, key)
        except Exception:
            violations.append(
                {"batch_ts": row_ts, "reason": "object missing", "key": key}
            )
            continue
        if stat.etag != source_md5:
            violations.append(
                {"batch_ts": row_ts, "reason": "etag mismatch", "key": key}
            )
    return violations
