import json
import os
from datetime import datetime, timedelta, timezone

import pymysql
from pymysql.cursors import DictCursor

SCHEMA = "demo_source"
SOURCE = "mysql-primary"
MAX_CATCHUP = 1000


def db_settings(cdc=False):
    return {
        "host": os.getenv("MYSQL_HOST", "127.0.0.1"),
        "port": int(os.getenv("MYSQL_PORT", "3306")),
        "user": os.getenv("CDC_USER", "syncpulse_cdc") if cdc else os.getenv("MYSQL_APP_USER", "syncpulse_app"),
        "password": os.getenv("CDC_PASSWORD", "syncpulse-local-cdc") if cdc else os.getenv("MYSQL_APP_PASSWORD", "syncpulse-local-app"),
    }


def connect(cdc=False):
    return pymysql.connect(
        **db_settings(cdc), cursorclass=DictCursor, database=None if cdc else "syncpulse_meta",
        init_command="SET time_zone = '+00:00'", connect_timeout=4, read_timeout=8, write_timeout=8,
    )


def utc_string(value):
    return value.replace(tzinfo=timezone.utc).isoformat().replace("+00:00", "Z")


def encode(value):
    return json.dumps(value, default=utc_string, ensure_ascii=False)


def event_payload(row):
    return {
        "type": "database_" + row["operation"].lower(),
        "seq": row["seq"], "event_id": row["event_id"], "table": "orders",
        "operation": row["operation"], "record_id": row["record_id"],
        "old_data": json.loads(row["old_data"]) if row["old_data"] else None,
        "new_data": json.loads(row["new_data"]) if row["new_data"] else None,
        "changed_fields": json.loads(row["changed_fields"]),
        "source_timestamp": utc_string(row["source_timestamp"]),
        "captured_at": utc_string(row["captured_at"]),
    }


def checkpoint():
    with connect() as db, db.cursor() as cur:
        cur.execute("SELECT log_file,log_pos,seq,server_uuid FROM cdc_checkpoints WHERE source_id=%s", (SOURCE,))
        return cur.fetchone()


def persist(records, log_file, log_pos, server_uuid):
    with connect() as db, db.cursor() as cur:
        cur.execute("SELECT seq FROM cdc_checkpoints WHERE source_id=%s FOR UPDATE", (SOURCE,))
        existing = cur.fetchone()
        seq = existing["seq"] if existing else 0
        published = []
        for record in records:
            event_id, op, record_id, before, after, fields, timestamp = record
            cur.execute("SELECT seq FROM change_events WHERE event_id=%s", (event_id,))
            if cur.fetchone():
                continue
            cur.execute(
                "INSERT INTO change_events (event_id,operation,record_id,old_data,new_data,changed_fields,source_timestamp) "
                "VALUES (%s,%s,%s,%s,%s,%s,%s)",
                (event_id, op, record_id, encode(before) if before else None,
                 encode(after) if after else None, encode(fields), timestamp),
            )
            seq = cur.lastrowid
            cur.execute("SELECT * FROM change_events WHERE seq=%s", (seq,))
            published.append(event_payload(cur.fetchone()))
            if after is None or (before and before["id"] != after["id"]):
                cur.execute("DELETE FROM order_snapshot WHERE id=%s", (before["id"],))
            if after is not None:
                data = encode(after)
                cur.execute(
                    "INSERT INTO order_snapshot (id,row_data) VALUES (%s,%s) "
                    "ON DUPLICATE KEY UPDATE row_data=%s", (after["id"], data, data),
                )
        cur.execute(
            "INSERT INTO cdc_checkpoints (source_id,log_file,log_pos,seq,server_uuid) VALUES (%s,%s,%s,%s,%s) "
            "ON DUPLICATE KEY UPDATE log_file=%s,log_pos=%s,seq=%s",
            (SOURCE, log_file, log_pos, seq, server_uuid, log_file, log_pos, seq),
        )
        db.commit()
        return published


def watermark(cur):
    cur.execute("SELECT COALESCE(MAX(seq),0) AS seq FROM cdc_checkpoints")
    return int(cur.fetchone()["seq"])


def overview(hours, include_orders=True):
    now = datetime.now(timezone.utc)
    width = 5 if hours == 1 else 60
    bucket_count = hours * 60 // width
    edge = now.replace(minute=now.minute // width * width, second=0, microsecond=0)
    start = edge - timedelta(minutes=width * (bucket_count - 1))
    buckets = [
        {"time": utc_string(start + timedelta(minutes=i * width)), "INSERT": 0, "UPDATE": 0, "DELETE": 0}
        for i in range(bucket_count)
    ]
    with connect() as db, db.cursor() as cur:
        seq = watermark(cur)
        cur.execute("SELECT * FROM change_events ORDER BY seq DESC LIMIT 100")
        recent = [event_payload(row) for row in cur.fetchall()]
        cur.execute(
            "SELECT FLOOR(UNIX_TIMESTAMP(captured_at)/%s) AS bucket, operation, COUNT(*) AS total "
            "FROM change_events WHERE captured_at >= %s GROUP BY bucket,operation",
            (width * 60, start.replace(tzinfo=None)),
        )
        base = int(start.timestamp()) // (width * 60)
        for row in cur.fetchall():
            index = int(row["bucket"]) - base
            if 0 <= index < bucket_count:
                buckets[index][row["operation"]] = row["total"]
        cur.execute("SELECT COUNT(*) AS total FROM change_events")
        total = cur.fetchone()["total"]
        cur.execute("SELECT COUNT(*) AS total FROM order_snapshot")
        order_count = cur.fetchone()["total"]
        orders = []
        if include_orders:
            cur.execute("SELECT row_data FROM order_snapshot ORDER BY id DESC")
            orders = [json.loads(row["row_data"]) for row in cur.fetchall()]
    return {"seq": seq, "events": recent, "orders": orders, "buckets": buckets,
            "total_events": total, "order_count": order_count}


def event_history(limit, before=None, after=None, operation=None, record_id=None, query=None):
    clauses, args = [], []
    for clause, value in [
        ("seq < %s", before), ("seq > %s", after),
        ("operation = %s", operation), ("record_id = %s", record_id),
    ]:
        if value is not None:
            clauses.append(clause)
            args.append(value)
    if query:
        clauses.append("(record_id = %s OR LOCATE(%s,event_id) OR LOCATE(%s,'orders') "
                       "OR LOCATE(%s,LOWER(CAST(old_data AS CHAR))) OR LOCATE(%s,LOWER(CAST(new_data AS CHAR))))")
        term = query.lower().strip().removeprefix("#")
        args.extend([int(term) if term.isdecimal() and len(term) <= 10 else -1, term, term, term, term])
    where = " WHERE " + " AND ".join(clauses) if clauses else ""
    direction = "ASC" if after is not None else "DESC"
    with connect() as db, db.cursor() as cur:
        seq = watermark(cur)
        cur.execute(f"SELECT * FROM change_events{where} ORDER BY seq {direction} LIMIT %s", (*args, limit))
        return seq, [event_payload(row) for row in cur.fetchall()]
