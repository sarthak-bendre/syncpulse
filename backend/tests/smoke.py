"""Run against a live disposable SyncPulse stack. Writes and removes tagged demo orders."""

import asyncio
import json
import os
import unittest
import uuid
from urllib.request import urlopen

import pymysql
from websockets.asyncio.client import connect
from websockets.exceptions import InvalidStatus

HTTP = os.getenv("TEST_HTTP", "http://127.0.0.1:3000")
WS = HTTP.replace("http", "ws", 1) + "/ws/events"


def get(path):
    with urlopen(HTTP + "/api/v1" + path, timeout=5) as response:
        return json.load(response)


async def message(socket, kind=None):
    async with asyncio.timeout(8):
        while True:
            data = json.loads(await socket.recv())
            if data["type"] == kind or kind is None:
                return data


async def subscribe(socket, **options):
    await socket.send(json.dumps({"type": "subscribe", "tables": ["orders"], **options}))
    return await message(socket, "subscribed")


class CDCIntegration(unittest.IsolatedAsyncioTestCase):
    async def test_direct_sql_and_resume(self):
        tag = "Smoke " + uuid.uuid4().hex[:10]
        settings = {
            "host": os.getenv("MYSQL_HOST", "127.0.0.1"),
            "port": int(os.getenv("MYSQL_PORT", "3306")),
            "user": os.getenv("MYSQL_APP_USER", "syncpulse_app"),
            "password": os.getenv("MYSQL_APP_PASSWORD", "syncpulse-local-app"),
            "database": "demo_source",
        }
        with pymysql.connect(**settings) as db, db.cursor() as sql:
            try:
                async with connect(WS) as first, connect(WS) as second:
                    baseline = (await subscribe(first))["seq"]
                    await subscribe(second)
                    sql.execute("INSERT INTO orders (customer_name,product_name) VALUES (%s,'Rollback probe')", (tag,))
                    rolled_back_id = sql.lastrowid
                    db.rollback()
                    ids = []
                    for product in ("Keyboard", "Monitor"):
                        sql.execute("INSERT INTO orders (customer_name,product_name) VALUES (%s,%s)", (tag, product))
                        ids.append(sql.lastrowid)
                    db.commit()

                    async def transaction(socket):
                        return [await message(socket, "database_insert") for _ in ids]

                    batch_a, batch_b = await asyncio.gather(transaction(first), transaction(second))
                    self.assertEqual([event["seq"] for event in batch_a], [event["seq"] for event in batch_b])
                    self.assertEqual([event["record_id"] for event in batch_a], ids)
                    self.assertIsNone(batch_a[0]["old_data"])
                    self.assertEqual(batch_a[0]["new_data"]["status"], "pending")
                    await second.close()

                    sql.execute("UPDATE orders SET status='shipped' WHERE id=%s", (ids[0],))
                    db.commit()
                    updated = await message(first, "database_update")
                    self.assertEqual(updated["old_data"]["status"], "pending")
                    self.assertEqual(updated["new_data"]["status"], "shipped")
                    self.assertIn("status", updated["changed_fields"])

                    async with connect(WS) as resumed:
                        await subscribe(resumed, after_seq=batch_b[-1]["seq"], operations=["UPDATE", "DELETE"])
                        catchup = await message(resumed, "database_update")
                        self.assertEqual(catchup["event_id"], updated["event_id"])

                        sql.execute("DELETE FROM orders WHERE id IN (%s,%s)", ids)
                        db.commit()
                        for socket in (first, resumed):
                            deleted = [await message(socket, "database_delete") for _ in ids]
                            self.assertEqual([event["record_id"] for event in deleted], ids)
                            self.assertTrue(all(event["new_data"] is None for event in deleted))

                    timeline = get(f"/records/orders/{ids[0]}/history")["events"]
                    self.assertEqual([event["operation"] for event in timeline], ["DELETE", "UPDATE", "INSERT"])
                    recent = get(f"/events?after={baseline}&limit=100")["events"]
                    self.assertNotIn(rolled_back_id, [event["record_id"] for event in recent])
                    self.assertEqual(len({event["event_id"] for event in recent}), len(recent))
                    self.assertFalse(set(ids) & {row["id"] for row in get("/orders")["orders"]})
            finally:
                sql.execute("DELETE FROM orders WHERE customer_name=%s", (tag,))
                db.commit()

    async def test_subscription_validation(self):
        with self.assertRaises(InvalidStatus):
            async with connect(WS, origin="https://example.invalid"):
                pass
        async with connect(WS) as socket:
            await socket.send(json.dumps({"type": "subscribe", "tables": ["other"]}))
            self.assertEqual((await message(socket))["code"], "invalid_subscription")


if __name__ == "__main__":
    unittest.main(verbosity=2)
