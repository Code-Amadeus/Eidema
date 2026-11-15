"""Reference SQLite Host with synthetic canonical bodies, never Session JSON.

The Host serializes its transaction, delivery and memory consumption. The
SourceOutbox itself contains metadata only; it never reads canonical bodies.
"""
import sqlite3

from eidema import (AccessScope, MemoryScope, MemoryConflict, MemoryNotFound,
                    SourceContent, SourceOutbox, Maintenance, Retrieval)


ACCESS = AccessScope("synthetic-delivery-user", "character-a", "project-a")
SCOPE = MemoryScope("character", ACCESS.user_id, ACCESS.character_id)


class SyntheticHost:
    def __init__(self, path):
        self.db = sqlite3.connect(path, isolation_level=None)
        self.outbox = SourceOutbox(self.db)
        self.db.execute("BEGIN")
        try:
            self.db.execute("""CREATE TABLE IF NOT EXISTS synthetic_records (
                namespace TEXT, record_key TEXT, revision INTEGER, body TEXT,
                action TEXT, PRIMARY KEY(namespace,record_key))""")
            self.outbox.initialize("stream", SCOPE)
            self.db.commit()
        except BaseException:
            self.db.rollback()
            self.db.close()
            raise

    def write(self, change, text="synthetic canonical text"):
        """Caller begins/commits, including when deliberately crashing."""
        if not self.db.in_transaction:
            raise MemoryConflict("caller_transaction_required")
        source = change.source
        self.db.execute("INSERT INTO synthetic_records VALUES(?,?,?,?,?) ON CONFLICT(namespace,record_key) DO UPDATE SET revision=excluded.revision,body=excluded.body,action=excluded.action",
                        (source.namespace, source.record_key, source.revision,
                         text if change.action == "upsert" else None, change.action))
        self.outbox.append("stream", [change])

    def commit(self, *changes):
        self.db.execute("BEGIN")
        try:
            for change in changes:
                self.write(change)
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise

    def read(self, item, **limits):
        source = item.source
        row = self.db.execute("SELECT revision,body,action FROM synthetic_records WHERE namespace=? AND record_key=?", (source.namespace, source.record_key)).fetchone()
        if not row or row[0] != source.revision or row[2] != "upsert":
            raise MemoryNotFound("synthetic_source_not_found")
        return SourceContent(source, row[1], "user", "synthetic-speaker")

    def deliver(self, maintenance, *, limit=100):
        return self.outbox.deliver(ACCESS, maintenance, "stream", "pipeline", limit=limit)

    def project(self, store, source, *, limit=100):
        # Authority delivery runs before any reference-Host memory consumption,
        # even if no warm/cold/model opportunity is available. No pending change
        # is disguised as caught-up; a caller can wake again for another prefix.
        maintenance = Maintenance(store)
        receipt = self.deliver(maintenance, limit=limit)
        if not receipt.caught_up:
            raise MemoryConflict("source_delivery_pending")
        item = maintenance.lookup_input(ACCESS, "stream", source)
        return Retrieval(store).materialize_source(ACCESS, item, self.read(item).text)

    def close(self):
        self.db.close()
