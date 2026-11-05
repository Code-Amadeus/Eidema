CREATE TABLE IF NOT EXISTS store_state (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    schema_version INTEGER NOT NULL,
    change_seq INTEGER NOT NULL DEFAULT 0,
    cleanup_pending INTEGER NOT NULL DEFAULT 0
);
INSERT OR IGNORE INTO store_state(singleton,schema_version) VALUES(1,2);
CREATE TABLE IF NOT EXISTS memories (
    memory_id TEXT PRIMARY KEY,
    root_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    scope_kind TEXT NOT NULL CHECK(scope_kind IN ('character','project','shared')),
    character_id TEXT,
    project_id TEXT,
    text TEXT NOT NULL,
    kind TEXT NOT NULL,
    condition_text TEXT,
    state TEXT NOT NULL CHECK(state IN ('active','superseded','retracted')),
    status_reason TEXT CHECK(status_reason IN ('preference_changed','corrected_by_user')),
    replaced_by TEXT,
    row_version INTEGER NOT NULL,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    index_state TEXT NOT NULL CHECK(index_state IN ('pending','ready','failed')),
    index_version TEXT,
    index_error TEXT
);
CREATE INDEX IF NOT EXISTS memory_scope ON memories(user_id,character_id,project_id,state);
CREATE INDEX IF NOT EXISTS memory_root ON memories(root_id);
CREATE TABLE IF NOT EXISTS receipts (
    memory_id TEXT PRIMARY KEY REFERENCES memories(memory_id) ON DELETE CASCADE,
    retained_text TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS origins (
    memory_id TEXT PRIMARY KEY REFERENCES memories(memory_id) ON DELETE CASCADE,
    namespace TEXT NOT NULL,
    record_key TEXT NOT NULL,
    revision INTEGER NOT NULL,
    start_cp INTEGER,
    end_cp INTEGER
);
CREATE TABLE IF NOT EXISTS operations (
    user_id TEXT NOT NULL,
    operation_id TEXT NOT NULL,
    item_id TEXT NOT NULL,
    operation_kind TEXT NOT NULL,
    memory_id TEXT,
    outcome TEXT NOT NULL,
    fingerprint TEXT,
    PRIMARY KEY(user_id,operation_id,item_id)
);
CREATE TABLE IF NOT EXISTS forgotten (
    memory_id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS exclusions (
    exclusion_id INTEGER PRIMARY KEY,
    user_id TEXT NOT NULL,
    namespace TEXT NOT NULL,
    record_key TEXT NOT NULL,
    revision INTEGER NOT NULL,
    start_cp INTEGER,
    end_cp INTEGER
);
CREATE INDEX IF NOT EXISTS exclusions_source ON exclusions(user_id,namespace,record_key,revision);
CREATE TABLE IF NOT EXISTS search_documents (
    document_id INTEGER PRIMARY KEY,
    memory_id TEXT NOT NULL UNIQUE REFERENCES memories(memory_id) ON DELETE CASCADE,
    row_version INTEGER NOT NULL,
    text TEXT NOT NULL
);
CREATE VIRTUAL TABLE IF NOT EXISTS memory_fts USING fts5(
    text, content='search_documents', content_rowid='document_id', tokenize='unicode61'
);
CREATE TRIGGER IF NOT EXISTS search_insert AFTER INSERT ON search_documents BEGIN
    INSERT INTO memory_fts(rowid,text) VALUES(new.document_id,new.text);
END;
CREATE TRIGGER IF NOT EXISTS search_delete AFTER DELETE ON search_documents BEGIN
    INSERT INTO memory_fts(memory_fts,rowid,text) VALUES('delete',old.document_id,old.text);
END;
CREATE TRIGGER IF NOT EXISTS search_update AFTER UPDATE ON search_documents BEGIN
    INSERT INTO memory_fts(memory_fts,rowid,text) VALUES('delete',old.document_id,old.text);
    INSERT INTO memory_fts(rowid,text) VALUES(new.document_id,new.text);
END;
CREATE TABLE IF NOT EXISTS embeddings (
    memory_id TEXT NOT NULL REFERENCES memories(memory_id) ON DELETE CASCADE,
    row_version INTEGER NOT NULL,
    embedding_version TEXT NOT NULL,
    chunk_no INTEGER NOT NULL,
    dimensions INTEGER NOT NULL,
    vector BLOB NOT NULL,
    PRIMARY KEY(memory_id,embedding_version,chunk_no)
);

-- Generated output dependencies are not source evidence or user operations.
-- Outputs are whole immutable source revisions; content lives only in the Host.
CREATE TABLE IF NOT EXISTS recall_uses (
    user_id TEXT NOT NULL,
    memory_id TEXT NOT NULL REFERENCES memories(memory_id) ON DELETE CASCADE,
    row_version INTEGER NOT NULL,
    namespace TEXT NOT NULL,
    record_key TEXT NOT NULL,
    revision INTEGER NOT NULL,
    PRIMARY KEY(user_id,namespace,record_key,revision,memory_id)
);
CREATE INDEX IF NOT EXISTS recall_uses_memory ON recall_uses(memory_id);
