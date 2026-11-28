"""Historical test projection and explicit post-v14 default assertions."""
from contextlib import closing
from hashlib import sha256
from pathlib import Path
import re
import sqlite3


def historical_rows(source, target, table):
    """Project by the frozen target's column names, never positional slicing."""
    columns=[row[1] for row in target.execute('PRAGMA table_info('+table+')')]
    available={row[1] for row in source.execute('PRAGMA table_info('+table+')')}
    assert set(columns)<=available
    return [tuple(row) for row in source.execute('SELECT '+','.join(columns)+' FROM '+table)]


def schema19_rows(table, rows):
    """Assert every old value plus the exact new nullable/false metadata."""
    suffix={'source_states':(0,), 'source_changes':(0,),
        'formation_tasks':(None,None,None,None), 'candidates':(None,), 'operations':(None,)}
    if table=='store_state':
        return [(row[0],20,*row[2:]) for row in rows]
    return [(*row,*suffix.get(table,())) for row in rows]


def historical_schema(version):
    frozen=(Path(__file__).parent/'fixtures/schema-11.sql').read_text(encoding='utf8')
    assert sha256(frozen.encode()).hexdigest()=='15262cd80cdacbde4498518091d8b3b1f04e8aa27ae1594faddf2b0c07658329'
    sql=frozen.replace('VALUES(1,11);','VALUES(1,'+str(version)+');')
    sql=sql.replace("    work_class TEXT NOT NULL DEFAULT 'warm' CHECK(work_class IN ('warm','cold')),\n    target_use_mask INTEGER NOT NULL DEFAULT 0 CHECK(target_use_mask BETWEEN 0 AND 3)\n",
        "    work_class TEXT NOT NULL DEFAULT 'warm' CHECK(work_class IN ('warm','cold'))\n")
    if version<=9:
        sql=sql.replace("    current_attempt_id TEXT,\n    work_class TEXT NOT NULL DEFAULT 'warm' CHECK(work_class IN ('warm','cold'))\n","    current_attempt_id TEXT\n")
        sql=sql.replace('formation_tasks(stream_id,work_class)','formation_tasks(stream_id)').replace('    cold_dispatched_at_ms INTEGER,\n','')
    if version==8:
        sql=re.sub(r"\nCREATE TABLE IF NOT EXISTS candidate_comparisons \([\s\S]*?\n\);\n",'',sql)
        sql=re.sub(r"\n-- Comparison inputs are provenance,[\s\S]*?\nCREATE VIEW IF NOT EXISTS memory_retirement_sources AS[\s\S]*?\n    \);\n",'',sql)
    expected={9:'b25a346d4071c0ef9208dae82458ce4171c9388bca29b619e20480b9f894db67',
        10:'3d6817c339dfbe76aefd0d36d1b4605b2649c3b3386a5863ad9dcc452f9a1a49'}
    if version in expected:
        assert sha256(sql.encode()).hexdigest()==expected[version]
    assert version in (8,9,10)
    return sql


def reconstruct_historical(path,version):
    """Build the real old SQL layout; copy its stable columns and caches."""
    path=Path(path)
    target=path.with_name(path.name+'.historical')
    assert not target.exists()
    with closing(sqlite3.connect(path)) as source, closing(sqlite3.connect(target)) as db:
        db.executescript(historical_schema(version))
        tables=[row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")
            if not row[0].startswith(('sqlite_','memory_fts','retrieval_fts'))]
        for table in tables:
            rows=historical_rows(source,db,table)
            if table=='store_state':
                rows=[(row[0],version,*row[2:]) for row in rows]
            db.execute('DELETE FROM '+table)
            if rows:
                db.executemany('INSERT INTO '+table+' VALUES('+','.join('?' for _ in rows[0])+')',rows)
        assert db.execute('PRAGMA foreign_key_check').fetchall()==[]
        assert db.execute('PRAGMA integrity_check').fetchone()[0]=='ok'
        db.commit()
    target.replace(path)
