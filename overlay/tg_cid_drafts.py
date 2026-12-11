import sqlite3
from contextlib import closing
from pathlib import Path

DB=Path('/workspace/data/tg115-cid-drafts.sqlite3')

def read(tg_id,emby_id):
    if not DB.exists():return None
    with closing(sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True,timeout=5)) as db:
        row=db.execute('SELECT cid FROM drafts WHERE tg_id=? AND emby_id=?',(tg_id,emby_id)).fetchone()
        return row[0] if row else None

def save(tg_id,emby_id,cid):
    with closing(sqlite3.connect(DB,timeout=5)) as db:
        db.execute('CREATE TABLE IF NOT EXISTS drafts(tg_id TEXT,emby_id TEXT,cid TEXT,PRIMARY KEY(tg_id,emby_id))')
        if cid:
            db.execute('INSERT OR REPLACE INTO drafts VALUES(?,?,?)',(tg_id,emby_id,cid))
        else:
            db.execute('DELETE FROM drafts WHERE tg_id=? AND emby_id=?',(tg_id,emby_id))
        db.commit()
    DB.chmod(0o600)
