import sqlite3, os
from datetime import datetime, timezone
DB_PATH = os.path.abspath(os.environ.get('QUEUECTL_DB', os.path.join(os.path.dirname(__file__),'..','queuectl.db')))
def utcnow_iso():
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()
def connect():
    conn = sqlite3.connect(DB_PATH, timeout=30, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute('PRAGMA journal_mode=WAL;')
    conn.execute('PRAGMA foreign_keys=ON;')
    return conn
def init_db():
    conn = connect()
    conn.executescript('''
CREATE TABLE IF NOT EXISTS jobs (
            id TEXT PRIMARY KEY,
            priority INTEGER NOT NULL DEFAULT 0,
 id TEXT PRIMARY KEY,
 command TEXT NOT NULL,
 state TEXT NOT NULL CHECK (state IN ("pending","processing","completed","failed","dead")),
 attempts INTEGER NOT NULL DEFAULT 0,
 max_retries INTEGER NOT NULL DEFAULT 3,
 created_at TEXT NOT NULL,
 updated_at TEXT NOT NULL,
 run_at TEXT,
 last_error TEXT
);
CREATE INDEX IF NOT EXISTS idx_jobs_state_runat ON jobs(state, run_at);
CREATE TABLE IF NOT EXISTS dlq (
 id TEXT PRIMARY KEY,
 payload TEXT NOT NULL,
 failed_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS job_logs (
            job_id TEXT,
            stdout TEXT,
            stderr TEXT,
            returncode INTEGER,
            run_at TEXT
        );
        CREATE TABLE IF NOT EXISTS config (
 key TEXT PRIMARY KEY,
 value TEXT NOT NULL
);
''')
    set_default('max_retries','3')
    set_default('backoff_base','2')
    set_default('job_timeout_sec','0')
    return conn
def set_default(key,value):
    conn = connect()
    cur = conn.execute('SELECT value FROM config WHERE key=?',(key,))
    if cur.fetchone() is None:
        conn.execute('INSERT INTO config(key,value) VALUES(?,?)',(key,value))
def get_config():
    conn = connect()
    return {row['key']:row['value'] for row in conn.execute('SELECT key,value FROM config')}
def set_config(key,value):
    connect().execute('INSERT INTO config(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value',(key,value))
def enqueue(job):
    now = utcnow_iso()
    connect().execute('''INSERT INTO jobs(id,command,state,attempts,max_retries,created_at,updated_at,run_at,last_error) VALUES(?,?,?,?,?,?,?,?,?,?)''',(
        job['id'],job['command'],job.get('state','pending'),job.get('attempts',0),job.get('max_retries',int(get_config().get('max_retries','3'))),job.get('created_at',now),job.get('updated_at',now),job.get('priority',0), job.get('run_at'), job.get('last_error')))
def list_jobs(state=None):
    conn = connect()
    cur = conn.execute('SELECT * FROM jobs WHERE state=? ORDER BY priority DESC, created_at',(state,)) if state else conn.execute('SELECT * FROM jobs ORDER BY priority DESC, created_at')
    return [dict(r) for r in cur.fetchall()]
def stats():
    conn = connect()
    counts = {}
    for s in ['pending','processing','completed','failed','dead']:
        counts[s]=conn.execute('SELECT COUNT(*) c FROM jobs WHERE state=?',(s,)).fetchone()['c']
    counts['dlq']=connect().execute('SELECT COUNT(*) c FROM dlq').fetchone()['c']
    return counts
def json_dumps(o):
    import json; return json.dumps(o,separators=(',',':'))
def json_loads(s):
    import json; return json.loads(s)
def move_to_dlq(job_row):
    conn=connect()
    conn.execute('DELETE FROM jobs WHERE id=?',(job_row['id'],))
    conn.execute('INSERT OR REPLACE INTO dlq(id,payload,failed_at) VALUES(?,?,?)',(job_row['id'],json_dumps(dict(job_row)),utcnow_iso()))
def dlq_list():
    return [dict(r) for r in connect().execute('SELECT * FROM dlq ORDER BY failed_at DESC')]
def dlq_retry(job_id):
    conn=connect(); row=conn.execute('SELECT * FROM dlq WHERE id=?',(job_id,)).fetchone()
    if not row: return False
    payload=json_loads(row['payload']); payload.update({'state':'pending','attempts':0,'updated_at':utcnow_iso(),'last_error':None,'run_at':None})
    conn.execute('DELETE FROM dlq WHERE id=?',(job_id,))
    try:
        enqueue(payload); return True
    except sqlite3.IntegrityError:
        conn.execute("UPDATE jobs SET state='pending', attempts=0, updated_at=?, last_error=NULL, run_at=NULL WHERE id=?",(utcnow_iso(),job_id)); return True
def atomically_claim_next_pending():
    conn=connect(); now_iso=utcnow_iso(); conn.execute('BEGIN IMMEDIATE;')
    row=conn.execute("SELECT id FROM jobs WHERE state='pending' AND (run_at IS NULL OR run_at <= ?) ORDER BY priority DESC, created_at LIMIT 1",(now_iso,)).fetchone()
    if not row:
        conn.execute('COMMIT;'); return None
    job_id=row['id']
    updated=conn.execute("UPDATE jobs SET state='processing', updated_at=? WHERE id=? AND state='pending'",(now_iso,job_id))
    conn.execute('COMMIT;')
    if updated.rowcount==0: return None
    row=connect().execute('SELECT * FROM jobs WHERE id=?',(job_id,)).fetchone(); return dict(row)
def update_job_success(job_id):
    connect().execute('UPDATE jobs SET state=\'completed\', updated_at=? WHERE id=?',(utcnow_iso(),job_id))
def update_job_failure(job_row,error_msg):
    attempts=job_row['attempts']+1
    connect().execute('UPDATE jobs SET attempts=?, state=\'failed\', last_error=?, updated_at=? WHERE id=?',(attempts,error_msg[:1000],utcnow_iso(),job_row['id']))
    return attempts
def schedule_retry(job_row,base,attempts):
    from datetime import timedelta
    delay = int(base)**attempts
    run_at=(datetime.now(timezone.utc)+timedelta(seconds=delay)).replace(microsecond=0).isoformat()
    connect().execute('UPDATE jobs SET state=\'pending\', run_at=?, updated_at=? WHERE id=?',(run_at,utcnow_iso(),job_row['id']))
def mark_dead(job_row,error_msg):
    connect().execute('UPDATE jobs SET state=\'dead\', last_error=?, updated_at=? WHERE id=?',(error_msg[:1000],utcnow_iso(),job_row['id']))
    move_to_dlq(job_row)


def save_job_log(job_id, stdout, stderr, returncode):
    conn=connect();
    conn.execute('INSERT INTO job_logs(job_id,stdout,stderr,returncode,run_at) VALUES(?,?,?,?,?)',(job_id, stdout, stderr, returncode, utcnow_iso()))
