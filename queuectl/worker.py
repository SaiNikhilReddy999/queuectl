import os, signal, subprocess, time
from . import db
RUNTIME_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__),'..','runtime'))
WORKERS_DIR = os.path.join(RUNTIME_DIR,'workers')
SHUTDOWN_FILE = os.path.join(RUNTIME_DIR,'shutdown.flag')
os.makedirs(WORKERS_DIR, exist_ok=True)
class GracefulShutdown:
    stop_requested=False
    @classmethod
    def install(cls):
        signal.signal(signal.SIGTERM, cls._handler)
        signal.signal(signal.SIGINT, cls._handler)
    @classmethod
    def _handler(cls,*_):
        cls.stop_requested=True
def should_shutdown():
    return os.path.exists(SHUTDOWN_FILE) or GracefulShutdown.stop_requested
def write_pidfile():
    pid_path=os.path.join(WORKERS_DIR,f"{os.getpid()}.pid")
    with open(pid_path,'w') as f: f.write(str(os.getpid()))
    return pid_path
def remove_pidfile(pid_path):
    try: os.remove(pid_path)
    except FileNotFoundError: pass
def run_worker(loop_sleep=1):
    db.init_db(); GracefulShutdown.install(); pid_path=write_pidfile()
    try:
        while True:
            if should_shutdown(): break
            job=db.atomically_claim_next_pending()
            if not job:
                time.sleep(loop_sleep); continue
            cfg=db.get_config(); timeout=int(cfg.get('job_timeout_sec','0')) or None
            try:
                result=subprocess.run(job['command'], shell=True, capture_output=True, timeout=timeout)
                if result.returncode==0:
                    db.update_job_success(job['id'])
                else:
                    attempts=db.update_job_failure(job, f"exit={result.returncode} stderr={result.stderr.decode(errors='ignore')[:200]}")
                    if attempts<=int(job['max_retries']): db.schedule_retry(job,int(cfg.get('backoff_base','2')),attempts)
                    else: db.mark_dead(job,'max retries exceeded')
            except subprocess.TimeoutExpired:
            db.save_job_log(job['id'], '', 'timeout', -1)
            
                attempts=db.update_job_failure(job,'timeout')
                if attempts<=int(job['max_retries']): db.schedule_retry(job,int(cfg.get('backoff_base','2')),attempts)
                else: db.mark_dead(job,'max retries exceeded')
    finally:
        remove_pidfile(pid_path)
def list_active_workers():
    pids=[]
    for name in os.listdir(WORKERS_DIR):
        if name.endswith('.pid'):
            try: pids.append(int(name[:-4]))
            except ValueError: pass
    return pids
def request_shutdown():
    os.makedirs(RUNTIME_DIR, exist_ok=True)
    with open(SHUTDOWN_FILE,'w') as f: f.write('1')
    return True
def clear_shutdown_flag():
    try: os.remove(SHUTDOWN_FILE)
    except FileNotFoundError: pass
