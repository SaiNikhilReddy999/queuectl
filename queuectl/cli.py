import argparse, json, sys, multiprocessing
from datetime import datetime, timezone
from . import db
from . import worker as wk

def _normalize_key(k: str) -> str:
    # accept hyphen aliases
    aliases = {
        'max-retries':'max_retries', 'backoff-base':'backoff_base', 'job-timeout-sec':'job_timeout_sec',
        'max_retries':'max_retries', 'backoff_base':'backoff_base', 'job_timeout_sec':'job_timeout_sec'
    }
    return aliases.get(k, k)
def iso_now(): return datetime.now(timezone.utc).replace(microsecond=0).isoformat()
def cmd_enqueue(args):
    db.init_db()
    try:
        payload=json.loads(args.json)
        for k in ['id','command']:
            if k not in payload: raise ValueError(f"missing '{k}' in job json")
        payload.setdefault('state','pending'); payload.setdefault('attempts',0)
        payload.setdefault('max_retries', int(db.get_config().get('max_retries','3')))
        payload.setdefault('created_at', iso_now()); payload.setdefault('updated_at', iso_now())
        db.enqueue(payload); print(f"enqueued {payload['id']}")
    except json.JSONDecodeError:
        print('Invalid JSON', file=sys.stderr); sys.exit(1)
    except Exception as e:
        print(str(e), file=sys.stderr); sys.exit(1)
def start_worker_process():
    p=multiprocessing.Process(target=wk.run_worker, daemon=False); p.start(); return p
def cmd_worker_start(args):
    db.init_db(); wk.clear_shutdown_flag(); procs=[start_worker_process() for _ in range(args.count)]
    for p in procs: print(f'worker started pid={p.pid}')
def cmd_worker_stop(_):
    db.init_db(); wk.request_shutdown(); print('Requested graceful shutdown. Workers will exit after finishing current job.')
def cmd_status(_):
    db.init_db(); s=db.stats(); workers=wk.list_active_workers(); print('Jobs:', s); print('Active workers:', len(workers), workers)
def cmd_list(args):
    db.init_db(); [print(json.dumps(r,separators=(',',':'))) for r in db.list_jobs(state=args.state)]
def cmd_dlq_list(_):
    db.init_db(); [print(json.dumps(r,separators=(',',':'))) for r in db.dlq_list()]
def cmd_dlq_retry(args):
    db.init_db();
    if db.dlq_retry(args.id): print(f'retried {args.id} from dlq')
    else: print(f'job {args.id} not found in dlq', file=sys.stderr); sys.exit(1)
def cmd_config_set(args):
    db.init_db(); db.set_config(args.key,args.value); print(f'set {args.key}={args.value}')
def cmd_config_get(args):
    db.init_db(); cfg=db.get_config()
    if args.key: print(cfg.get(_normalize_key(args.key),'(unset)'))
    else:
        for k,v in cfg.items(): print(f'{k}={v}')
def build_parser():
    p=argparse.ArgumentParser(prog='queuectl', description='CLI job queue with workers, retries, and DLQ')
    sub=p.add_subparsers(dest='cmd', required=True)
    q=sub.add_parser('enqueue', help='Add a new job from JSON string'); q.add_argument('json'); q.set_defaults(func=cmd_enqueue)
    w=sub.add_parser('worker', help='Manage workers'); wsub=w.add_subparsers(dest='wcmd', required=True)
    ws=wsub.add_parser('start', help='Start worker processes'); ws.add_argument('--count', type=int, default=1); ws.set_defaults(func=cmd_worker_start)
    wx=wsub.add_parser('stop', help='Gracefully stop workers'); wx.set_defaults(func=cmd_worker_stop)
    st=sub.add_parser('status', help='Show summary of jobs and workers'); st.set_defaults(func=cmd_status)
    lj=sub.add_parser('list', help='List jobs (optionally by state)'); lj.add_argument('--state', choices=['pending','processing','completed','failed','dead']); lj.set_defaults(func=cmd_list)
    dlq=sub.add_parser('dlq', help='Dead Letter Queue'); dlqsub=dlq.add_subparsers(dest='dcmd', required=True)
    dlist=dlqsub.add_parser('list', help='List DLQ jobs'); dlist.set_defaults(func=cmd_dlq_list)
    dretry=dlqsub.add_parser('retry', help='Retry a DLQ job by id'); dretry.add_argument('id'); dretry.set_defaults(func=cmd_dlq_retry)
    cfg=sub.add_parser('config', help='Get/Set configuration'); cfgsub=cfg.add_subparsers(dest='ccmd', required=True)
    cfgset=cfgsub.add_parser('set', help='Set configuration key'); cfgset.add_argument('key', choices=['max_retries','backoff_base','job_timeout_sec','max-retries','backoff-base','job-timeout-sec']); cfgset.add_argument('value'); cfgset.set_defaults(func=cmd_config_set)
    cfgget=cfgsub.add_parser('get', help='Get configuration (or one key)'); cfgget.add_argument('key', nargs='?'); cfgget.set_defaults(func=cmd_config_get)
    return p
def main(argv=None):
    argv=argv or sys.argv[1:]; parser=build_parser(); args=parser.parse_args(argv); args.func(args)
