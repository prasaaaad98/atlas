"""Dedicated worker for the two US live DAGs; supervisor restarts after outages.

Only these pipeline names are advertised, so existing history/European work is
left with its current workers. Credentials are loaded locally without logging.
"""
import os
from pathlib import Path
from atlas_pipelines.cli import _load_dotenv
from atlas_pipelines.defs.gridstatus_live import live_pipelines
from atlas_pipelines.worker import AtlasClient, urllib_send, work

if __name__ == '__main__':
    _load_dotenv(Path(__file__).resolve().parents[1]/'.env',('GRID_STATUS','GRIDSTATUS_API_KEY'))
    pipelines = {p.name:p for p in live_pipelines()}
    work(AtlasClient(urllib_send(os.getenv('ATLAS_URL','http://127.0.0.1:8080'))),pipelines,
         os.getenv('LAKE_ROOT','lake'),'gridstatus-live',wait_seconds=20,
         on_outcome=lambda o: print(f'{o.pipeline} {o.partition_key} {o.task}: {o.reported} '
                                   f'task={o.task_status} run={o.run_status} {o.detail}',flush=True))
