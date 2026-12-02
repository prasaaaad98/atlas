"""Dedicated observed EIA fundamentals worker, run under the local supervisor."""
import os
from pathlib import Path
from atlas_pipelines.cli import _load_dotenv
from atlas_pipelines.core.config import REPO_ROOT
from atlas_pipelines.core.markets import load_registry
from atlas_pipelines.defs.us_fundamentals import us_fundamental_pipelines
from atlas_pipelines.worker import AtlasClient, urllib_send, work

if __name__=='__main__':
    _load_dotenv(REPO_ROOT/'.env',('EIA_API_KEY',))
    pipelines={p.name:p for p in us_fundamental_pipelines(load_registry(REPO_ROOT/'config/markets'))}
    work(AtlasClient(urllib_send(os.getenv('ATLAS_URL','http://127.0.0.1:8080'))),pipelines,
         os.getenv('LAKE_ROOT','lake'),'us-fundamentals',wait_seconds=20,
         on_outcome=lambda o: print(f'{o.pipeline} {o.partition_key} {o.task}: {o.reported} '
                                   f'task={o.task_status} run={o.run_status} {o.detail}',flush=True))
