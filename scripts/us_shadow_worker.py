"""Local-compute-only US shadow worker; supervisor reconnects after Atlas outages."""
import os
from atlas_pipelines.core.config import REPO_ROOT
from atlas_pipelines.core.markets import load_registry
from atlas_pipelines.defs.us_shadow import us_shadow_pipelines
from atlas_pipelines.worker import AtlasClient,urllib_send,work

if __name__=='__main__':
    pipelines={p.name:p for p in us_shadow_pipelines(load_registry(REPO_ROOT/'config/markets'))}
    work(AtlasClient(urllib_send(os.getenv('ATLAS_URL','http://127.0.0.1:8080'))),pipelines,
         os.getenv('LAKE_ROOT','lake'),'us-shadow',wait_seconds=20,
         on_outcome=lambda o:print(f'{o.pipeline} {o.partition_key} {o.task}: {o.reported} '
                                  f'task={o.task_status} run={o.run_status} {o.detail}',flush=True))
