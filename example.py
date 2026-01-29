import time
import numpy as np

from dask.distributed import Client
from dask_jobqueue.local import LocalJob
from hdjc import HDJCCluster

example_workers = {
    "worker-1": {'cls': LocalJob, 'cores': 1, 'memory': '1GB', 'processes': 1, 'resources': {'worker-1': 1}},
    "worker-2": {'cls': LocalJob, 'cores': 2, 'memory': '1GB', 'processes': 1, 'resources': {'worker-2': 1}},
}

def main():
    cluster = HDJCCluster(
        n_workers=1,
        workers=example_workers,
        job_cls=LocalJob,
    )
    
    print("Workers: ", cluster.workers)
    print("Specs: ", cluster.worker_spec)
    with Client(cluster) as client:
        
        def square(x):
            time.sleep(2)
            return x ** 2
        
        futures = client.map(square, np.arange(10))#, resources={'cores': 1})
        futures2 = client.map(square, np.arange(10, 20))#, resources={'cores': 1})
        
        print('Results1: ', client.gather(futures))
        print('Results2: ', client.gather(futures2))
    
    cluster.close()
