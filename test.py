import time

import io
from contextlib import redirect_stdout

from hdjc import HDJCCluster
from dask.distributed import Client
from dask.distributed import get_worker
from dask.distributed import print as dask_print
from dask_jobqueue.local import LocalJob

def test_multi_worker_types():
    workers = {
        "worker-1": {'cls': LocalJob, 'cores': 1, 'memory': '1GB'},
        "worker-2": {'cls': LocalJob, 'cores': 2, 'memory': '1GB'},
    }
    cluster = HDJCCluster(
        n_workers=2,
        workers=workers
    )
    
    with Client(cluster) as client:
        assert len(cluster.workers) == 4  # 2 of each type
        cluster.scale(n={'worker-1': 1, 'worker-2': 1})
        time.sleep(0.05)
        assert len(cluster.workers) == 2, f"Cluster should scale down to 2 workers. Got {len(cluster.workers)}" 
    
    cluster.close()   

def test_multi_worker_submit():

    def f1(x):
        worker = get_worker()
        dask_print(worker)
        return x + 1
    
    workers = {
        "worker-1": {'cls': LocalJob, 'cores': 1, 'memory': '1GB', 'resources': {'worker-1': 1}},
        "worker-2": {'cls': LocalJob, 'cores': 2, 'memory': '1GB', 'resources': {'worker-2': 1}},
    }
    cluster = HDJCCluster(
        n_workers=1,
        workers=workers
    )
    
    with Client(cluster) as client:
        with io.StringIO() as buf, redirect_stdout(buf):
            value = client.submit(f1, 10, resources={'worker-1': 1}).result()
            output = buf.getvalue()
        assert "worker-1" in output, f"Function should run on worker-1, due to cores requirement. Output: {output}"
        with io.StringIO() as buf, redirect_stdout(buf):
            value = client.submit(f1, 11, resources={'worker-2': 1}).result()
            output = buf.getvalue()
        assert "worker-2" in output, f"Function should run on worker-2, due to cores requirement. Output: {output}" 
    cluster.close()
    
def test_multi_process_workers():
    mp_workers = {
        "worker-1": {'cls': LocalJob, 'processes': 1, 'cores': 1, 'memory': '1GB', 'resources': {'worker-1': 1}},
        "worker-2": {'cls': LocalJob, 'processes': 2, 'cores': 1, 'memory': '1GB', 'resources': {'worker-2': 1}},
    }
    cluster = HDJCCluster(
        n_workers=1,
        workers=mp_workers
    )
    
    def dummy_work(x):
        time.sleep(2)
        return x + 1
    
    with Client(cluster) as client:
        count1 = client.submit(dummy_work, 1, resources={'worker-1': 1})
        count2 = client.map(dummy_work, [2, 3], resources={'worker-2': 1})
        
    cluster.close()
   
def test_adapt():
    mp_workers = {
        "worker-1": {'cls': LocalJob, 'processes': 1, 'cores': 1, 'memory': '1GB', 'resources': {'worker-1': 1}},
        "worker-2": {'cls': LocalJob, 'processes': 1, 'cores': 1, 'memory': '1GB', 'resources': {'worker-2': 1}},
    }
    cluster = HDJCCluster(
        n_workers=0,
        workers=mp_workers
    )
    cluster.adapt(
        minimum_jobs={'worker-1': 1, 'worker-2': 1},
        maximum_jobs={'worker-1': 5, 'worker-2': 3},
    )
    
    def fw1(x):
        worker = get_worker()
        time.sleep(10)
        dask_print('FW1:', worker.id == "worker-1")
        return x + 1
    
    def fw2(x):
        worker = get_worker()
        time.sleep(10)
        dask_print('FW2:', worker.id == "worker-2")
        return x + 2
    cluster.close()
    exit()
    with Client(cluster) as client:
        with io.StringIO() as buf, redirect_stdout(buf):
            futures1 = client.map(fw1, [i for i in range(5)], resources={'worker-1': 1})
            futures2 = client.map(fw2, [i for i in range(50, 55)], resources={'worker-2': 1})
            results1 = client.gather(futures1)
            results2 = client.gather(futures2)

            bufstr = buf.getvalue()
            print(
                f"Captured:\n\tFW1 calls: {bufstr.count('FW1: True')}/{bufstr.count('FW1: False')},\n\tFW2 calls: {bufstr.count('FW2: True')}/{bufstr.count('FW2: False')}"
            )
            
        #assert results1 == [x + 1 for x in range(50)]
        #assert results2 == [x + 2 for x in range(100)]

if __name__ == "__main__":
    #main()
    #test_multi_worker_types()
    #test_multi_worker_submit()
    #test_multi_process_workers()

    test_adapt()

