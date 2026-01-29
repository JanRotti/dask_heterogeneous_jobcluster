import dask
import logging
import asyncio
import weakref
import math

from dask.distributed import Worker

from distributed.scheduler import Scheduler
from distributed.deploy.spec import SpecCluster

from dask_jobqueue.core import Job, JobQueueCluster, Status, Security
from dask_jobqueue.local import LocalJob
import re

class HDJCCluster(JobQueueCluster):
    
    _job_cls: type[Job] = LocalJob
    
    def __init__(self,
        workers: dict[str, dict] = {},
        n_workers: dict[str, int] | int = 0,
        job_cls: Job | None = None,
        loop=None,
        security=None,
        shared_temp_directory=None,
        silence_logs="error",
        name=None,
        asynchronous=False,
        scheduler_options=None,
        scheduler_cls=Scheduler,
        interface=None,
        protocol=None,
        config_name=None,
        **job_kwargs             
        ):
        
        self.status = Status.created
        
        default_job_cls = getattr(type(self), "_job_cls", None)
        self.job_cls = default_job_cls
        if job_cls is not None:
            self.job_cls = job_cls
        
        default_config_name = self.job_cls.default_config_name()
            
        if config_name is None:
            config_name = default_config_name    
        
        if interface is None:
            interface = dask.config.get("jobqueue.%s.interface" % config_name)
        if scheduler_options is None:
            scheduler_options = dask.config.get(
                "jobqueue.%s.scheduler-options" % config_name, {}
            )
            
        if protocol is None and security is not None:
            protocol = "tls://"
            
        if security is True:
            try:
                security = Security.temporary()
            except ImportError:
                raise ImportError(
                    "In order to use TLS without pregenerated certificates `cryptography` is required,"
                    "please install it using either pip or conda"
                )
                
        default_scheduler_options = {
            "protocol": protocol,
            "dashboard_address": ":8787",
            "security": security,
        }
        # scheduler_options overrides parameters common to both workers and scheduler
        scheduler_options = dict(default_scheduler_options, **scheduler_options)

        # Use the same network interface as the workers if scheduler ip has not
        # been set through scheduler_options via 'host' or 'interface'
        if "host" not in scheduler_options and "interface" not in scheduler_options:
            scheduler_options["interface"] = interface

        scheduler = {
            "cls": scheduler_cls,
            "options": scheduler_options,
        }

        if shared_temp_directory is None:
            shared_temp_directory = dask.config.get(
                "jobqueue.%s.shared-temp-directory" % config_name
            )
            
        self.shared_temp_directory = shared_temp_directory
        
        job_kwargs["config_name"] = config_name
        job_kwargs["interface"] = interface
        job_kwargs["protocol"] = protocol
        job_kwargs["security"] = self._get_worker_security(security)
        
        self._job_kwargs = job_kwargs
        self._available_worker_specs = {}
        
        for key, specs in workers.items():
            self.add_worker_type(key, specs)
        
        name = name or "hdjc-cluster"
        SpecCluster.__init__(
            self,
            scheduler=scheduler,
            workers=[],
            loop=loop,
            security=security,
            silence_logs=silence_logs,
            asynchronous=asynchronous,
            name=name,
        )  

        if n_workers:
            self.scale(n_workers)
        else:
            logging.warning("'n_workers' is 0, no workers will be started initially. Use the 'scale' method to add workers.")   
                
    def adapt(
        self, 
        *args, 
        minimum_jobs: int | dict | None = None, 
        maximum_jobs: int | dict | None = None, 
        **kwargs
        ):
        # TODO: dictionary version doesnt guarantee the worker types proportions being correct? Maybe they do
        if isinstance(minimum_jobs, int):
            kwargs["minimum"] = minimum_jobs * math.prod([specs.get('processes', 1) for specs in self._available_worker_specs.values()]) 
        if isinstance(maximum_jobs, int):
            kwargs["maximum"] = maximum_jobs * math.prod([specs.get('processes', 1) for specs in self._available_worker_specs.values()])
        
        if isinstance(minimum_jobs, dict):
            min_workers = 0
            for key, n_jobs in minimum_jobs.items():
                if key not in self._available_worker_specs:
                    raise KeyError(f"Worker group '{key}' not found in cluster")
                specs = self._available_worker_specs[key]["options"]
                processes = specs.get('processes', 1)
                min_workers += n_jobs * processes
            kwargs["minimum"] = min_workers
            
        if isinstance(maximum_jobs, dict):
            max_workers = 0
            for key, n_jobs in maximum_jobs.items():
                if key not in self._available_worker_specs:
                    raise KeyError(f"Worker group '{key}' not found in cluster")
                specs = self._available_worker_specs[key]["options"]
                processes = specs.get('processes', 1)
                max_workers += n_jobs * processes
            kwargs["maximum"] = max_workers

        return super().adapt(*args, **kwargs)
        
    def scale(
        self, n: dict[str, int] | int, jobs: int = 0, memory = None, cores = None 
        ) -> None:
        
        avail_worker_specs = self._available_worker_specs
        
        if isinstance(n, int): # Required for compatibility and closure
            n = {key: n for key in avail_worker_specs}
        
        assert isinstance(n, dict)
        
        desired = {}
        available_workers = dict(self.workers)
        
        for key, n_workers in n.items():
            if key not in avail_worker_specs:
                raise KeyError(f"Worker group '{key}' not found in cluster")
            assert isinstance(n_workers, int), f"n_workers must be an integer, got {type(n_workers)}"
            template = avail_worker_specs[key]
            
            for i in range(n_workers):
                name = f"{self._name}-{key}-{i}"
                if name in self.worker_spec: # Already exists
                    desired[name] = available_workers[name]
                else: # Create
                    desired[name] = template
                   
        # Copy over existing workers that are not mentioned in n to scale
        for name, worker in available_workers.items():
            es_name = re.escape(self._name)  
            pattern = re.compile(rf"^{es_name}-(?P<key>.+)-(?P<i>\d+)$")            
            m = pattern.match(name)
            key = m.group("key")
            if key in n:
                continue # Handled above
            desired[name] = worker 
          
        self.worker_spec = desired
        
        assert self.loop is not None, "Cluster loop is not initialized"
        self.loop.add_callback(self._correct_state_internal)
        
    def add_worker_type(self, key: str, specs: dict) -> None:
        if key in self._available_worker_specs:
            raise KeyError(f"Worker type '{key}' already exists in the cluster.")
        
        specs.update(self._job_kwargs) # Default job kwargs
        if "cls" in specs:
            if not issubclass(specs["cls"], Job):
                raise TypeError(f"cls must be a subclass of dask_jobqueue.core.Job. Got {specs['cls']}")        
        cls = specs.pop("cls", self.job_cls)
        specs["config_name"] = self.job_cls.default_config_name()
            
        if issubclass(cls, Job):
            # Reinterpret resource specifications for Job subclass
            
            resources = specs.pop("resources", {})
            worker_extra_args = specs.get("worker_extra_args", [])
            if resources:
                worker_extra_args.extend(["--resources", ",".join(f"{k}={v}" for k, v in resources.items())])
            specs["worker_extra_args"] = worker_extra_args
            
        self._available_worker_specs[key] = {"cls": cls, "options": specs}