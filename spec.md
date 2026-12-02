Job (scheduler is the source of truth):

1. state:   
2. Job\_id   
3. Command / file  
4. Priority   
5. Cores  
6. Ram   
7. Time   
8. Gpu 

	JobEvent (worker \-\> scheduler)

1. Job\_id  
2. State  
3. Current ram  
4. Page fault  
5. Cpu time  
6. Failure\_reason   
7. Logs\_since\_last\_succesful\_heartbeat

	WorkerRegister:

1. 

	

—

Message: a struct with a bunch of fields

1. DiscoveryRequest: client/worker \-\> scheduler  
2. DiscoveryResponse: scheduler IP address  
   

	  
	(**CLIENT – SCHEDULER)**

LoginRequest (username) : client to scheduler  
LoginResponse (status, \[err\]) : scheduler to client

NodesRequest ( ) : client to scheduler  
NodesResponse (n\_workers, \[worker\_id, worker\_state, free\_cores, total\_cores, free\_ram, total\_ram, free\_gpu, running jobs\]) : scheduler to client

SubmitJob (file\_path, flags, \*\[\]): client to the scheduler  
SubmitJobResponse (job\_id, username): scheduler to client 

StatusRequest(job\_id) : client to scheduler  
StatusResponse(job\_state, worker\_id, user, telemetry)

LogsReq (job\_id)   
LogsRes (status)

LogSubsribeReq (job\_id) : Client \-\> scheduler  
LogSubscribeRes (status) : Scheduler-\>Client

CancelJob (job): client to scheduler  
CancelJobResponse (status): scheduler to client  
	  
JobEvent(...) \-\> scheduler \-\> client

ClientHeartbeat ( ) \-\> ClientHeartbeat()

	**(WORKER – SCHEDULER)** 

	DiscoveryRequest(): worker \-\> broadcast ip  
	DiscoveryReply(scheduler\_ip\_address, scheduler\_port): scheduler \-\> worker

WorkerRegister(cores, ram, gpu): worker \-\> scheduler  
WorkerRegisterResponse(worker\_id): scheduler \-\> worker

WorkerStartJob(job): scheduler \-\> worker  
WorkerJobEvent(JobEvent): worker \-\> scheduler	

KillJob(job): scheduler \-\> worker  
KillJobResponse(status): worker \-\> scheduler ?? did the kill work? Does the job exist? Is the job even running blah

WorkerHeartbeat (worker\_id, \[JobEvents\]): worker \-\> scheduler \# every job running on this worker, JobEvent struct for that   
WorkerHeartbeatResponse ( ) 

MarkDraining () : worker \-\> scheduler

Milestone 1:

1. Basic job running (client, scheduler, worker)  
   1. Client can submit a job  
   2. Scheduler should be able to send job to worker (find alive worker with free resources)  
   3. Worker needs to run the job  
2. Implement network sockets (common)  
   1. Discovery   
   2. Message passing   
3. Client prompt (client)   
   1. Submit jobs  
   2. Receive and show messages from scheduler about job status etc  
   3. View logs from running jobs and also finished jobs  
   4. Cancel job  
4. Basic FIFO/Priority Queue (scheduler) \- not done  
   1. In each pass of the scheduler, find a scheduled job and try to send it to a worker  
5. Run a job with basic limits (worker)  
   1. Independent working directory  
   2. Privilege drop (worker runs as root, jobs run under unprivileged user like \`nobody\`)   
   3. Time limit  
   4. Memory limit  
   5. guard against fork bomb

	Milestone 2:  
		 

1. Handle failure (scheduler)  \- not done  
   1. if worker misses 1 or 2 heartbeats to scheduler, worker considered SUSPECTED \-\> no new jobs assigned. If worker misses 3, worker is considered DEAD.   
   2. RUNNING jobs on dead worker is considered LOST and is sent back to scheduler queue. Retried on another worker.  
   3.  3 failed retries means job is FAILED\_PERMANENT

      

2. Tracking  (scheduler, worker) \- not done  
   1. Worker heartbeats to scheduler  
1. Job cpu/ram etc needs to be sent from worker to scheduler in every heartbeat, so that the client can fetch job status easily  
   2. If job dies, worker should report why it died (for example: CPU limit reached, time limit exceeded, segfault, etc)  
3. Job Cancellation  (client minimal, scheduler, worker)   
   1. Client can cancel job  
   2. If not is not started yet, just remove from scheduler queue  
   3. Otherwise scheduler should ask worker to kill the job  
4. Load aware scheduling (scheduler)  
   1. When picking a worker for a job, scheduler should pick the one with the lowest CPU load  
5. Streaming logs (client, scheduler, worker)  
   1. Client should be able to see running job logs in real time  
   2. Scheduler should keep at least 64kb of job output in memory (so that client `log` command works after job  
6. Graceful graining (worker, scheduler)  
   1. Worker can type drain (or ctrl-c) which should tell the scheduler to mark that worker as draining and stop sending it jobs

	