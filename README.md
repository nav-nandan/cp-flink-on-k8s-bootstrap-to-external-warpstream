# cp-flink-on-k8s-bootstrap-to-external-warpstream
Overall design of the set up describing a cp-flink deployment on K8s that bootstraps to a WarpStream cluster running external to K8s.

- cp-flink deployed on minikube using flink kubernetes operator and confluent manager for apache flink
- flink environment, compute pool, kafka catalog, kafka database is created for cp-flink
- the flink service will use Kafka Catalog to bootstrap to an external Confluent Platform cluster (deployed via docker-compose not deployed on the same K8s cluster as cp-flink)
- kube networking to bootstrap to CP brokers and schema registry - this is a little bit tricky when running cp-flink on minikube and having to get it to bootstrap to an external CP running on docker
- run and test Flink SQL statements via Flink SQL shell

![cp-flink-minikube-external-warpstream-docker-compose](https://github.com/nav-nandan/cp-flink-on-k8s-bootstrap-to-external-warpstream/blob/main/cp-flink-minikube-to-external-warpstream-docker-compose.png)

## Steps to setup
Clone the repo and set working directory
```
git clone https://github.com/nav-nandan/cp-flink-on-k8s-bootstrap-to-external-warpstream.git
cd cp-flink-on-k8s-bootstrap-to-external-warpstream
```

Ensure Docker (and/or Docker Desktop) is running locally
```
docker info
```

Deploy Confluent Platform cluster via docker-compose and verify services
```
docker-compose up -d

docker ps
CONTAINER ID   IMAGE                                                         COMMAND                  CREATED      STATUS      PORTS                                                                                                                                  NAMES
0a796423697c   public.ecr.aws/warpstream-labs/warpstream_agent:latest   "/warpstream agent"      10 hours ago   Up 10 hours   0.0.0.0:8080->8080/tcp, [::]:8080->8080/tcp, 0.0.0.0:9092->9092/tcp, [::]:9092->9092/tcp                                               warpstream-agent
31d26131ca71   confluentinc/cp-schema-registry:7.9.2                    "/etc/confluent/dock…"   10 hours ago   Up 10 hours   0.0.0.0:8085->8085/tcp, [::]:8085->8085/tcp                                                                                            schema-registry
1d240e6da694   minio/minio:latest                                       "/usr/bin/docker-ent…"   13 hours ago   Up 13 hours   0.0.0.0:9000-9001->9000-9001/tcp, [::]:9000-9001->9000-9001/tcp                                                                        minio
```

Start Minikube using Docker driver and verify services
```
minikube start --driver=docker

docker ps
CONTAINER ID   IMAGE                                                         COMMAND                  CREATED      STATUS      PORTS                                                                                                                                  NAMES
0a796423697c   public.ecr.aws/warpstream-labs/warpstream_agent:latest   "/warpstream agent"      10 hours ago   Up 10 hours   0.0.0.0:8080->8080/tcp, [::]:8080->8080/tcp, 0.0.0.0:9092->9092/tcp, [::]:9092->9092/tcp                                               warpstream-agent
31d26131ca71   confluentinc/cp-schema-registry:7.9.2                    "/etc/confluent/dock…"   10 hours ago   Up 10 hours   0.0.0.0:8085->8085/tcp, [::]:8085->8085/tcp                                                                                            schema-registry
82625bf9da24   gcr.io/k8s-minikube/kicbase:v0.0.48                      "/usr/local/bin/entr…"   13 hours ago   Up 13 hours   127.0.0.1:56830->22/tcp, 127.0.0.1:56833->2376/tcp, 127.0.0.1:56831->5000/tcp, 127.0.0.1:56832->8443/tcp, 127.0.0.1:56829->32443/tcp   minikube
1d240e6da694   minio/minio:latest                                       "/usr/bin/docker-ent…"   13 hours ago   Up 13 hours   0.0.0.0:9000-9001->9000-9001/tcp, [::]:9000-9001->9000-9001/tcp                                                                        minio

minikube status           
minikube
type: Control Plane
host: Running
kubelet: Running
apiserver: Running
kubeconfig: Configured

kubectl get ns
NAME                   STATUS   AGE
default                Active   9d
kube-node-lease        Active   9d
kube-public            Active   9d
kube-system            Active   9d
kubernetes-dashboard   Active   51m
```

Check for host and gateway IP and DNS resolution
```
## On Host
ifconfig | grep inet

## Add host IP mapping to docker container hostnames to /etc/hosts on localhost
cat /etc/hosts
<host-ip> broker
<host-ip> zookepeer
<host-ip> schema-registry


## On Minikube Gateway
minikube ssh
docker@minikube:~$ ip a | grep inet

## Verify the Minikube gateway hostname is resolvable to host IP and respective Confluent Platform services are accessible from within Minikube
minikube ssh

docker@minikube:~$ nslookup host.minikube.internal
Server:		<gateway-ip>
Address:	<gateway-ip>#53

** server can't find host.minikube.internal: NXDOMAIN

## the gateway IP and special hostname (host.minikube.internal) is not reachable from host and is used internally by minikube

docker@minikube:~$ nc -vz host.minikube.internal 9092
Connection to host.minikube.internal 9092 port [tcp/*] succeeded!
docker@minikube:~$ nc -vz host.minikube.internal 8081
Connection to host.minikube.internal 8081 port [tcp/tproxy] succeeded!

```

[Install Confluent Manager for Flink](https://docs.confluent.io/cp-flink/current/installation/helm.html) and verify services
```
kubectl get ns        
NAME              STATUS   AGE
cert-manager      Active   12h
confluent         Active   12h
default           Active   13h
kube-node-lease   Active   13h
kube-public       Active   13h
kube-system       Active   13h

kubectl get svc                 
NAME                             TYPE        CLUSTER-IP     EXTERNAL-IP   PORT(S)   AGE
NAME                                                TYPE        CLUSTER-IP      EXTERNAL-IP   PORT(S)             AGE
cmf-service                                         ClusterIP   10.107.11.83    <none>        80/TCP              12h
flink-operator-webhook-service                      ClusterIP   10.98.115.203   <none>        443/TCP             12h
```

Expose `cmf-service` to be able to create Environment, Compute Pool, Kafka Catalog, Kafka Database
```
kubectl port-forward svc/cmf-service 8088:80 -n confluent

export CONFLUENT_CMF_URL=http://127.0.0.1:8088

confluent flink environment create flink-sql --url $CONFLUENT_CMF_URL --kubernetes-namespace confluent

confluent flink environment list --url $CONFLUENT_CMF_URL
    Name    | Kubernetes Namespace |          Created Time          |          Updated Time           
------------+----------------------+--------------------------------+---------------------------------
  flink-sql | confluent            | 2026-05-22 06:42:30.042 +0000  | 2026-05-22 06:42:30.042 +0000   
            |                      | UTC                            | UTC                             

confluent flink compute-pool create compute-pool.json --environment flink-sql --url http://localhost:8088

confluent flink compute-pool list --url $CONFLUENT_CMF_URL --environment flink-sql
       Creation Time       | Name |   Type    |   Phase    
---------------------------+------+-----------+------------
  2026-05-22T06:43:21.603Z | pool | DEDICATED | DEDICATED  

confluent flink catalog create catalog.json --url $CONFLUENT_CMF_URL

confluent flink catalog list --url $CONFLUENT_CMF_URL                        
       Creation Time       |   Name    | Databases  
---------------------------+-----------+------------
  2026-05-22T07:10:25.314Z | kafka-cat |            


curl -sf -H "Content-Type: application/json" \                            
  -X POST http://localhost:8088/cmf/api/v1/catalogs/kafka/kafka-cat/databases \
  -d @database.json
{"apiVersion":"cmf.confluent.io/v1","kind":"KafkaDatabase","metadata":{"name":"kafka-db","creationTimestamp":"2026-05-22T15:54:47.775Z","updateTimestamp":"2026-05-22T15:54:47.775Z","uid":"d1cf8d85-eb24-46f6-afc7-d4c2f915b44a","labels":{},"annotations":{}},"spec":{"kafkaCluster":{"connectionConfig":{"bootstrap.servers":"host.minikube.internal:9092"},"connectionSecretId":null},"ddlEnvironments":["flink-sql"]},"status":{"environmentsWithAccess":[]}}
```

Open Flink SQL Shell and run SQL statements
```
confluent --environment flink-sql --compute-pool pool flink shell
Welcome! 
To exit, press Ctrl-Q or type "exit". 

[Ctrl-Q] Quit [Ctrl-S] Toggle Completions 
> SHOW CATALOGS;
Statement name: cli-20260523-014240-73ff79a87ccd444351d38616
Submitting statement...
Statement successfully submitted.
Details: Statement execution completed.
Finished statement execution. Statement phase: COMPLETED.
Details: Statement execution completed.
+--------------+
| catalog name |
+--------------+
| kafka-cat    |
+--------------+
> SHOW DATABASES;
Statement name: cli-20260523-014244-ad160863dec018820b0c14dd
Submitting statement...
Statement successfully submitted.
Details: Statement execution completed.
Finished statement execution. Statement phase: COMPLETED.
Details: Statement execution completed.
+---------------+
| database name |
+---------------+
| kafka-db      |
+---------------+
> SHOW TABLES;
Statement name: cli-20260523-014248-eb4148ebf25d8da28aade18e
Submitting statement...
Statement successfully submitted.
Details: Statement execution completed.
Finished statement execution. Statement phase: COMPLETED.
Details: Statement execution completed.
+------------+
| table name |
+------------+
| cpc-test   |
| swing-cpc  |
| swing-test |
| test       |
+------------+
```

![warpstream-topics-view](https://github.com/nav-nandan/cp-flink-on-k8s-bootstrap-to-external-warpstream/blob/main/warpstream-topics-view.png)