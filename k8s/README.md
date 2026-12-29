# Minikube deployment

Each household has five sensors and a dedicated MQTT bridge. Sensor network policies require a CNI with NetworkPolicy support.

The manifests use `emptyDir` for Kafka and InfluxDB data. The data is lost when
their pods are replaced. Local application images are loaded into Minikube's
Docker daemon and use `imagePullPolicy: Never`.

Run these commands from the repository root in Windows PowerShell.

## Start Minikube and build local images

```powershell
minikube start --cni=calico
minikube docker-env | Invoke-Expression

docker build -t heatpump/streams-app:1.0 .\streams-app
docker build -t heatpump/gateway:1.0 .\gateway
docker build -t heatpump/commander:1.0 .\commander
docker build -t heatpump/storage:1.0 .\storage
docker build -t heatpump/sensor:1.0 .\sensor_temperature
```

The Mosquitto, Kafka and InfluxDB images are pulled from their public image
repositories. The `kafka-init` Job creates all project topics with three
partitions and compacted `user-settings`. The application and Python bridge
pods wait for the topics before starting. Python consumers also retry their
startup connections where applicable.

## Apply and inspect the deployment

```powershell
kubectl apply -f .\k8s\
kubectl get pods -n heatpump
kubectl get services -n heatpump
kubectl get jobs -n heatpump
kubectl logs -n heatpump deployment/streams-app --tail=100
kubectl logs -n heatpump deployment/gateway --tail=50
kubectl logs -n heatpump deployment/commander --tail=50
kubectl logs -n heatpump deployment/storage --tail=50
```

Wait for the `kafka-init` Job to complete and the application pods to become
ready. The sensor containers restart if Mosquitto is not ready yet.

## Scale Kafka Streams and observe pod recovery

```powershell
kubectl scale deployment streams-app --replicas=2 -n heatpump
kubectl get pods -n heatpump -w
```

Delete one Streams pod to let its Deployment replace it and let Kafka Streams
reassign the tasks:

```powershell
$pod = kubectl get pods -n heatpump -l app=streams-app -o 'jsonpath={.items[0].metadata.name}'
kubectl delete pod $pod -n heatpump
kubectl get pods -n heatpump -w
kubectl logs -n heatpump deployment/streams-app --tail=100
```

## Access InfluxDB

Run this in a separate PowerShell window; it stays active while the port
forward is in use:

```powershell
kubectl port-forward -n heatpump service/influxdb 8086:8086
```

Open http://localhost:8086. The development credentials are `admin` /
`adminpassword123`; the token is defined in `stack.yaml` as a Kubernetes
Secret for this local project.

## Tear down

```powershell
kubectl delete -f .\k8s\
minikube stop
```
