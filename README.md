# Orders-Flow

A tiny "place an order" feature split into three FastAPI services that talk to each other only through **Redis Streams**.

```
            POST /orders
                 │
        ┌────────▼────────┐  orders.created   ┌───────────────────┐
        │  order-service  │ ────────────────▶ │ inventory-service │
        │   (port 8000)   │                   │    (port 8001)    │
        └────────▲────────┘                   └─────────┬─────────┘
                 │        inventory.events              │
                 └──────────────────┬───────────────────┘
                                    │  (fan-out: each service has its own consumer group)
                         ┌──────────▼───────────┐
                         │ notification-service │
                         │     (port 8002)      │
                         └──────────────────────┘
```

1. **order-service** saves the order as `PENDING` and publishes `orders.created`.
2. **inventory-service** reserves stock for the whole order atomically (Lua script) and publishes `reserved` or `rejected` to `inventory.events`.
3. **order-service** reads `inventory.events` and marks the order `CONFIRMED` / `REJECTED`.
4. **notification-service** reads the same `inventory.events` and "emails" the customer.

## Redis concepts used

| Concept | Where |
|---|---|
| Streams + consumer groups (`XADD`, `XREADGROUP`, `XACK`) | all services |
| Fan-out (two groups on one stream) | `inventory.events` → order + notification |
| Pending-message recovery after a crash (read id `0` first) | `consume()` |
| Dead-letter stream for poison messages | `<stream>.dlq` |
| Idempotent consumer (skip redelivered orders) | `inventory:processed:<id>` key |
| Atomic multi-key logic with Lua | stock reservation |
| `MULTI` pipeline: save + publish together | `POST /orders` |

Consumer name = hostname, so in Kubernetes every pod replica is a distinct consumer and the group spreads messages across them.

## Run with Docker Compose

```powershell
docker compose up --build
```

Seed stock: `KEYBOARD-01: 10`, `MOUSE-01: 25`, `MONITOR-27: 3`.

```powershell
# place an order
$o = Invoke-RestMethod -Method Post http://localhost:8000/orders -ContentType application/json -Body '{"customer_email":"jane@example.com","items":[{"sku":"KEYBOARD-01","quantity":2},{"sku":"MOUSE-01","quantity":1}]}'

# a moment later it's CONFIRMED
Invoke-RestMethod http://localhost:8000/orders/$($o.id)

# stock went down
Invoke-RestMethod http://localhost:8001/stock

# the customer got an email
Invoke-RestMethod "http://localhost:8002/notifications?email=jane@example.com"

# try to buy more monitors than exist -> REJECTED + "sorry" email
Invoke-RestMethod -Method Post http://localhost:8000/orders -ContentType application/json -Body '{"customer_email":"bob@example.com","items":[{"sku":"MONITOR-27","quantity":5}]}'
```

Interactive docs: http://localhost:8000/docs, :8001/docs, :8002/docs.

Peek inside Redis:

```powershell
docker compose exec redis redis-cli XINFO GROUPS inventory.events
```

## Run on Kubernetes (Docker Desktop / kind / minikube)

```powershell
docker compose down             # free ports 8000-8002
docker compose build            # builds shop/*:1.1 images locally
kubectl apply -f k8s/
kubectl get pods -o wide        # wait until all are 1/1 Running
kubectl port-forward svc/order-service 8000:80          # one terminal each
kubectl port-forward svc/inventory-service 8001:80
kubectl port-forward svc/notification-service 8002:80
```

### What the cluster looks like in Docker Desktop

With **Settings → Kubernetes → Enable Kubernetes** (kind mode), Docker Desktop runs each Kubernetes *node* as a container:

![Docker Desktop containers for a 4-node kind cluster](docs/docker-desktop-kind-nodes.png)

| Container | What it is |
|---|---|
| `desktop-control-plane` | The "brain": API server (the `…:6443` port `kubectl` talks to), scheduler, etcd |
| `desktop-worker`, `-worker2`, `-worker3` | Worker nodes; your pods (order-service, redis, …) run *inside* these |
| `kind-registry-mirror` | Lets the cluster pull images you built locally with `docker build` |
| `kind-cloud-provider` | Gives `LoadBalancer` Services an external IP on your machine |

So it's containers all the way down: your app containers run inside node containers. You won't see `order-service` in this list. Look for it with `kubectl get pods -o wide`, which also shows which worker node each pod landed on.

Docker Desktop's Kubernetes (kubeadm or kind mode) sees locally built images directly. Standalone kind: `kind load docker-image shop/order-service:1.1 ...`; minikube: `minikube image load ...`.

Ship a code change: bump the tag in `docker-compose.yml` + `k8s/*-service.yaml`, `docker compose build`, `kubectl apply -f k8s/` → rolling update.

Note: Kubernetes has no `depends_on`. Services may start before Redis; the consumer loop retries until Redis is reachable, and `/healthz` returns 503 if the consumer dies so the liveness probe restarts the pod. Redis here has no volume, so deleting its pod wipes orders and stock.

Try `kubectl scale deploy/inventory-service --replicas=3` and watch orders get spread across pods with `kubectl logs -l app=inventory-service -f`.
