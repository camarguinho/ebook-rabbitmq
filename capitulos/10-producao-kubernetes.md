[← Capítulo anterior](09-cluster.md) | [Próximo capítulo →](11-seguranca.md)

---

# Capítulo 10 — RabbitMQ em Produção com Kubernetes

---

## Visão Geral

Executar RabbitMQ em Kubernetes exige atenção a:
- **Persistência:** Filas duráveis precisam de PersistentVolumes.
- **Networking:** AMQP (5672), Management (15672) e clustering (4369, 25672) precisam de Service dedicados.
- **Alta disponibilidade:** O RabbitMQ Cluster Operator automatiza formação de cluster e reconciliação.
- **Segurança:** TLS, secrets gerenciados, mTLS entre nós.
- **Observabilidade:** Prometheus + Grafana com o plugin `rabbitmq_prometheus`.

---

## RabbitMQ Cluster Operator

O **RabbitMQ Cluster Operator** é o modo recomendado para deploiar RabbitMQ em Kubernetes. Ele gerencia a formação do cluster, upgrades rolling, persistência e configuração via CRDs.

```bash
# Instalar o operator via kubectl
kubectl apply -f https://github.com/rabbitmq/cluster-operator/releases/latest/download/cluster-operator.yml

# Verificar o operator
kubectl get pods -n rabbitmq-system
```

### Recurso RabbitmqCluster

```yaml
# rabbitmq-cluster.yaml
apiVersion: rabbitmq.com/v1beta1
kind: RabbitmqCluster
metadata:
  name: rabbitmq-producao
  namespace: mensageria
spec:
  replicas: 3

  image: rabbitmq:3.13-management

  resources:
    requests:
      cpu: "500m"
      memory: "1Gi"
    limits:
      cpu: "2000m"
      memory: "2Gi"

  persistence:
    storageClassName: gp2
    storage: "20Gi"

  rabbitmq:
    additionalPlugins:
      - rabbitmq_prometheus
      - rabbitmq_shovel
      - rabbitmq_shovel_management
    additionalConfig: |
      vm_memory_high_watermark.relative = 0.6
      disk_free_limit.relative = 1.5
      log.console.level = info
      heartbeat = 30

  tls:
    secretName: rabbitmq-tls-secret

  affinity:
    podAntiAffinity:
      requiredDuringSchedulingIgnoredDuringExecution:
        - labelSelector:
            matchLabels:
              app.kubernetes.io/name: rabbitmq-producao
          topologyKey: kubernetes.io/hostname
```

```bash
kubectl apply -f rabbitmq-cluster.yaml

# Acompanhar o status
kubectl get rabbitmqcluster -n mensageria
kubectl describe rabbitmqcluster rabbitmq-producao -n mensageria
```

---

## Helm Chart (Bitnami)

Para ambientes onde o Operator não está disponível, o chart Bitnami é uma alternativa matura:

```bash
helm repo add bitnami https://charts.bitnami.com/bitnami
helm repo update

helm install rabbitmq bitnami/rabbitmq \
  --namespace mensageria \
  --create-namespace \
  --set auth.username=admin \
  --set auth.password=minha-senha-segura \
  --set replicaCount=3 \
  --set persistence.size=20Gi \
  --set persistence.storageClass=gp2 \
  --set metrics.enabled=true \
  --set metrics.serviceMonitor.enabled=true
```

### values.yaml personalizado

```yaml
# values.yaml
auth:
  username: admin
  password: ""  # usar existingPasswordSecret
  existingPasswordSecret: rabbitmq-credentials
  existingErlangSecret: rabbitmq-erlang-cookie

replicaCount: 3

resources:
  requests:
    cpu: 500m
    memory: 1Gi
  limits:
    cpu: 2000m
    memory: 2Gi

persistence:
  enabled: true
  size: 20Gi
  storageClass: gp2

metrics:
  enabled: true
  serviceMonitor:
    enabled: true
    namespace: monitoring

extraConfiguration: |-
  vm_memory_high_watermark.relative = 0.6
  disk_free_limit.relative = 1.5
  heartbeat = 30
```

---

## PersistentVolumeClaims e StorageClass

```text
   ┌──────────────────────────────────────────────────────────────────┐
   │              PERSISTÊNCIA NO KUBERNETES                           │
   │                                                                  │
   │  StatefulSet "rabbitmq"                                          │
   │  ┌──────────┐  ┌──────────┐  ┌──────────┐                       │
   │  │  Pod-0   │  │  Pod-1   │  │  Pod-2   │                       │
   │  │          │  │          │  │          │                       │
   │  │ /var/lib/│  │ /var/lib/│  │ /var/lib/│                       │
   │  │ rabbitmq │  │ rabbitmq │  │ rabbitmq │                       │
   │  └────┬─────┘  └────┬─────┘  └────┬─────┘                       │
   │       │             │             │                              │
   │  ┌────▼─────┐  ┌────▼─────┐  ┌────▼─────┐                       │
   │  │   PVC    │  │   PVC    │  │   PVC    │                       │
   │  │ data-0   │  │ data-1   │  │ data-2   │                       │
   │  │  20Gi    │  │  20Gi    │  │  20Gi    │                       │
   │  └──────────┘  └──────────┘  └──────────┘                       │
   └──────────────────────────────────────────────────────────────────┘
```

> O RabbitMQ usa um **StatefulSet** — pods têm identidades estáveis (`rabbitmq-0`, `rabbitmq-1`...) e PVCs dedicados que persistem mesmo após restarts ou reschedule de pods.

---

## Services

```yaml
# Service para AMQP (acesso das aplicações)
apiVersion: v1
kind: Service
metadata:
  name: rabbitmq-amqp
  namespace: mensageria
spec:
  selector:
    app.kubernetes.io/name: rabbitmq-producao
  ports:
    - name: amqp
      port: 5672
      targetPort: 5672
    - name: amqps
      port: 5671
      targetPort: 5671
  type: ClusterIP

---
# Service para Management UI (interno ou LoadBalancer)
apiVersion: v1
kind: Service
metadata:
  name: rabbitmq-management
  namespace: mensageria
spec:
  selector:
    app.kubernetes.io/name: rabbitmq-producao
  ports:
    - name: management
      port: 15672
      targetPort: 15672
    - name: prometheus
      port: 15692
      targetPort: 15692
  type: ClusterIP
```

---

## Health Checks (Probes)

```yaml
# Probes para o container RabbitMQ
livenessProbe:
  exec:
    command:
      - rabbitmq-diagnostics
      - check_port_connectivity
  initialDelaySeconds: 60
  periodSeconds: 30
  timeoutSeconds: 10
  failureThreshold: 3

readinessProbe:
  exec:
    command:
      - rabbitmq-diagnostics
      - check_running
  initialDelaySeconds: 20
  periodSeconds: 15
  timeoutSeconds: 10
  failureThreshold: 3

startupProbe:
  exec:
    command:
      - rabbitmq-diagnostics
      - check_running
  initialDelaySeconds: 10
  periodSeconds: 10
  failureThreshold: 30
```

---

## TLS no Kubernetes

```bash
# Gerar certificados com cert-manager
kubectl apply -f - <<EOF
apiVersion: cert-manager.io/v1
kind: Certificate
metadata:
  name: rabbitmq-tls
  namespace: mensageria
spec:
  secretName: rabbitmq-tls-secret
  duration: 8760h
  renewBefore: 720h
  subject:
    organizations:
      - "MinhaEmpresa"
  dnsNames:
    - rabbitmq-producao
    - rabbitmq-producao.mensageria.svc.cluster.local
    - "*.rabbitmq-producao-nodes.mensageria"
  issuerRef:
    name: cluster-issuer
    kind: ClusterIssuer
EOF
```

```java
// Conectar via AMQPS (TLS) no Java Client
ConnectionFactory factory = new ConnectionFactory();
factory.setHost("rabbitmq-amqp.mensageria.svc.cluster.local");
factory.setPort(5671);
factory.useSslProtocol();  // TLS com validação padrão do JVM truststore

// Ou com TrustManager customizado
SSLContext ctx = SSLContext.getInstance("TLSv1.3");
ctx.init(null, new TrustManager[]{...}, new SecureRandom());
factory.useSslProtocol(ctx);
```

---

## Configuração de Recursos e Limites

```yaml
resources:
  requests:
    cpu: "500m"      # Garantido pelo scheduler
    memory: "1Gi"
  limits:
    cpu: "2000m"     # Máximo — OOMKill se ultrapassar memória!
    memory: "2Gi"
```

**Parâmetros de memória do RabbitMQ alinhados com os limites do pod:**

```
# rabbitmq.conf
# Limite de memória: 60% do limit do container (2Gi * 0.6 = 1.2Gi)
vm_memory_high_watermark.relative = 0.6

# Mínimo de disco livre
disk_free_limit.relative = 1.5
```

> **Importante:** O `vm_memory_high_watermark` é calculado sobre a memória total do host se não configurado corretamente. Em containers, use `total_memory_available_override_value` ou `vm_memory_high_watermark_paging_ratio` para sincronizar com os limites do K8s.

---

## Topologia Multi-AZ

```text
   ┌──────────────────────────────────────────────────────────────────┐
   │              CLUSTER MULTI-AZ (EKS / AKS / GKE)                 │
   │                                                                  │
   │  AZ-a                 AZ-b                 AZ-c                  │
   │  ┌─────────────┐     ┌─────────────┐     ┌─────────────┐         │
   │  │ rabbitmq-0  │     │ rabbitmq-1  │     │ rabbitmq-2  │         │
   │  │ (Quorum     │◄───►│ (Quorum     │◄───►│ (Quorum     │         │
   │  │  leader)    │     │  follower)  │     │  follower)  │         │
   │  └─────────────┘     └─────────────┘     └─────────────┘         │
   │                                                                  │
   │  Pod Anti-Affinity garante 1 pod por AZ                          │
   └──────────────────────────────────────────────────────────────────┘
```

```yaml
# Pod anti-affinity — 1 pod RabbitMQ por nó de K8s
affinity:
  podAntiAffinity:
    requiredDuringSchedulingIgnoredDuringExecution:
      - labelSelector:
          matchLabels:
            app.kubernetes.io/name: rabbitmq-producao
        topologyKey: topology.kubernetes.io/zone
```

---

## Resumo

| Componente | Solução Recomendada |
|-----------|-------------------|
| **Deploy** | RabbitMQ Cluster Operator ou Helm Bitnami |
| **Persistência** | StatefulSet + PVC (StorageClass block, ex.: gp2) |
| **Alta disponibilidade** | 3 réplicas em 3 AZs + Quorum Queues |
| **TLS** | cert-manager + AMQPS (porta 5671) |
| **Health checks** | `rabbitmq-diagnostics check_running` (liveness + readiness) |
| **Recursos** | Requests/Limits + vm_memory_high_watermark alinhado |
| **Observabilidade** | Plugin `rabbitmq_prometheus` + ServiceMonitor |

---

[← Capítulo anterior](09-cluster.md) | [Próximo capítulo →](11-seguranca.md)
