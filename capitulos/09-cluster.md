[← Capítulo anterior](08-prioridade-ordenamento.md) | [Próximo capítulo →](10-producao-kubernetes.md)

---

# Capítulo 9 — RabbitMQ em Cluster

---

## Por que Usar Cluster

Um único nó de RabbitMQ tem limitações de throughput, memória e disponibilidade. Um cluster RabbitMQ distribui a carga entre múltiplos nós Erlang que compartilham metadados (exchanges, usuários, vhosts, policies) mas — nas Classic Queues — não replicam o conteúdo das filas por padrão.

**Benefícios do cluster:**
- Alta disponibilidade com Quorum Queues.
- Escalabilidade horizontal de conexões e canais.
- Tolerância a falha de nós individuais.
- Balanceamento de carga via HAProxy ou Load Balancer.

---

## Tipos de Nós

```text
   ┌──────────────────────────────────────────────────────────────────┐
   │                   TIPOS DE NÓS NO CLUSTER                        │
   │                                                                  │
   │  ┌──────────────────────┐    ┌──────────────────────┐           │
   │  │   Nó de Disco (Disk) │    │   Nó de RAM (RAM)    │           │
   │  │                      │    │                      │           │
   │  │  Armazena            │    │  Dados apenas em     │           │
   │  │  metadados no disco  │    │  memória             │           │
   │  │  e em memória        │    │                      │           │
   │  │                      │    │  Mais rápido para    │           │
   │  │  Obrigatório: ≥ 1    │    │  operações de        │           │
   │  │  nó de disco no      │    │  roteamento          │           │
   │  │  cluster             │    │                      │           │
   │  └──────────────────────┘    └──────────────────────┘           │
   │                                                                  │
   │  Recomendação de produção: TODOS os nós como Disk Nodes          │
   │  (RAM nodes são raros e trazem pouco benefício real)             │
   └──────────────────────────────────────────────────────────────────┘
```

---

## Formando um Cluster

### Via rabbitmqctl

```bash
# No nó 2 (rabbit@node2):
rabbitmqctl stop_app
rabbitmqctl join_cluster rabbit@node1
rabbitmqctl start_app

# Verificar status do cluster
rabbitmqctl cluster_status
```

### Via Variáveis de Ambiente (Docker)

```yaml
# docker-compose.yml — cluster de 3 nós
services:
  rabbitmq1:
    image: rabbitmq:3.13-management
    hostname: rabbitmq1
    environment:
      RABBITMQ_ERLANG_COOKIE: "MYSECRETCOOKIE"
      RABBITMQ_DEFAULT_USER: admin
      RABBITMQ_DEFAULT_PASS: admin
    ports:
      - "5672:5672"
      - "15672:15672"

  rabbitmq2:
    image: rabbitmq:3.13-management
    hostname: rabbitmq2
    environment:
      RABBITMQ_ERLANG_COOKIE: "MYSECRETCOOKIE"
      RABBITMQ_DEFAULT_USER: admin
      RABBITMQ_DEFAULT_PASS: admin
    depends_on:
      - rabbitmq1

  rabbitmq3:
    image: rabbitmq:3.13-management
    hostname: rabbitmq3
    environment:
      RABBITMQ_ERLANG_COOKIE: "MYSECRETCOOKIE"
      RABBITMQ_DEFAULT_USER: admin
      RABBITMQ_DEFAULT_PASS: admin
    depends_on:
      - rabbitmq1
```

> **Erlang Cookie:** Todos os nós do cluster devem ter o **mesmo** cookie Erlang (`RABBITMQ_ERLANG_COOKIE`). Esse mecanismo de autenticação é a base da comunicação entre nós.

---

## Quorum Queues no Cluster

A **Quorum Queue** (Capítulo 4) é o tipo de fila recomendado para produção em cluster. Ela usa o algoritmo **Raft** para replicar mensagens entre um conjunto de réplicas com quórum.

```text
   ┌─────────────────────────────────────────────────────────────────┐
   │           QUORUM QUEUE — REPLICAÇÃO EM CLUSTER                  │
   │                                                                 │
   │   Cluster: rabbitmq1, rabbitmq2, rabbitmq3                      │
   │                                                                 │
   │   Queue "pedidos" (quorum):                                     │
   │   ┌─────────┐     ┌─────────┐     ┌─────────┐                  │
   │   │ node1   │     │ node2   │     │ node3   │                  │
   │   │ LEADER  │◄───►│follower │◄───►│follower │                  │
   │   │ [M1,M2] │     │ [M1,M2] │     │ [M1,M2] │                  │
   │   └─────────┘     └─────────┘     └─────────┘                  │
   │                                                                 │
   │   Quórum = ⌈3/2⌉ + 1 = 2 nós confirmam → mensagem aceita       │
   │                                                                 │
   │   Se node1 falhar:                                              │
   │   node2 ou node3 eleito como novo LEADER automaticamente        │
   └─────────────────────────────────────────────────────────────────┘
```

```java
// Declarar Quorum Queue
Map<String, Object> args = new HashMap<>();
args.put("x-queue-type", "quorum");
channel.queueDeclare("pedidos", true, false, false, args);
```

### Controlando o Número de Réplicas

```bash
# Definir que a fila "pedidos" deve ter réplicas em 3 nós específicos
rabbitmqctl set_policy QueueReplicas "^pedidos$" \
  '{"quorum-initial-group-size": 3}' \
  --apply-to quorum_queues
```

---

## Balanceamento de Carga

Em um cluster, clients se conectam a qualquer nó. Para distribuir conexões:

```text
   ┌──────────────────────────────────────────────────────────────┐
   │          HAPROXY — BALANCEAMENTO DE CARGA                    │
   │                                                              │
   │  Clients                                                     │
   │  ┌──────┐                                                    │
   │  │App A │──► ┌─────────────────┐ ──► rabbitmq1:5672          │
   │  └──────┘    │    HAProxy      │                             │
   │  ┌──────┐    │  (round-robin)  │ ──► rabbitmq2:5672          │
   │  │App B │──► │                 │                             │
   │  └──────┘    │  Health check:  │ ──► rabbitmq3:5672          │
   │  ┌──────┐    │  TCP port 5672  │                             │
   │  │App C │──► └─────────────────┘                             │
   │  └──────┘                                                    │
   └──────────────────────────────────────────────────────────────┘
```

```
# haproxy.cfg — balanceamento AMQP
frontend rabbitmq_frontend
    bind *:5672
    mode tcp
    default_backend rabbitmq_backend

backend rabbitmq_backend
    mode tcp
    balance roundrobin
    option tcp-check
    server rabbitmq1 rabbitmq1:5672 check inter 5s
    server rabbitmq2 rabbitmq2:5672 check inter 5s
    server rabbitmq3 rabbitmq3:5672 check inter 5s
```

---

## Federation e Shovel

Para cenários distribuídos geograficamente ou integração entre clusters independentes, o RabbitMQ oferece dois mecanismos:

### Federation

O plugin **Federation** permite que exchanges ou filas de um cluster "espelhem" mensagens de outro cluster remotamente, sem exigir que os clusters sejam membros do mesmo cluster Erlang.

```text
   ┌──────────────────────────────────────────────────────────────┐
   │                    FEDERATION                                │
   │                                                              │
   │  Cluster A (São Paulo)       Cluster B (Nova York)           │
   │  ┌────────────────────┐      ┌────────────────────┐          │
   │  │ Exchange "eventos" │─────►│ Exchange "eventos" │          │
   │  │ (upstream)         │      │ (federated)        │          │
   │  └────────────────────┘      └────────────────────┘          │
   │                                       │                      │
   │                               Consumers NY                   │
   └──────────────────────────────────────────────────────────────┘
```

```bash
# Habilitar o plugin
rabbitmq-plugins enable rabbitmq_federation
rabbitmq-plugins enable rabbitmq_federation_management

# Definir o upstream
rabbitmqctl set_parameter federation-upstream sao-paulo \
  '{"uri": "amqp://admin:admin@sao-paulo-broker:5672", "ack-mode": "on-confirm"}'

# Aplicar policy de federation
rabbitmqctl set_policy federated-exchanges "^eventos$" \
  '{"federation-upstream": "sao-paulo"}' \
  --apply-to exchanges
```

### Shovel

O **Shovel** move mensagens entre filas ou exchanges, podendo ser entre clusters diferentes. É um mecanismo de cópia ativa — o shovel é um consumer-producer interno do broker.

```bash
# Habilitar o plugin
rabbitmq-plugins enable rabbitmq_shovel
rabbitmq-plugins enable rabbitmq_shovel_management

# Configurar shovel: de uma fila para outra (mesmo ou diferente cluster)
rabbitmqctl set_parameter shovel meu-shovel \
  '{
    "src-protocol": "amqp091",
    "src-uri": "amqp://localhost",
    "src-queue": "fila-origem",
    "dest-protocol": "amqp091",
    "dest-uri": "amqp://destino:5672",
    "dest-exchange": "events-ny",
    "dest-exchange-key": "migrated"
  }'
```

| | **Federation** | **Shovel** |
|-|---------------|-----------|
| **Direção** | Upstream → downstream (pull) | Origem → destino (push ativo) |
| **Topologia** | Exchange-to-exchange ou queue-to-exchange | Queue-to-queue ou queue-to-exchange |
| **Estado** | Stateless — segue o consumer | Stateful — aguarda ACK antes de excluir |
| **Uso típico** | WAN, multi-região, pub/sub distribuído | Migração, relay, recuperação de dados |

---

## Políticas de Cluster

```bash
# Verificar integridade do cluster
rabbitmq-diagnostics check_running
rabbitmq-diagnostics check_port_connectivity
rabbitmqctl cluster_status

# Remover um nó do cluster (nó offline)
rabbitmqctl forget_cluster_node rabbit@node3

# Resetar um nó para entrar em outro cluster
rabbitmqctl stop_app
rabbitmqctl reset
rabbitmqctl join_cluster rabbit@node1
rabbitmqctl start_app
```

---

## Resumo

| Conceito | Detalhe |
|----------|---------|
| **Cluster** | Múltiplos nós Erlang com metadados compartilhados |
| **Erlang Cookie** | Segredo compartilhado para autenticação entre nós |
| **Disk Node** | Persiste metadados em disco — obrigatório ≥ 1 por cluster |
| **Quorum Queue** | Replicação via Raft — recomendada para produção |
| **HAProxy** | Balanceamento de conexões AMQP entre nós |
| **Federation** | Espelhamento de exchanges/filas entre clusters remotos |
| **Shovel** | Transferência ativa de mensagens entre queues/exchanges |

---

[← Capítulo anterior](08-prioridade-ordenamento.md) | [Próximo capítulo →](10-producao-kubernetes.md)
