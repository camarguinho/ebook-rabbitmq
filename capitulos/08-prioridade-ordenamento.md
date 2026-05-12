[← Capítulo anterior](07-ttl-expiracao.md) | [Próximo capítulo →](09-cluster.md)

---

# Capítulo 8 — Prioridade e Ordenamento

---

## Ordenamento FIFO Padrão

Por padrão, o RabbitMQ entrega mensagens em ordem **FIFO (First In, First Out)** — a primeira mensagem publicada é a primeira a ser entregue. Essa garantia é válida para:

- **Fila única** com **um único consumer**.
- **Quorum Queue** em modo **Single Active Consumer**.

A ordená garantia **não** é mantida quando:
- Múltiplos consumers consomem da mesma fila (distribuição round-robin).
- Mensagens são reenfileiradas via NACK com `requeue=true` (inseridas no topo, não no final).
- Diferentes routing keys chegam de producers concorrentes.

```text
   ┌─────────────────────────────────────────────────────────────┐
   │              FIFO — GARANTIA PADRÃO                          │
   │                                                              │
   │  Ordem de publicação:                                        │
   │  [M1] [M2] [M3] [M4] [M5]  (M1 chegou primeiro)            │
   │                                                              │
   │  Fila: ► [M1][M2][M3][M4][M5]                               │
   │                                                              │
   │  Consumer recebe: M1 → M2 → M3 → M4 → M5                    │
   │                                                              │
   │  ⚠ Atenção: NACK com requeue=true insere no TOPO da fila    │
   │  Fila após NACK de M3: ► [M3][M4][M5] (não no final!)       │
   └─────────────────────────────────────────────────────────────┘
```

---

## Priority Queues

O RabbitMQ suporta **filas com prioridade** por meio do argumento `x-max-priority`. Uma fila de prioridade mantém internamente múltiplas sub-filas (uma por nível) e sempre entrega mensagens de maior prioridade primeiro.

```java
// Declarar fila com suporte a 10 níveis de prioridade (0–9)
Map<String, Object> args = new HashMap<>();
args.put("x-max-priority", 10);

channel.queueDeclare("pedidos-prioritarios", true, false, false, args);
```

### Publicando com Prioridade

```java
// Mensagem com prioridade alta (9)
AMQP.BasicProperties propsAlta = new AMQP.BasicProperties.Builder()
    .priority(9)
    .contentType("application/json")
    .deliveryMode(2)
    .build();

// Mensagem com prioridade normal (1)
AMQP.BasicProperties propsNormal = new AMQP.BasicProperties.Builder()
    .priority(1)
    .contentType("application/json")
    .deliveryMode(2)
    .build();

channel.basicPublish("", "pedidos-prioritarios", propsAlta, payloadVip);
channel.basicPublish("", "pedidos-prioritarios", propsNormal, payloadNormal);
```

### Como o RabbitMQ Ordena com Prioridade

```text
   ┌──────────────────────────────────────────────────────────────┐
   │          PRIORITY QUEUE — ESTRUTURA INTERNA                   │
   │                                                              │
   │  x-max-priority = 5                                          │
   │                                                              │
   │  Prioridade 5: [M_vip1]  [M_vip2]                           │
   │  Prioridade 3: [M_prem1]                                     │
   │  Prioridade 1: [M_norm1] [M_norm2] [M_norm3]                 │
   │  Prioridade 0: [M_low1]  [M_low2]                            │
   │                                                              │
   │  Consumer recebe:                                            │
   │  M_vip1 → M_vip2 → M_prem1 → M_norm1 → M_norm2 → ...        │
   └──────────────────────────────────────────────────────────────┘
```

### Considerações sobre Priority Queues

| Aspecto | Detalhe |
|---------|---------|
| **Range recomendado** | 1–10 níveis (valores maiores consomem mais RAM) |
| **Compatibilidade** | Somente Classic Queues — Quorum Queues **não** suportam |
| **Prioridade padrão** | 0 quando não especificada |
| **Inversão de starvation** | Mensagens de baixa prioridade podem nunca ser entregues se há fluxo contínuo de alta prioridade |

---

## Single Active Consumer (SAC)

O **Single Active Consumer** garante que apenas **um consumer** processe mensagens de uma fila por vez. Outros consumers registrados ficam em standby e assumem automaticamente em caso de falha do ativo.

```java
Map<String, Object> args = new HashMap<>();
args.put("x-single-active-consumer", true);

channel.queueDeclare("ordered-processing", true, false, false, args);
```

```text
   ┌─────────────────────────────────────────────────────────────────┐
   │              SINGLE ACTIVE CONSUMER                              │
   │                                                                 │
   │  Queue "ordered-processing"                                     │
   │  [M1][M2][M3][M4][M5]                                          │
   │          │                                                      │
   │          │ ativo                                                │
   │          ▼                                                      │
   │   Consumer A ◄─── recebe mensagens em ordem                    │
   │                                                                 │
   │   Consumer B ─── standby (aguarda)                             │
   │   Consumer C ─── standby (aguarda)                             │
   │                                                                 │
   │  Se Consumer A desconectar:                                     │
   │  Consumer B se torna ativo automaticamente                      │
   └─────────────────────────────────────────────────────────────────┘
```

**Casos de uso:**
- Processamento sequencial de eventos que não pode ser paralelizado.
- Workflows onde a ordem de execução é crítica para consistência.
- Substituição de lock distribuído quando a serialização é necessária.

**Limitações:**
- Throughput limitado a um único consumer.
- Não é adequado para workloads com alta taxa de mensagens.

---

## Consistent Hash Exchange

O plugin `rabbitmq_consistent_hash_exchange` distribui mensagens entre múltiplas filas de forma **consistente e determinística** com base na routing key (ou em um header). Mensagens com a mesma routing key sempre vão para a mesma fila — garantindo ordenação por chave de negócio.

```bash
rabbitmq-plugins enable rabbitmq_consistent_hash_exchange
```

```java
// Declarar a Consistent Hash Exchange
channel.exchangeDeclare("hash-exchange", "x-consistent-hash", true);

// Vincular filas com pesos (número de buckets)
channel.queueDeclare("queue-1", true, false, false, null);
channel.queueDeclare("queue-2", true, false, false, null);
channel.queueDeclare("queue-3", true, false, false, null);

channel.queueBind("queue-1", "hash-exchange", "10"); // peso 10
channel.queueBind("queue-2", "hash-exchange", "10"); // peso 10
channel.queueBind("queue-3", "hash-exchange", "20"); // peso 20 (recebe mais)

// Publicar — mensagens com o mesmo ID de pedido sempre vão para a mesma fila
channel.basicPublish("hash-exchange", pedidoId, props, payload);
```

```text
   ┌──────────────────────────────────────────────────────────────┐
   │         CONSISTENT HASH EXCHANGE                             │
   │                                                              │
   │  Routing keys:                                               │
   │  "pedido-123" → hash(123) % 40 = bucket 15 → queue-1        │
   │  "pedido-456" → hash(456) % 40 = bucket 28 → queue-3        │
   │  "pedido-123" → hash(123) % 40 = bucket 15 → queue-1 (same) │
   │                                                              │
   │  Fila 1 (10 buckets): 0–9                                    │
   │  Fila 2 (10 buckets): 10–19                                  │
   │  Fila 3 (20 buckets): 20–39                                  │
   └──────────────────────────────────────────────────────────────┘
```

---

## Estratégias por Caso de Uso

| Requisito | Solução |
|-----------|---------|
| FIFO estrito para um cliente | Single Active Consumer + Quorum Queue |
| Prioridade de clientes VIP | Priority Queue (x-max-priority) |
| Ordenação por entidade (ex.: por pedido) | Consistent Hash Exchange |
| Ordenação global não é necessária | Múltiplos consumers, round-robin padrão |
| Balanceamento desigual de carga | Consistent Hash com pesos diferentes |

---

## Resumo

| Mecanismo | Garantia | Custo |
|-----------|---------|-------|
| **FIFO padrão** | Ordem de chegada por fila | Nenhum custo adicional |
| **Priority Queue** | Prioridade sobre FIFO | RAM adicional por nível |
| **Single Active Consumer** | Ordenação serializada | Throughput limitado |
| **Consistent Hash Exchange** | Ordenação por chave | Plugin externo |

---

[← Capítulo anterior](07-ttl-expiracao.md) | [Próximo capítulo →](09-cluster.md)
