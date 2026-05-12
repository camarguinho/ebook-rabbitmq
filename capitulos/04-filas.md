[← Capítulo anterior](03-tipos-de-exchanges.md) | [Próximo capítulo →](05-confirmacao-mensagens.md)

---

# Capítulo 4 — Filas

---

## O que é uma Fila no RabbitMQ

A **fila** é o componente que armazena mensagens até que um consumer as processe. Ela é o ponto de acoplamento entre producers e consumers — o producer envia para uma exchange, que roteia para a fila; o consumer assina a fila e recebe mensagens via push.

Uma fila possui:
- **Nome:** único dentro do vhost.
- **Propriedades:** `durable`, `exclusive`, `auto-delete`.
- **Argumentos opcionais:** TTL, DLX, max-length, prioridade, lazy mode etc.
- **Estado interno:** mensagens prontas (*ready*), mensagens não confirmadas (*unacked*), consumers ativos.

```text
   ┌─────────────────────────────────────────────────────────────┐
   │                  ANATOMIA DE UMA FILA                        │
   │                                                              │
   │                    ┌─────────────────────────────────────┐  │
   │  Exchange          │           Queue "pedidos"            │  │
   │  ┌──────────┐      │                                     │  │
   │  │ eventos  │ ───► │ [msg1] [msg2] [msg3] [msg4] [msg5] │  │
   │  └──────────┘      │  ready  unacked  ready  ready ready │  │
   │                    └──────────────────┬──────────────────┘  │
   │                                       │ push                │
   │                              ┌────────┴────────┐            │
   │                              │ Consumer A      │            │
   │                              │ basicQos(10)    │            │
   │                              └─────────────────┘            │
   └─────────────────────────────────────────────────────────────┘
```

---

## Propriedades de Declaração

### Durable

Uma fila **durable** sobrevive ao reinício do broker. O RabbitMQ a reconstrói a partir do log de disco (mnesia) na inicialização.

```java
// Durable: true — fila sobrevive ao reinício
channel.queueDeclare("pedidos", true, false, false, null);
```

> **Atenção:** `durable: true` na fila garante que a *definição* da fila persiste. Para que as *mensagens* também sejam persistidas, o `delivery-mode` deve ser `2` (persistente).

### Exclusive

Uma fila **exclusive** pertence à conexão que a declarou e é **deletada automaticamente** quando essa conexão é fechada. Útil para filas de resposta em padrões RPC.

```java
// Exclusive: true — deletada ao fechar a conexão
channel.queueDeclare("reply-to-" + UUID.randomUUID(), false, true, false, null);
```

### Auto-Delete

Uma fila **auto-delete** é deletada quando o último consumer cancela sua assinatura.

```java
// Auto-delete: true — removida quando o último consumer sair
channel.queueDeclare("temp-worker", false, false, true, null);
```

### Combinações Comuns

| Cenário | durable | exclusive | auto-delete |
|---------|---------|-----------|-------------|
| Fila de produção | ✅ | ❌ | ❌ |
| Fila de reply (RPC) | ❌ | ✅ | ❌ |
| Fila temporária de fan-out subscriber | ❌ | ❌ | ✅ |
| Fila anônima gerada pelo broker | ❌ | ✅ | ✅ |

---

## Tipos de Fila

### Classic Queue

O tipo padrão e mais antigo. Armazena mensagens em memória com opcional *lazy mode* (disco). Não oferece replicação automática em clusters — use mirror policies (deprecated no 3.x) ou prefira Quorum Queues em produção.

```java
Map<String, Object> args = new HashMap<>();
channel.queueDeclare("classic-queue", true, false, false, args);
```

### Quorum Queue

Introduzida no RabbitMQ 3.8, a **Quorum Queue** utiliza o algoritmo de consenso **Raft** para garantir durabilidade e disponibilidade em clusters. Um quórum de nós deve confirmar cada mensagem antes de ela ser considerada aceita.

```text
   ┌──────────────────────────────────────────────────────────────┐
   │              QUORUM QUEUE — REPLICAÇÃO RAFT                  │
   │                                                              │
   │   Node 1 (leader)   Node 2 (follower)   Node 3 (follower)   │
   │   ┌─────────────┐   ┌─────────────┐     ┌─────────────┐     │
   │   │ Queue       │   │ Queue       │     │ Queue       │     │
   │   │ replica     │◄══│ replica     │◄════│ replica     │     │
   │   │ (primary)   │   │             │     │             │     │
   │   └──────┬──────┘   └─────────────┘     └─────────────┘     │
   │          │                                                   │
   │          │ Quórum (2 de 3) confirmam → mensagem aceita       │
   │          └────────────────────────────────────────────────►  │
   └──────────────────────────────────────────────────────────────┘
```

```java
Map<String, Object> args = new HashMap<>();
args.put("x-queue-type", "quorum");
channel.queueDeclare("pedidos-quorum", true, false, false, args);
```

**Características da Quorum Queue:**

| Característica | Quorum Queue | Classic Queue |
|----------------|-------------|--------------|
| Replicação | Automática via Raft | Manual (policies, deprecated) |
| Durabilidade | Sempre `durable: true` | Opcional |
| Exclusive | ❌ | ✅ |
| Priority | ❌ | ✅ |
| Poison message handling | Nativo (`x-delivery-limit`) | Manual |
| Recomendado para produção | ✅ | Apenas legado |

### Stream Queue

Introduzida no RabbitMQ 3.9, a **Stream Queue** implementa um log de eventos persistente e imutável — similar ao Apache Kafka. Permite que múltiplos consumers leiam o mesmo stream a partir de diferentes offsets.

```java
Map<String, Object> args = new HashMap<>();
args.put("x-queue-type", "stream");
args.put("x-max-length-bytes", 10_000_000_000L); // 10 GB
channel.queueDeclare("eventos-stream", true, false, false, args);
```

```java
// Consumer com offset (via plugin STREAM)
Map<String, Object> consumeArgs = new HashMap<>();
consumeArgs.put("x-stream-offset", "first"); // ou "last", timestamp, offset numérico
channel.basicConsume("eventos-stream", false, consumeArgs, callback, cancelCallback);
```

---

## Argumentos Opcionais (x-arguments)

Os argumentos são passados no momento da declaração da fila e controlam comportamentos avançados.

| Argumento | Tipo | Comportamento |
|-----------|------|--------------|
| `x-message-ttl` | Long (ms) | TTL padrão de todas as mensagens da fila |
| `x-expires` | Long (ms) | Deleta a fila após inatividade |
| `x-max-length` | Long | Máximo de mensagens na fila — overflow descarta ou encaminha para DLX |
| `x-max-length-bytes` | Long | Tamanho máximo em bytes |
| `x-overflow` | String | `drop-head` (padrão) ou `reject-publish` quando a fila atinge `x-max-length` |
| `x-dead-letter-exchange` | String | Exchange para mensagens rejeitadas/expiradas |
| `x-dead-letter-routing-key` | String | Routing key alternativa para mensagens mortas |
| `x-max-priority` | Int (1–255) | Habilita priority queue |
| `x-queue-type` | String | `classic`, `quorum` ou `stream` |
| `x-delivery-limit` | Int | Quorum Queue: limite de reentregas antes de dead-lettering |
| `x-single-active-consumer` | Bool | Apenas um consumer ativo por vez |

### Exemplo: Fila com TTL, DLX e Limite

```java
Map<String, Object> args = new HashMap<>();
args.put("x-message-ttl", 30_000L);             // 30 segundos
args.put("x-dead-letter-exchange", "dlx");       // DLX
args.put("x-dead-letter-routing-key", "failed"); // routing key para DLX
args.put("x-max-length", 10_000L);               // máximo 10.000 mensagens
args.put("x-overflow", "reject-publish");         // rejeita quando cheio

channel.queueDeclare("pedidos", true, false, false, args);
```

---

## Lazy Queues

O modo **lazy** faz com que a fila armazene mensagens **diretamente no disco** em vez de mantê-las em memória. Isso reduz o consumo de RAM em filas com grande acúmulo de mensagens, ao custo de maior latência de I/O.

```java
// Configurar via argumento
Map<String, Object> args = new HashMap<>();
args.put("x-queue-mode", "lazy");
channel.queueDeclare("heavy-queue", true, false, false, args);
```

```bash
# Ou via policy no cluster
rabbitmqctl set_policy Lazy "^lazy\." \
  '{"queue-mode":"lazy"}' --apply-to queues
```

> **Nota:** No RabbitMQ 3.12+, o comportamento de lazy é o padrão para Classic Queues. O argumento `x-queue-mode` pode ser deprecated em versões futuras.

---

## Single Active Consumer

O `x-single-active-consumer` garante que apenas **um consumer** processe mensagens da fila por vez. Outros consumers ficam aguardando e assumem automaticamente se o ativo falhar.

```java
Map<String, Object> args = new HashMap<>();
args.put("x-single-active-consumer", true);
channel.queueDeclare("ordered-queue", true, false, false, args);
```

Útil quando a ordenação de processamento é crítica e múltiplos consumers concorrentes causariam problemas.

---

## Políticas (Policies)

Além dos argumentos declarados, o RabbitMQ suporta **policies** — regras aplicadas dinamicamente a filas ou exchanges que correspondam a um padrão de nome, sem precisar redeclarar.

```bash
# Aplicar TTL de 1 hora a todas as filas com prefixo "cache."
rabbitmqctl set_policy CacheTTL "^cache\." \
  '{"message-ttl": 3600000}' \
  --apply-to queues \
  --priority 10
```

```bash
# Listar políticas
rabbitmqctl list_policies

# Remover uma política
rabbitmqctl clear_policy CacheTTL
```

**Vantagem das policies:** Podem ser aplicadas e removidas sem reiniciar ou redeclarar filas.

---

## Gerenciamento via Management UI

O RabbitMQ Management UI (`:15672`) oferece uma visão completa das filas:

```text
   ┌──────────────────────────────────────────────────────────────┐
   │           Management UI — Aba Queues                         │
   │                                                              │
   │  Name          Ready  Unacked  Total  Consumers  Rate        │
   │  ─────────     ─────  ───────  ─────  ─────────  ──────      │
   │  pedidos         423       12    435          3  145/s        │
   │  cancelados        0        0      0          1    0/s        │
   │  dlx.failed       87        0     87          0    0/s        │
   └──────────────────────────────────────────────────────────────┘
```

```bash
# Via CLI: listar filas
rabbitmqctl list_queues name messages consumers

# Purgar uma fila (remover todas as mensagens)
rabbitmqctl purge_queue pedidos

# Deletar uma fila
rabbitmqctl delete_queue nome-da-fila
```

---

## Resumo

| Tipo de Fila | Quando Usar |
|-------------|-------------|
| **Classic** | Compatibilidade, prototipagem, filas temporárias |
| **Quorum** | Produção em cluster — alta disponibilidade e durabilidade |
| **Stream** | Replay de eventos, múltiplos consumers com offset diferente |

| Argumento | Finalidade |
|-----------|-----------|
| `x-message-ttl` | Expirar mensagens automaticamente |
| `x-max-length` | Limitar o tamanho da fila |
| `x-dead-letter-exchange` | Encaminhar mensagens problemáticas |
| `x-single-active-consumer` | Garantir processamento ordenado |
| `x-queue-type` | Selecionar tipo: classic/quorum/stream |

---

[← Capítulo anterior](03-tipos-de-exchanges.md) | [Próximo capítulo →](05-confirmacao-mensagens.md)
