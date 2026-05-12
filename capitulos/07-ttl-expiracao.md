[← Capítulo anterior](06-dead-letter-exchange.md) | [Próximo capítulo →](08-prioridade-ordenamento.md)

---

# Capítulo 7 — TTL e Expiração

---

## O que é TTL no RabbitMQ

**TTL (Time-To-Live)** é o tempo máximo que uma mensagem pode permanecer em uma fila antes de ser considerada "expirada". Mensagens expiradas são **descartadas** ou encaminhadas para uma **Dead Letter Exchange (DLX)** — tornando o TTL uma ferramenta poderosa para retries com backoff e limpeza automática de filas.

O RabbitMQ permite configurar TTL em dois níveis:

| Nível | Configuração | Abrangência |
|-------|-------------|------------|
| **Por fila** | `x-message-ttl` (argumento da fila) | Todas as mensagens da fila |
| **Por mensagem** | `expiration` (propriedade da mensagem) | Mensagem individual |

---

## TTL por Fila (x-message-ttl)

O argumento `x-message-ttl` define o TTL em milissegundos aplicado a **todas** as mensagens que entram na fila.

```java
Map<String, Object> args = new HashMap<>();
args.put("x-message-ttl", 60_000L); // 60 segundos

channel.queueDeclare("pedidos", true, false, false, args);
```

```text
   ┌───────────────────────────────────────────────────────────────┐
   │              TTL POR FILA                                     │
   │                                                               │
   │  t=0s                                                         │
   │  Queue "pedidos": [m1: t=0] [m2: t=5] [m3: t=10]            │
   │                                                               │
   │  x-message-ttl = 30.000ms (30 segundos)                      │
   │                                                               │
   │  t=35s                                                        │
   │  Queue "pedidos": [m2: t=5] [m3: t=10]   ← m1 expirou        │
   │                          ↓                                    │
   │                   [DLX se configurada]                        │
   └───────────────────────────────────────────────────────────────┘
```

**Comportamento:** O RabbitMQ verifica o TTL apenas quando a mensagem **está no topo da fila** (prestes a ser entregue). Mensagens no meio da fila só expiram quando chegam ao topo. Isso significa que com `x-message-ttl`, as mensagens expiram em ordem — garantindo a semântica de fila.

---

## TTL por Mensagem (expiration)

A propriedade `expiration` define o TTL para uma mensagem específica, em milissegundos como string.

```java
AMQP.BasicProperties props = new AMQP.BasicProperties.Builder()
    .contentType("application/json")
    .deliveryMode(2)
    .expiration("30000") // 30 segundos (string!)
    .messageId(UUID.randomUUID().toString())
    .build();

channel.basicPublish("eventos", "pedido.criado", props, payload);
```

**Comportamento diferente do TTL por fila:** Com TTL por mensagem, o RabbitMQ pode remover mensagens expiradas de qualquer posição na fila — o que pode afetar a ordenação se diferentes mensagens tiverem TTLs diferentes.

### Qual TTL é aplicado?

Quando ambos estão configurados, o **menor** valor é aplicado:

| `x-message-ttl` da fila | `expiration` da mensagem | TTL efetivo |
|------------------------|------------------------|------------|
| 60.000 ms | 30.000 ms | **30.000 ms** |
| 30.000 ms | 60.000 ms | **30.000 ms** |
| 60.000 ms | não definido | **60.000 ms** |
| não definido | 30.000 ms | **30.000 ms** |

---

## Expiração de Filas (x-expires)

O argumento `x-expires` deleta a **fila inteira** (com todas as suas mensagens e bindings) após o período especificado de inatividade — sem consumers e sem mensagens sendo publicadas.

```java
Map<String, Object> args = new HashMap<>();
args.put("x-expires", 1_800_000L); // 30 minutos de inatividade

channel.queueDeclare("sessao-temp", false, false, false, args);
```

Diferenças:

| Argumento | O que expira | Condição |
|-----------|-------------|---------|
| `x-message-ttl` | Mensagens dentro da fila | Tempo desde publicação |
| `x-expires` | A fila em si | Inatividade (sem consumers, sem mensagens) |

---

## Padrão de Delay com TTL + DLX

O padrão mais comum de TTL é a **Delayed Queue** — uma fila onde as mensagens ficam esperando por um período e depois são encaminhadas automaticamente para outra exchange via DLX:

```text
   ┌──────────────────────────────────────────────────────────────────┐
   │           DELAYED QUEUE — TTL + DLX                              │
   │                                                                  │
   │  Producer                                                        │
   │  ┌──────────┐                                                    │
   │  │  App A   │──► Exchange "principal" ──► Queue "pedidos"        │
   │  └──────────┘                                                    │
   │                                                                  │
   │  Consumer falha:                                                 │
   │  Queue "pedidos" ──NACK──► DLX "retry-exchange"                 │
   │                                           │                      │
   │                                           ▼                      │
   │                          Queue "pedidos.retry.5s"               │
   │                          ┌─────────────────────────────────┐    │
   │                          │ x-message-ttl: 5.000            │    │
   │                          │ x-dead-letter-exchange:         │    │
   │                          │   "principal"                   │    │
   │                          │ (sem consumers)                 │    │
   │                          └──────────────────┬──────────────┘    │
   │                                             │ após 5 segundos   │
   │                                             ▼                   │
   │                          Queue "pedidos" ◄──┘                   │
   │                          (nova tentativa de processamento)       │
   └──────────────────────────────────────────────────────────────────┘
```

### Implementação com Múltiplos Níveis de Retry

```java
// Filas de delay com TTLs progressivos (backoff exponencial)
long[] delays = {5_000L, 15_000L, 60_000L}; // 5s, 15s, 1min

channel.exchangeDeclare("principal", BuiltinExchangeType.DIRECT, true);
channel.exchangeDeclare("retry-exchange", BuiltinExchangeType.DIRECT, true);
channel.exchangeDeclare("dlx-final", BuiltinExchangeType.DIRECT, true);

// Fila final de mensagens não processadas
channel.queueDeclare("pedidos.dlq", true, false, false, null);
channel.queueBind("pedidos.dlq", "dlx-final", "pedidos");

// Criar filas de retry para cada nível
for (int i = 0; i < delays.length; i++) {
    Map<String, Object> retryArgs = new HashMap<>();
    retryArgs.put("x-message-ttl", delays[i]);
    retryArgs.put("x-dead-letter-exchange", "principal");
    retryArgs.put("x-dead-letter-routing-key", "pedidos");

    String retryQueue = "pedidos.retry." + (i + 1);
    channel.queueDeclare(retryQueue, true, false, false, retryArgs);
    channel.queueBind(retryQueue, "retry-exchange", "retry." + (i + 1));
}

// Fila principal
Map<String, Object> mainArgs = new HashMap<>();
mainArgs.put("x-dead-letter-exchange", "retry-exchange");
mainArgs.put("x-dead-letter-routing-key", "retry.1");
channel.queueDeclare("pedidos", true, false, false, mainArgs);
channel.queueBind("pedidos", "principal", "pedidos");
```

```java
// Consumer com controle de nível de retry
channel.basicConsume("pedidos", false, (consumerTag, delivery) -> {
    int retryLevel = getRetryLevel(delivery.getProperties().getHeaders());

    try {
        processarPedido(delivery.getBody());
        channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
    } catch (Exception e) {
        int nextLevel = retryLevel + 1;

        if (nextLevel > 3) {
            // Esgotou retries → DLQ final
            channel.basicPublish("dlx-final", "pedidos", null, delivery.getBody());
            channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
        } else {
            // Incrementar nível e NACK → vai para retry do próximo nível
            Map<String, Object> headers = new HashMap<>();
            headers.put("x-retry-level", nextLevel);
            AMQP.BasicProperties props = new AMQP.BasicProperties.Builder()
                .headers(headers)
                // redireciona para a fila de delay do próximo nível
                .build();
            // Muda a routing key via republish
            channel.basicPublish("retry-exchange", "retry." + nextLevel, props, delivery.getBody());
            channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
        }
    }
}, consumerTag -> {});
```

---

## Plugin Delayed Message Exchange

O plugin `rabbitmq_delayed_message_exchange` oferece delays mais flexíveis por mensagem sem precisar de múltiplas filas:

```bash
# Habilitar o plugin (requer download manual ou imagem com plugin)
rabbitmq-plugins enable rabbitmq_delayed_message_exchange
```

```java
// Declarar exchange com delay suportado
Map<String, Object> exchangeArgs = new HashMap<>();
exchangeArgs.put("x-delayed-type", "direct");
channel.exchangeDeclare("delayed-exchange", "x-delayed-message", true, false, exchangeArgs);

// Publicar com delay em milissegundos
Map<String, Object> headers = new HashMap<>();
headers.put("x-delay", 10_000); // 10 segundos

AMQP.BasicProperties props = new AMQP.BasicProperties.Builder()
    .headers(headers)
    .build();

channel.basicPublish("delayed-exchange", "pedidos", props, payload);
```

> **Atenção:** O plugin de delay usa disco para armazenar mensagens enquanto aguardam o delay, o que pode impactar o throughput em volumes altos. Para cargas de produção, prefira o padrão TTL + DLX que usa memória/disco nativo do broker.

---

## Configuração via Policy

TTL e expiração também podem ser configurados via policies sem precisar redeclarar filas:

```bash
# Aplicar TTL de 1 hora a todas as filas com prefixo "cache."
rabbitmqctl set_policy CacheTTL "^cache\." \
  '{"message-ttl": 3600000}' \
  --apply-to queues

# Aplicar x-expires de 1 dia a filas temporárias
rabbitmqctl set_policy TempQueues "^temp\." \
  '{"expires": 86400000}' \
  --apply-to queues
```

A policy tem **menor precedência** que os argumentos declarados na fila — a configuração mais específica (argumento) vence.

---

## Boas Práticas

| Prática | Motivo |
|---------|--------|
| **Sempre configure DLX junto com TTL** | Mensagens expiradas sem DLX são silenciosamente descartadas |
| **Use TTL por fila em vez de por mensagem para consistência** | Garantia de ordenação FIFO |
| **Monitore filas de retry** | Crescimento indica falha sistêmica |
| **Use backoff exponencial, não fixo** | Reduz pressão no sistema durante falhas em cascata |
| **Defina x-expires em filas temporárias** | Evita acúmulo de filas abandonadas no broker |
| **Documente o esquema de retry** | Equipes precisam saber quantos níveis existem e os TTLs |

---

## Resumo

| Configuração | Efeito | Uso típico |
|-------------|--------|-----------|
| `x-message-ttl` (fila) | Expira todas as mensagens após N ms | Filas de delay, limpeza automática |
| `expiration` (mensagem) | Expira mensagem individual após N ms | Mensagens com urgência variável |
| `x-expires` (fila) | Deleta a fila após inatividade | Filas temporárias, sessões |
| DLX + TTL | Retry automático com delay | Retry com backoff sem código complexo |
| Plugin de delay | Delay por mensagem via header | Agendamento simples sem múltiplas filas |

---

[← Capítulo anterior](06-dead-letter-exchange.md) | [Próximo capítulo →](08-prioridade-ordenamento.md)
