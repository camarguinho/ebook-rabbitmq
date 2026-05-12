[← Capítulo anterior](04-filas.md) | [Próximo capítulo →](06-dead-letter-exchange.md)

---

# Capítulo 5 — Confirmação de Mensagens

---

## Por que a Confirmação é Crítica

A confirmação de mensagens (*acknowledgement*) é o mecanismo central de confiabilidade do RabbitMQ. Sem confirmação adequada, existem dois riscos opostos:

- **Perda de mensagem:** O consumer falha após receber a mensagem mas antes de processá-la — sem NACK, a mensagem se perde.
- **Duplicação:** O producer reenvia mensagens sem saber se o broker as recebeu — sem Publisher Confirms, há incerteza sobre entrega.

O RabbitMQ oferece confirmação em **dois sentidos**:

```text
   ┌──────────────────────────────────────────────────────────────┐
   │              CONFIRMAÇÕES EM DOIS SENTIDOS                   │
   │                                                              │
   │  Producer                    Broker          Consumer        │
   │  ┌──────────┐                 ┌───┐          ┌──────────┐   │
   │  │          │  basicPublish   │   │  push    │          │   │
   │  │          │ ───────────────►│   │─────────►│          │   │
   │  │          │                 │   │          │ processa │   │
   │  │          │◄─── confirm ────│   │◄─── ack ─│          │   │
   │  │          │  (Publisher     │   │          │          │   │
   │  │          │   Confirm)      │   │          │          │   │
   │  └──────────┘                 └───┘          └──────────┘   │
   │                                                              │
   │  ① Publisher Confirms: broker confirma ao producer           │
   │  ② Consumer ACK: consumer confirma ao broker                 │
   └──────────────────────────────────────────────────────────────┘
```

---

## Consumer Acknowledgements

### ACK (basicAck)

Confirma que a mensagem foi processada com sucesso. O broker remove a mensagem da fila.

```java
channel.basicConsume("pedidos", false, (consumerTag, delivery) -> {
    try {
        String body = new String(delivery.getBody(), StandardCharsets.UTF_8);
        processarPedido(body);

        // Confirma uma mensagem (multiple=false)
        channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);

    } catch (Exception e) {
        // Rejeita e recoloca na fila (requeue=true)
        channel.basicNack(delivery.getEnvelope().getDeliveryTag(), false, true);
    }
}, consumerTag -> {});
```

### NACK (basicNack) e Reject (basicReject)

| Método | Descrição |
|--------|-----------|
| `basicNack(tag, multiple, requeue)` | Rejeita uma ou múltiplas mensagens |
| `basicReject(tag, requeue)` | Rejeita uma mensagem |

**`requeue = true`:** A mensagem retorna ao **topo** da fila (não ao final!) — pode causar loop infinito se o erro for permanente. Use DLX para evitar isso (ver Capítulo 6).

**`requeue = false`:** A mensagem é descartada ou encaminhada para a DLX (se configurada).

```java
// NACK sem requeue → vai para DLX
channel.basicNack(delivery.getEnvelope().getDeliveryTag(), false, false);

// Reject com requeue
channel.basicReject(delivery.getEnvelope().getDeliveryTag(), true);
```

### Multiple Flag

O parâmetro `multiple` no `basicAck` e `basicNack` permite confirmar ou rejeitar **todas as mensagens não confirmadas até aquele deliveryTag**:

```java
// ACK em lote: confirma todas as mensagens com tag <= deliveryTag
channel.basicAck(delivery.getEnvelope().getDeliveryTag(), true);
```

Útil para aumentar throughput do consumer em vez de confirmar uma por uma.

---

## Prefetch e QoS

O **prefetch count** (Quality of Service) controla quantas mensagens *unacked* o broker entrega para um consumer de uma vez. Sem prefetch, o broker enviaria todas as mensagens disponíveis, sobrecarregando consumers lentos.

```java
// Limitar a 10 mensagens não confirmadas por consumer
channel.basicQos(10);
```

```text
   ┌───────────────────────────────────────────────────────────────┐
   │             basicQos e Distribuição de Carga                  │
   │                                                               │
   │   Queue "pedidos": [m1][m2][m3][m4][m5][m6][m7][m8][m9][m10]│
   │                                                               │
   │   Consumer A (basicQos=3)     Consumer B (basicQos=3)         │
   │   ┌──────────────────────┐    ┌──────────────────────┐        │
   │   │ m1 m2 m3 (unacked)   │    │ m4 m5 m6 (unacked)   │        │
   │   │                      │    │                      │        │
   │   │ Aguardando ACKs para │    │ m7 m8 m9 liberados   │        │
   │   │ receber mais         │    │ após ACK             │        │
   │   └──────────────────────┘    └──────────────────────┘        │
   └───────────────────────────────────────────────────────────────┘
```

**Dicas de prefetch:**
- `basicQos(1)`: Round-robin perfeito — cada worker recebe uma mensagem por vez. Menor throughput.
- `basicQos(10–100)`: Balanceamento entre throughput e distribuição justa.
- `basicQos(0)`: Sem limite — nunca use em produção sem análise cuidadosa.

---

## Auto Acknowledgement

O modo **autoAck = true** faz com que o broker considere a mensagem entregue imediatamente ao enviá-la para o consumer, sem esperar confirmação explícita.

```java
// autoAck: true — CUIDADO!
channel.basicConsume("pedidos", true, callback, cancelCallback);
```

| | Auto ACK | Manual ACK |
|-|----------|-----------|
| **Throughput** | Maior | Menor (~10–20%) |
| **Garantia** | Nenhuma — falha = perda | At-least-once |
| **Uso recomendado** | Streams ou dados descartáveis | Produção |

> **Regra:** Nunca use `autoAck = true` em produção quando a perda de mensagens é inaceitável.

---

## Publisher Confirms

Os **Publisher Confirms** garantem que o broker recebeu e processou a mensagem antes que o producer considere a publicação bem-sucedida.

### Modo Síncrono (simples mas bloqueante)

```java
// Habilitar confirma no canal
channel.confirmSelect();

// Publicar e aguardar confirmação sincrona (bloqueante)
channel.basicPublish("eventos", "pedido.criado", props, payload);

if (channel.waitForConfirms(5000)) {
    System.out.println("Mensagem confirmada pelo broker");
} else {
    System.err.println("Broker não confirmou em 5 segundos");
}
```

### Modo Assíncrono com ConfirmListener

```java
channel.confirmSelect();

channel.addConfirmListener(
    (deliveryTag, multiple) -> {
        // ACK: mensagem confirmada
        outstandingConfirms.remove(deliveryTag);
    },
    (deliveryTag, multiple) -> {
        // NACK: mensagem não foi aceita
        log.error("NACK para deliveryTag: {}", deliveryTag);
        // reenviar ou registrar para retry
    }
);

// Manter mapa de mensagens em voo
ConcurrentNavigableMap<Long, String> outstandingConfirms = new ConcurrentSkipListMap<>();

long nextSeqNo = channel.getNextPublishSeqNo();
outstandingConfirms.put(nextSeqNo, mensagem);
channel.basicPublish("eventos", "pedido.criado", props, mensagem.getBytes());
```

### Publicação em Lote com Confirms

```java
channel.confirmSelect();

int batchSize = 100;
int msgCount = 0;

for (String mensagem : mensagens) {
    channel.basicPublish("eventos", "pedido.criado", props, mensagem.getBytes());
    if (++msgCount % batchSize == 0) {
        channel.waitForConfirmsOrDie(5000); // lança exceção se NACK
    }
}
channel.waitForConfirmsOrDie(5000); // confirmar restantes
```

---

## Idempotência e Reentrega

O RabbitMQ garante semântica **at-least-once**: uma mensagem pode ser entregue mais de uma vez em casos de falha (consumer caiu antes do ACK, reconexão etc.). A flag `redelivered` na mensagem indica se é uma retentativa:

```java
channel.basicConsume("pedidos", false, (consumerTag, delivery) -> {
    boolean redelivered = delivery.getEnvelope().isRedeliver();
    String messageId = delivery.getProperties().getMessageId();

    if (redelivered) {
        // Verificar idempotência antes de processar novamente
        if (jaFoiProcessado(messageId)) {
            channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
            return;
        }
    }

    processarPedido(delivery.getBody());
    marcarComoProcessado(messageId);
    channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
}, consumerTag -> {});
```

### Estratégias de Idempotência

| Estratégia | Implementação |
|------------|--------------|
| **message-id único** | Gerar UUID no producer; consumer verifica no banco/Redis |
| **Idempotent write** | Operações de banco que tolerem duplicatas (INSERT OR IGNORE, UPSERT) |
| **Estado de processamento** | Tabela de controle com message-id + status |
| **Hash do payload** | Hash SHA256 do corpo como chave de deduplicação |

---

## Tratamento de Mensagens Envenenadas (Poison Messages)

Uma mensagem que causa falha repetida em todos os consumers pode travar a fila indefinidamente. Para evitar isso:

### Quorum Queue — x-delivery-limit

```java
Map<String, Object> args = new HashMap<>();
args.put("x-queue-type", "quorum");
args.put("x-delivery-limit", 3);              // máximo 3 tentativas
args.put("x-dead-letter-exchange", "dlx");    // após 3 tentativas, vai para DLX
channel.queueDeclare("pedidos", true, false, false, args);
```

### Classic Queue — Controle Manual

```java
channel.basicConsume("pedidos", false, (consumerTag, delivery) -> {
    int retryCount = Optional.ofNullable(delivery.getProperties().getHeaders())
        .map(h -> (Integer) h.get("x-retry-count"))
        .orElse(0);

    try {
        processarPedido(delivery.getBody());
        channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
    } catch (Exception e) {
        if (retryCount >= 3) {
            // Enviar para DLQ
            channel.basicNack(delivery.getEnvelope().getDeliveryTag(), false, false);
        } else {
            // Republicar com contador incrementado
            Map<String, Object> headers = new HashMap<>();
            headers.put("x-retry-count", retryCount + 1);
            AMQP.BasicProperties retryProps = new AMQP.BasicProperties.Builder()
                .headers(headers).build();
            channel.basicPublish("", "pedidos", retryProps, delivery.getBody());
            channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
        }
    }
}, consumerTag -> {});
```

---

## Resumo

| Mecanismo | Direção | Garantia |
|-----------|---------|---------|
| **basicAck** | Consumer → Broker | Mensagem processada com sucesso |
| **basicNack / basicReject** | Consumer → Broker | Processamento falhou |
| **Publisher Confirms** | Broker → Producer | Mensagem aceita pelo broker |
| **basicQos** | Consumer → Broker | Limita mensagens em voo |
| **autoAck** | — | Sem garantia — broker descarta após entrega |

| Cenário | Ação Correta |
|---------|-------------|
| Processamento bem-sucedido | `basicAck` |
| Erro temporário (ex.: banco fora) | `basicNack(requeue=true)` com backoff |
| Erro permanente (ex.: payload inválido) | `basicNack(requeue=false)` → DLX |
| Mensagem envenenada | `x-delivery-limit` (Quorum) ou controle manual |

---

[← Capítulo anterior](04-filas.md) | [Próximo capítulo →](06-dead-letter-exchange.md)
