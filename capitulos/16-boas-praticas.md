[← Capítulo anterior](15-padroes-mensageria.md) | [Próximo capítulo →](17-estudos-de-caso.md)

---

# Capítulo 16 — Boas Práticas

---

## Projeto de Exchanges e Filas

```text
   ┌──────────────────────────────────────────────────────────────────┐
   │              TOPOLOGIA BEM PROJETADA                              │
   │                                                                  │
   │  Convenção de nomenclatura:                                      │
   │  • Exchange: domínio.tipo  (ex: pedidos.events)                  │
   │  • Fila:     serviço.domínio.ação (ex: payment-svc.pedidos)      │
   │  • DLQ:      fila.dlq  (ex: payment-svc.pedidos.dlq)            │
   │  • Routing:  domínio.entidade.ação (ex: pedidos.order.created)  │
   │                                                                  │
   │  ┌──────────────────┐     ┌──────────────────────────────────┐   │
   │  │ pedidos.events   │────►│ payment-svc.pedidos              │   │
   │  │ (Topic Exchange) │     │  ↓ DLX                           │   │
   │  │                  │     │ payment-svc.pedidos.dlq           │   │
   │  │                  │────►│ inventory-svc.pedidos            │   │
   │  │                  │     │  ↓ DLX                           │   │
   │  │                  │     │ inventory-svc.pedidos.dlq         │   │
   │  └──────────────────┘     └──────────────────────────────────┘   │
   └──────────────────────────────────────────────────────────────────┘
```

### Práticas de Nomenclatura

| Elemento | Padrão | Exemplo |
|----------|--------|---------|
| Exchange de domínio | `{domínio}.events` | `orders.events` |
| Exchange de retry | `{fila}.retry` | `payment.retry` |
| Exchange DLX | `dlx` (global) ou `{domínio}.dlx` | `orders.dlx` |
| Fila de consumer | `{serviço}.{domínio}` | `invoice-svc.orders` |
| Fila de retry | `{fila}.retry.{nivel}s` | `invoice-svc.orders.retry.5s` |
| DLQ | `{fila}.dlq` | `invoice-svc.orders.dlq` |

---

## Idempotência

Toda aplicação que consome mensagens deve ser **idempotente** — processar a mesma mensagem duas vezes não deve causar efeitos colaterais indesejados.

```java
@Service
@RequiredArgsConstructor
public class PedidoService {

    private final ProcessedMessageRepository processed;
    private final PedidoRepository pedidos;

    @Transactional
    public void processar(PedidoEvent evento, String messageId) {
        // Verificar idempotência
        if (processed.existsByMessageId(messageId)) {
            log.info("Mensagem {} já processada — ignorando", messageId);
            return;
        }

        // Processar
        Pedido pedido = PedidoMapper.toEntity(evento);
        pedidos.save(pedido);

        // Registrar processamento (na mesma transação)
        processed.save(new ProcessedMessage(messageId, Instant.now()));
    }
}
```

### Estratégias de Idempotência

| Estratégia | Implementação |
|-----------|--------------|
| **Banco de controle** | Tabela `processed_messages(message_id, processed_at)` |
| **Redis SET NX** | `SET message:{id} 1 NX EX 86400` — expiração automática |
| **Upsert** | `INSERT ... ON CONFLICT DO NOTHING` (PostgreSQL) |
| **Idempotent business logic** | Operações naturalmente idempotentes (atualizar saldo = último valor) |

---

## Retry Seguro

Nunca use `basicNack(requeue=true)` para erros permanentes — isso cria um loop infinito que consome recursos sem progresso.

```text
   ┌──────────────────────────────────────────────────────────────┐
   │              ÁRVORE DE DECISÃO PARA ERROS                    │
   │                                                              │
   │  Exceção capturada                                           │
   │         │                                                    │
   │   ┌─────▼─────────────────────────────┐                     │
   │   │ É um erro temporário?             │                     │
   │   │ (timeout, DB fora, serviço fora)  │                     │
   │   └─────┬──────────────────────┬──────┘                     │
   │         │ SIM                  │ NÃO                         │
   │         ▼                      ▼                             │
   │   NACK(requeue=true)     Abaixo do limite de retry?          │
   │   + backoff exponencial          │                           │
   │                          ┌──────┼──────┐                    │
   │                          │ SIM  │ NÃO  │                    │
   │                          ▼      ▼      │                    │
   │                      Retry   NACK(requeue=false)             │
   │                             → DLX → DLQ                     │
   └──────────────────────────────────────────────────────────────┘
```

---

## Gestão de Conexões

```java
// ✅ Correto: conexão compartilhada, canais separados por thread
Connection connection = factory.newConnection(
    Executors.newFixedThreadPool(10),  // thread pool para callbacks
    "minha-aplicacao"                  // nome da conexão (visível na UI)
);

// ✅ Correto: um canal por thread
ExecutorService workers = Executors.newFixedThreadPool(10);
for (int i = 0; i < 10; i++) {
    workers.submit(() -> {
        Channel ch = connection.createChannel();
        ch.basicQos(50);
        // ...
    });
}

// ❌ Errado: conexão por thread (muito caro)
// for (int i = 0; i < 100; i++) {
//     Connection conn = factory.newConnection(); // NÃO FAÇA ISSO
// }

// ❌ Errado: canal compartilhado entre threads (não é thread-safe)
// Channel sharedChannel = connection.createChannel();
// executor.submit(() -> sharedChannel.basicPublish(...)); // RACE CONDITION
```

---

## Configuração de Mensagens Persistentes

```java
// ✅ Use delivery-mode=2 para dados críticos
AMQP.BasicProperties props = new AMQP.BasicProperties.Builder()
    .deliveryMode(2)          // persistente — gravado no disco
    .contentType("application/json")
    .contentEncoding("UTF-8")
    .messageId(UUID.randomUUID().toString())  // sempre inclua um ID único
    .timestamp(new Date())
    .build();

// ✅ E declare a fila como durable
channel.queueDeclare("pedidos", true, false, false, null);

// ❌ Mensagem persistente em fila não-durable é inútil
// channel.queueDeclare("pedidos", false, ...); // sobreviverá ao envio, não ao restart
```

---

## Dead Letter em Toda Fila de Produção

```java
// ✅ Sempre configure DLX em filas de produção
Map<String, Object> args = new HashMap<>();
args.put("x-dead-letter-exchange", "dlx");
args.put("x-dead-letter-routing-key", "pedidos.failed");
args.put("x-message-ttl", 86_400_000L);  // 1 dia
args.put("x-max-length", 100_000L);       // limite de segurança

channel.queueDeclare("pedidos", true, false, false, args);

// ✅ Sempre monitore a DLQ
// Alertar se DLQ > threshold
```

---

## Versionamento de Mensagens

```java
// ✅ Inclua versão no schema da mensagem
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "schema_version")
public class PedidoEvent {
    private String schemaVersion = "v2";
    private String orderId;
    private String customerId;
    // campos de negócio...
}

// ✅ Consumer tolerante a versões
@RabbitListener(queues = "pedidos")
public void processar(@Payload JsonNode rawEvent) {
    String version = rawEvent.path("schema_version").asText("v1");

    switch (version) {
        case "v1" -> processarV1(rawEvent);
        case "v2" -> processarV2(rawEvent);
        default   -> log.warn("Versão desconhecida: {}", version);
    }
}
```

---

## Checklist de Produção

| Categoria | Item | Verificar |
|-----------|------|-----------|
| **Conexão** | Uma conexão por processo | ✅ |
| **Conexão** | Consumer tem nome descritivo | ✅ |
| **Fila** | `durable: true` para filas críticas | ✅ |
| **Fila** | DLX configurada em toda fila com consumer | ✅ |
| **Fila** | `x-max-length` definido para evitar crescimento ilimitado | ✅ |
| **Fila** | Tipo Quorum em produção com cluster | ✅ |
| **Mensagem** | `delivery-mode: 2` para dados críticos | ✅ |
| **Mensagem** | `message-id` único por mensagem | ✅ |
| **Consumer** | `basicQos` configurado (prefetch != 0) | ✅ |
| **Consumer** | ACK manual (não autoAck) | ✅ |
| **Consumer** | Idempotência implementada | ✅ |
| **Consumer** | Retry com limite máximo | ✅ |
| **Consumer** | NACK com `requeue=false` para erros permanentes | ✅ |
| **Monitoramento** | Alertas para DLQ > threshold | ✅ |
| **Monitoramento** | Alertas para filas sem consumers | ✅ |
| **Monitoramento** | Alertas para memória/disco do broker | ✅ |
| **Segurança** | Usuário `guest` removido | ✅ |
| **Segurança** | TLS habilitado | ✅ |
| **Segurança** | Permissões mínimas por usuário | ✅ |

---

## Antipadrões a Evitar

| Antipadrão | Problema | Solução |
|-----------|---------|---------|
| Fila sem DLX | Erros silenciosos — mensagens perdidas | Sempre configurar DLX |
| NACK + requeue em erro permanente | Loop infinito | Distinguir erros temporários e permanentes |
| autoAck=true em dados críticos | Perda de mensagens | Usar ACK manual |
| Uma conexão por thread | Exaustão de recursos no broker | Compartilhar conexão, criar canais |
| Canal compartilhado entre threads | Condição de corrida, erros de protocolo | Um canal por thread |
| Prefetch=0 | OOM no consumer — sem controle de backpressure | Sempre configurar basicQos |
| Sem message-id | Impossível implementar idempotência | Gerar UUID por mensagem |
| Exchange padrão para tudo | Acoplamento implícito por nome de fila | Criar exchanges explícitas por domínio |
| Polling com basicGet | Alto overhead, latência variável | Usar basicConsume (push) |
| Fila sem limite (x-max-length) | Broker com memória esgotada em picos | Definir limite e overflow policy |

---

## Resumo

As boas práticas do RabbitMQ podem ser resumidas em cinco princípios:

1. **Confiabilidade:** Mensagens persistentes + ACK manual + Publisher Confirms + DLX.
2. **Idempotência:** Nunca assuma que uma mensagem chegará exatamente uma vez.
3. **Isolamento:** Um usuário por serviço, um vhost por domínio, DLQ por fila crítica.
4. **Observabilidade:** Monitore filas, DLQs, memória, disco e taxa de publish/consume.
5. **Escalabilidade:** Quorum Queues em cluster, prefetch adequado, conexões compartilhadas.

---

[← Capítulo anterior](15-padroes-mensageria.md) | [Próximo capítulo →](17-estudos-de-caso.md)
