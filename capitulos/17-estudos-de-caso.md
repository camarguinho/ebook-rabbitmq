[← Capítulo anterior](16-boas-praticas.md) | [Próximo capítulo →](18-referencias.md)

---

# Capítulo 17 — Estudos de Caso e Troubleshooting

---

## Metodologia de Diagnóstico

Antes de mergulhar em casos específicos, estabeleça uma metodologia consistente:

```text
   ┌──────────────────────────────────────────────────────────────────┐
   │              METODOLOGIA DE DIAGNÓSTICO                           │
   │                                                                  │
   │  1. Observar                                                      │
   │     → Management UI, Prometheus, logs                            │
   │     → Qual métrica está anômala?                                 │
   │                                                                  │
   │  2. Isolar                                                        │
   │     → Qual fila? Qual consumer? Qual nó?                         │
   │     → Desde quando? O que mudou?                                 │
   │                                                                  │
   │  3. Diagnosticar                                                  │
   │     → rabbitmq-diagnostics, rabbitmqctl list_*                   │
   │     → Logs do broker e das aplicações                            │
   │                                                                  │
   │  4. Remediar                                                      │
   │     → Ação imediata para restaurar serviço                       │
   │     → Ação permanente para evitar recorrência                    │
   └──────────────────────────────────────────────────────────────────┘
```

---

## Caso 1: Fila Crescendo sem Parar

**Sintoma:** A fila `pedidos` tem 50.000 mensagens acumuladas e continuando a crescer. Consumers estão online.

### Diagnóstico

```bash
# 1. Verificar o estado da fila
rabbitmqctl list_queues name messages messages_ready messages_unacknowledged consumers

# Output:
# name       messages  ready   unacked  consumers
# pedidos    52341     52201   140      7

# 2. Taxa de publicação vs consumo
curl -s http://localhost:15672/api/queues/%2F/pedidos | jq '
  .message_stats | {
    publish_rate: .publish_details.rate,
    deliver_rate: .deliver_get_details.rate,
    ack_rate: .ack_details.rate
  }'

# Output:
# { "publish_rate": 1200, "deliver_rate": 450, "ack_rate": 430 }
# → Producer 1200/s, Consumer 450/s — gargalo no consumer!

# 3. Verificar detalhes dos consumers
rabbitmqctl list_consumers queue_name consumer_tag prefetch_count

# Output:
# pedidos  ctag-1  1
# pedidos  ctag-2  1
# ...
# → basicQos(1) com processamento lento!
```

### Causa Raiz

Consumers com `basicQos(1)` processando cada mensagem em ~2ms, mas a publicação é de 1.200/s. Capacidade real: 7 consumers × 500/s = 3.500/s esperado, mas a operação de banco de dados leva 80ms por mensagem.

### Remediação Imediata

```bash
# Adicionar mais consumers (aumentar réplicas do pod ou workers)
kubectl scale deployment consumer-pedidos --replicas=20

# Verificar se o acúmulo está parando
watch -n5 'rabbitmqctl list_queues name messages'
```

### Solução Permanente

```java
// Aumentar basicQos — permite mais mensagens em paralelo por consumer
channel.basicQos(50);

// Ou processar em lotes com múltiplos threads por consumer
ExecutorService pool = Executors.newFixedThreadPool(10);
channel.basicConsume("pedidos", false, (tag, delivery) -> {
    pool.submit(() -> {
        processarPedido(delivery.getBody());
        channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
    });
}, cancelTag -> {});
```

---

## Caso 2: DLQ Acumulando Mensagens

**Sintoma:** `pedidos.dlq` tem 3.000 mensagens. Não havia alerts configurados — descoberto por acidente.

### Diagnóstico

```bash
# 1. Quantas mensagens e há quanto tempo
rabbitmqctl list_queues name messages idle_since

# 2. Inspecionar uma mensagem na DLQ
curl -s -u admin:admin \
  -X POST http://localhost:15672/api/queues/%2F/pedidos.dlq/get \
  -H "Content-Type: application/json" \
  -d '{"count":1,"ackmode":"ack_requeue_true","encoding":"auto"}' | jq .

# Output (example):
# [{
#   "payload": "{\"orderId\": \"123\", \"customerId\": null}",
#   "properties": {
#     "headers": {
#       "x-death": [{"reason": "rejected", "count": 1, "queue": "pedidos"}],
#       "x-first-death-reason": "rejected"
#     }
#   }
# }]
```

### Análise do Problema

```bash
# 3. Verificar logs do consumer no período
kubectl logs deploy/consumer-pedidos --since=24h | grep "ERROR" | head -50

# Output:
# ERROR - NullPointerException: customerId cannot be null at PedidoValidator.validate
# ERROR - NullPointerException: customerId cannot be null at PedidoValidator.validate
# [3000 linhas similares]
```

**Causa raiz:** Um producer com bug está enviando pedidos sem `customerId`. O consumer NACK todas → DLQ.

### Remediação

```bash
# 1. Corrigir o producer (deploy do fix)
git push origin main
# CI/CD faz deploy...

# 2. Reprocessar mensagens da DLQ após o fix
# Mover mensagens da DLQ de volta para a fila principal via Shovel
rabbitmqctl set_parameter shovel reprocess-dlq '{
  "src-uri": "amqp://",
  "src-queue": "pedidos.dlq",
  "dest-uri": "amqp://",
  "dest-exchange": "pedidos-exchange",
  "dest-exchange-key": "pedidos"
}'

# Aguardar reprocessamento completo
watch -n10 'rabbitmqctl list_queues name messages | grep dlq'

# 3. Remover o shovel ao terminar
rabbitmqctl clear_parameter shovel reprocess-dlq
```

### Prevenção

```yaml
# Adicionar alerta Prometheus
- alert: DLQCrescendo
  expr: rabbitmq_queue_messages{queue=~".*\\.dlq"} > 50
  for: 2m
  labels:
    severity: warning
```

---

## Caso 3: Consumers Lentos — Memory Pressure no Broker

**Sintoma:** Broker com uso de memória crescente. Management UI mostra `high memory watermark` ativo — publicações bloqueadas.

```bash
# Verificar alarmes ativos
rabbitmqctl status | grep -A5 "alarms"

# Output:
# {alarms,[{resource_limit,memory,rabbit@node1}]}
# → Alarme de memória ativo!

# Verificar uso de memória detalhado
rabbitmqctl memory_breakdown

# Output (exemplo):
# ┌─────────────────────────────────────────────────────┐
# │ Binary              │  2.1 GB  │  63.2%             │
# │ Quorum queue procs  │  412 MB  │  12.4%             │
# │ Connection readers  │  198 MB  │   5.9%             │
# │ Queue procs         │  144 MB  │   4.3%             │
# └─────────────────────────────────────────────────────┘
```

### Causa

Fila `eventos` com 500.000 mensagens em memória. Consumer lento (10 msg/s) vs producer 5.000/s.

### Remediação Imediata

```bash
# 1. Ativar lazy mode via policy (sem redeclarar a fila)
rabbitmqctl set_policy ForceLazy "^eventos$" '{"queue-mode":"lazy"}' --apply-to queues

# Isso move mensagens da RAM para o disco — libera memória
# Monitorar:
watch -n5 'rabbitmqctl status | grep "used"'

# 2. Se necessário, purgar mensagens antigas (CUIDADO — irreversível!)
# rabbitmqctl purge_queue eventos
```

### Solução Permanente

```java
// Consumer com processamento paralelo e prefetch maior
channel.basicQos(500);

// Processamento assíncrono com thread pool
ExecutorService pool = Executors.newFixedThreadPool(50);
channel.basicConsume("eventos", false, (tag, delivery) -> {
    pool.submit(() -> {
        processarEvento(delivery.getBody());
        channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
    });
}, tag -> {});
```

---

## Caso 4: Conexões Zumbi (Zombie Connections)

**Sintoma:** Management UI mostra 800 conexões mas a aplicação deveria ter no máximo 50.

```bash
# Listar todas as conexões com detalhes
rabbitmqctl list_connections name peer_host state user

# Output:
# 127.0.0.1:52341 → rabbit  running  app-pedidos
# 127.0.0.1:52342 → rabbit  running  app-pedidos
# ... (800 linhas)

# Verificar conexões por estado
rabbitmqctl list_connections state | sort | uniq -c

# Output:
# 750  running
# 50   flow
```

**Causa:** A aplicação tem uma conexão por thread (pool de 800 threads) em vez de compartilhar.

### Remediação

```bash
# Fechar conexões zumbi forçadamente
rabbitmqctl close_all_connections "Connection audit - zombie cleanup"
```

```java
// Corrigir o código para compartilhar conexão
@Configuration
public class RabbitConfig {
    @Bean(destroyMethod = "close")
    public Connection rabbitConnection(ConnectionFactory factory) throws IOException, TimeoutException {
        return factory.newConnection("meu-servico"); // UMA conexão compartilhada
    }

    @Bean
    public Channel producerChannel(Connection connection) throws IOException {
        return connection.createChannel(); // canal por uso
    }
}
```

---

## Caso 5: Mensagens Duplicadas após Failover

**Sintoma:** Após reinicialização do pod consumer, 180 pedidos foram processados duas vezes (cobrança duplicada).

### Análise

```text
   Timeline:
   t=0s   Consumer A recebe M1, M2, M3 (prefetch=3)
   t=1s   Consumer A processa M1 (ACK enviado)
   t=2s   Consumer A processa M2 (ACK enviado)
   t=3s   Pod Consumer A é reiniciado (SIGTERM)
   t=3s   M3 está "unacked" — broker não recebeu ACK
   t=4s   Broker recoloca M3 na fila (redelivered=true)
   t=4s   Consumer B recebe M3 e processa
   → M3 processado duas vezes? Depende da idempotência!
```

### Diagnóstico

```java
// Verificar se o consumer verifica redelivered e message-id
channel.basicConsume("pedidos", false, (tag, delivery) -> {
    boolean redelivered = delivery.getEnvelope().isRedeliver();
    String messageId = delivery.getProperties().getMessageId();

    if (messageId == null) {
        log.warn("Mensagem sem message-id — impossível garantir idempotência!");
    }

    // ... sem verificação de idempotência → PROBLEMA confirmado
}, tag -> {});
```

### Solução

```java
@RabbitListener(queues = "pedidos")
public void processar(@Payload PedidoEvent evento,
                       @Header(AmqpHeaders.MESSAGE_ID) String messageId,
                       @Header(AmqpHeaders.REDELIVERED) boolean redelivered,
                       Channel channel,
                       @Header(AmqpHeaders.DELIVERY_TAG) long tag) throws IOException {

    if (redelivered && processedMessages.contains(messageId)) {
        log.info("Mensagem {} já processada — ACK sem reprocessar", messageId);
        channel.basicAck(tag, false);
        return;
    }

    pedidoService.processarComIdempotencia(evento, messageId);
    channel.basicAck(tag, false);
}
```

---

## Comandos de Diagnóstico Rápido

```bash
# Estado geral do cluster
rabbitmq-diagnostics check_running
rabbitmqctl cluster_status

# Filas problemáticas (> 1000 mensagens sem consumers)
rabbitmqctl list_queues name messages consumers | awk '$2 > 1000 && $3 == 0'

# Conexões por aplicação
rabbitmqctl list_connections name client_properties | grep client_product

# Consumers com ACK muito lentos
rabbitmqctl list_consumers queue_name prefetch_count | sort -k2 -n

# Verificar alarmes
rabbitmqctl status | grep alarms

# Log de eventos recentes
journalctl -u rabbitmq-server --since "1 hour ago" | grep -i "error\|warn\|alarm"

# Checar saúde de cada nó
for node in rabbit@node1 rabbit@node2 rabbit@node3; do
  rabbitmqctl -n $node status | grep "Node name\|Uptime\|alarms"
done
```

---

## Resumo dos Casos

| Sintoma | Causa Comum | Ação Imediata | Solução Permanente |
|---------|------------|--------------|-------------------|
| Fila crescendo | Consumer lento ou insuficiente | Escalar consumers | Aumentar prefetch, paralelismo |
| DLQ acumulando | Erros permanentes no consumer | Corrigir bug, reprocessar DLQ | Alertas + consumer da DLQ |
| Memória alta | Muitas mensagens em RAM | Lazy mode via policy | Ajustar watermark, escalar consumers |
| Conexões zumbi | Uma conexão por thread | Fechar conexões forçamento | Compartilhar conexão |
| Mensagens duplicadas | Falta de idempotência | — | Implementar idempotência com message-id |

---

[← Capítulo anterior](16-boas-praticas.md) | [Próximo capítulo →](18-referencias.md)
