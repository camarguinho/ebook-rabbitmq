[← Capítulo anterior](11-seguranca.md) | [Próximo capítulo →](13-observabilidade.md)

---

# Capítulo 12 — Performance e Tuning

---

## Fatores que Determinam a Performance

A performance do RabbitMQ depende de múltiplos fatores interagindo:

```text
   ┌──────────────────────────────────────────────────────────────────┐
   │              FATORES DE PERFORMANCE                               │
   │                                                                  │
   │  Producer Side          Broker Side           Consumer Side       │
   │  ┌───────────────┐      ┌──────────────┐      ┌───────────────┐  │
   │  │ Batch size    │      │ RAM vs Disk   │      │ Prefetch QoS  │  │
   │  │ Persistent?   │      │ Quorum/Classic│      │ Concorrência  │  │
   │  │ Pub Confirms? │      │ # de filas    │      │ Velocidade    │  │
   │  │ # de canais   │      │ # de consumers│      │ de ACK        │  │
   │  │ Compressão?   │      │ Cluster size  │      │ # de workers  │  │
   │  └───────────────┘      └──────────────┘      └───────────────┘  │
   │                                                                  │
   │  Network: Latência, MTU, Nagle algorithm                         │
   │  Disk I/O: IOPS para mensagens persistentes (EBS gp3, NVMe)     │
   └──────────────────────────────────────────────────────────────────┘
```

---

## Throughput vs Latência

| Otimização | Throughput | Latência | Trade-off |
|-----------|-----------|---------|----------|
| `autoAck=true` | ↑↑ | ↓↓ | Sem garantia de entrega |
| `delivery-mode=1` (transiente) | ↑↑ | ↓↓ | Perda em reinício |
| Publicação em lote + waitForConfirms | ↑↑ | ↑↑ | Latência por lote |
| `basicQos > 1` | ↑↑ | ↑ | Distribuição menos uniforme |
| Publisher Confirms assíncronos | ↑ | ↓ | Complexidade de código |
| Classic Queue vs Quorum Queue | Classic ↑ | Classic ↓ | Quorum: mais seguro |

---

## Configuração de Prefetch (basicQos)

O **prefetch count** é o parâmetro individual de maior impacto no throughput do consumer:

```java
// Sem prefetch — desempenho ruim, erros possíveis
channel.basicConsume("pedidos", false, callback, cancel);

// basicQos(1) — round-robin perfeito, throughput baixo
channel.basicQos(1);
channel.basicConsume("pedidos", false, callback, cancel);

// basicQos(100) — sweet spot para maioria dos workloads
channel.basicQos(100);
channel.basicConsume("pedidos", false, callback, cancel);
```

```text
   ┌──────────────────────────────────────────────────────────────┐
   │              IMPACTO DO PREFETCH NO THROUGHPUT               │
   │                                                              │
   │  msgs/s                                                      │
   │  ┤                                                           │
   │  │                         ▲ throughput                     │
   │  │                    ─────┤────────                        │
   │  │              ─────      │        (plateau)               │
   │  │        ─────            │                                │
   │  │   ─────                 │                                │
   │  └─────────────────────────┴─────────────► prefetch         │
   │  1  10  50  100  200  500  1000                              │
   │                                                              │
   │  Valor ideal varia por tamanho de mensagem e latência        │
   │  de processamento — teste com benchmarks reais               │
   └──────────────────────────────────────────────────────────────┘
```

**Regra prática:**
- Processamento rápido (< 1ms): `basicQos(100–500)`.
- Processamento médio (1–100ms): `basicQos(10–50)`.
- Processamento lento (> 100ms): `basicQos(1–10)`.

---

## Mensagens Persistentes vs Transientes

```java
// Transiente (delivery-mode=1) — memória apenas
AMQP.BasicProperties transiente = new AMQP.BasicProperties.Builder()
    .deliveryMode(1)
    .build();

// Persistente (delivery-mode=2) — escrito no disco
AMQP.BasicProperties persistente = new AMQP.BasicProperties.Builder()
    .deliveryMode(2)
    .build();
```

**Impacto no throughput:**
- Mensagens transientes: até 3–5x mais rápidas.
- Mensagens persistentes: requerem fsync no disco — IOPS são o gargalo.
- Para alta performance com durabilidade: use **Quorum Queues** (agregam escritas no Raft log) + SSDs de alto IOPS.

---

## Publisher Confirms Assíncronos

A versão assíncrona dos Publisher Confirms é significativamente mais eficiente que a síncrona:

```java
channel.confirmSelect();

// Mapa de mensagens em voo
ConcurrentNavigableMap<Long, String> outstanding = new ConcurrentSkipListMap<>();

// Listener assíncrono
channel.addConfirmListener(
    (seqNo, multiple) -> {
        if (multiple) {
            outstanding.headMap(seqNo, true).clear();
        } else {
            outstanding.remove(seqNo);
        }
    },
    (seqNo, multiple) -> {
        // NACK: reenviar
        String failed = outstanding.get(seqNo);
        log.error("NACK para seqNo={}, mensagem={}", seqNo, failed);
    }
);

// Publicar sem bloquear
for (String msg : mensagens) {
    long seqNo = channel.getNextPublishSeqNo();
    outstanding.put(seqNo, msg);
    channel.basicPublish("exchange", "key", props, msg.getBytes());
}
```

---

## Múltiplos Canais por Conexão

Para workloads com alta concorrência, use **um canal por thread**:

```java
// Em vez de criar múltiplas conexões (caro):
// NÃO FAÇA: Connection conn1, conn2, conn3...

// Faça: uma conexão, múltiplos canais
Connection connection = factory.newConnection();

ExecutorService executor = Executors.newFixedThreadPool(10);
for (int i = 0; i < 10; i++) {
    executor.submit(() -> {
        try {
            Channel channel = connection.createChannel(); // um por thread
            channel.basicQos(50);
            channel.basicConsume("pedidos", false, callback, cancel);
        } catch (Exception e) {
            log.error("Erro no consumer", e);
        }
    });
}
```

---

## Configuração do rabbitmq.conf para Alta Performance

```
# rabbitmq.conf

# Número de threads Erlang (padrão: online_schedulers)
# vm_memory_high_watermark — memória máxima do broker
vm_memory_high_watermark.relative = 0.7

# Disk free limit
disk_free_limit.relative = 1.0

# Backpressure: parar de aceitar publicações quando memória atingir 0.4 do limite
vm_memory_high_watermark_paging_ratio = 0.5

# Desabilitar Nagle para menor latência
tcp_listen_options.nodelay = true

# Aumentar buffer de socket
tcp_listen_options.sndbuf = 196608
tcp_listen_options.recbuf = 196608

# Tamanho do buffer de envio para consumers
consumer_timeout = 900000

# Rabbit heartbeat
heartbeat = 30
```

---

## Tuning do Sistema Operacional

```bash
# Aumentar limite de file descriptors (conexões + canais + arquivos internos)
# /etc/security/limits.conf
rabbitmq soft nofile 65536
rabbitmq hard nofile 65536

# Ou via systemd
# /etc/systemd/system/rabbitmq-server.service.d/limits.conf
[Service]
LimitNOFILE=65536

# Desabilitar transparent huge pages (reduz latência de memória)
echo never > /sys/kernel/mm/transparent_hugepage/enabled

# Ajustar vm.swappiness (evitar swap)
echo 'vm.swappiness=0' >> /etc/sysctl.conf
sysctl -p
```

---

## Benchmark com PerfTest

O RabbitMQ PerfTest é a ferramenta oficial de benchmark:

```bash
# Instalar
wget https://github.com/rabbitmq/rabbitmq-perf-test/releases/download/v2.21.0/perf-test-2.21.0.jar

# Teste básico: 1 producer, 1 consumer, mensagens de 1KB
java -jar perf-test-2.21.0.jar \
  --uri amqp://admin:admin@localhost:5672 \
  --producers 1 \
  --consumers 1 \
  --size 1024 \
  --time 30

# Teste com confirmações e persistência
java -jar perf-test-2.21.0.jar \
  --uri amqp://admin:admin@localhost:5672 \
  --producers 4 \
  --consumers 8 \
  --size 1024 \
  --confirm 100 \
  --flag persistent \
  --qos 50 \
  --time 60

# Saída típica:
# id: test-1, sending rate avg: 45321 msg/s
# id: test-1, receiving rate avg: 44987 msg/s
# id: test-1, consumer latency min/median/75th/95th/99th 1205/2891/3847/7203/12891 µs
```

---

## Lazy Queues para Backlog Grande

Quando um consumer lento causa acúmulo de mensagens, o RabbitMQ pode esgotar RAM. O modo **lazy** move mensagens diretamente para o disco:

```java
Map<String, Object> args = new HashMap<>();
args.put("x-queue-mode", "lazy");
channel.queueDeclare("heavy-queue", true, false, false, args);
```

```bash
# Aplicar lazy mode em runtime via policy (sem redeclarar)
rabbitmqctl set_policy Lazy "^.*$" '{"queue-mode":"lazy"}' --apply-to queues
```

---

## Resumo

| Parâmetro | Valor Recomendado para Produção |
|-----------|--------------------------------|
| `basicQos` | 10–100 (depende do workload) |
| `delivery-mode` | 2 (persistente) para dados críticos |
| Publisher Confirms | Assíncrono (`addConfirmListener`) |
| Mensagens por canal | 1 canal por thread de consumer |
| `vm_memory_high_watermark` | 0.6–0.7 do RAM disponível |
| `tcp_listen_options.nodelay` | `true` (desabilitar Nagle) |
| `nofile` limit | ≥ 65.536 |
| Queue type em cluster | Quorum Queue |
| Benchmarking | PerfTest com cenário real |

---

[← Capítulo anterior](11-seguranca.md) | [Próximo capítulo →](13-observabilidade.md)
