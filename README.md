# Ebook Técnico: RabbitMQ

> Material de referência para engenheiros backend sobre arquitetura, operação e boas práticas de mensageria com RabbitMQ em ambientes distribuídos e produtivos.

---

## Sobre este Ebook

Este ebook foi criado para engenheiros backend que precisam projetar, implementar, operar e depurar sistemas de mensageria baseados no RabbitMQ — do ambiente de desenvolvimento a clusters em produção no Kubernetes.

O conteúdo é baseado em:

- Documentação oficial do RabbitMQ 3.x e 4.x
- Especificação AMQP 0.9.1
- Spring AMQP e Spring Boot 3.x
- Práticas reais de operação em ambientes OCP, EKS e AKS
- Referências técnicas de VMware Tanzu, CloudAMQP, Red Hat e InfoQ

**Público-alvo:** Engenheiros backend, arquitetos de software, SREs e qualquer profissional que projete ou opere sistemas de mensageria baseados em RabbitMQ.

---

## Como usar

- **Leitura linear:** Siga os capítulos em ordem. Os quatro primeiros estabelecem os fundamentos do protocolo e da topologia; os demais aprofundam operação, integração e diagnóstico.
- **Consulta por tópico:** Use o índice abaixo para ir diretamente ao Exchange, DLX, Cluster etc.
- **Troubleshooting em produção:** Comece pelo Capítulo 17 (Estudos de Caso) e navegue de volta aos capítulos específicos conforme necessário.
- **Integração com Spring Boot:** O Capítulo 14 cobre todo o ciclo de configuração com Spring AMQP e anotações.

---

## Índice

| # | Capítulo | Descrição |
|---|----------|-----------|
| 1 | [Introdução ao RabbitMQ](capitulos/01-introducao.md) | O que é RabbitMQ, protocolo AMQP 0.9.1, casos de uso e arquitetura geral |
| 2 | [Conceitos Fundamentais](capitulos/02-conceitos-fundamentais.md) | Producers, Consumers, Exchanges, Queues, Bindings, Routing Keys e propriedades de mensagem |
| 3 | [Tipos de Exchanges](capitulos/03-tipos-de-exchanges.md) | Direct, Topic, Fanout, Headers, Default Exchange e exemplos práticos de roteamento |
| 4 | [Filas (Queues)](capitulos/04-filas.md) | Durable, transient, exclusive, lazy, quorum queues e comparação classic vs quorum |
| 5 | [Confirmação de Mensagens](capitulos/05-confirmacao-mensagens.md) | Publisher Confirms, Consumer Acks, nack, reject, redelivery e idempotência |
| 6 | [Dead Letter Exchange (DLX)](capitulos/06-dead-letter-exchange.md) | O que é DLX, TTL, max-length, estratégias de retry com dead-lettering |
| 7 | [TTL e Expiração](capitulos/07-ttl-expiracao.md) | TTL por mensagem e fila, expiração de filas, estratégias de retry com TTL |
| 8 | [Prioridade e Ordenamento](capitulos/08-prioridade-ordenamento.md) | Priority queues, Message ordering, quando a ordem é garantida e quando não é |
| 9 | [RabbitMQ em Cluster](capitulos/09-cluster.md) | Nós RAM e Disk, particionamento, Quorum queues, Federation e Shovel |
| 10 | [RabbitMQ em Produção (Kubernetes)](capitulos/10-producao-kubernetes.md) | Deploy com Helm, PVCs, probes, network policies, TLS e RabbitMQ Cluster Operator |
| 11 | [Segurança](capitulos/11-seguranca.md) | Autenticação, autorização, vhosts, TLS e proteção contra flooding |
| 12 | [Performance e Tuning](capitulos/12-performance-tuning.md) | Throughput vs Latência, tuning de filas, prefetch (QoS), canais e conexões |
| 13 | [Observabilidade](capitulos/13-observabilidade.md) | Management plugin, métricas Prometheus, logs, tracing e dashboards Grafana |
| 14 | [Integração com Java e Spring Boot](capitulos/14-spring-boot.md) | RabbitMQ Java Client, Spring AMQP, @RabbitListener, retry, DLX, TTL e batching |
| 15 | [Padrões de Mensageria](capitulos/15-padroes-mensageria.md) | Work queues, Pub/Sub, Routing, RPC e Event-Driven Architecture |
| 16 | [Boas Práticas](capitulos/16-boas-praticas.md) | Idempotência, retry seguro, dead-lettering correto, escalabilidade e evitar filas gigantes |
| 17 | [Estudos de Caso e Problemas Reais](capitulos/17-estudos-de-caso.md) | Mensagens presas, filas crescendo, consumers lentos, falhas de roteamento — diagnóstico |
| 18 | [Referências Bibliográficas](capitulos/18-referencias.md) | Documentação oficial, AMQP spec, Spring AMQP, Kubernetes Operator e artigos técnicos |

---

## Publicação no GitHub

```bash
git init
git add README.md capitulos/
git commit -m "first commit"
git branch -M main
git remote add origin https://github.com/camarguinho/ebook-rabbitmq.git
git push -u origin main
```
