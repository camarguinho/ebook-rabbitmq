[← Capítulo anterior](10-producao-kubernetes.md) | [Próximo capítulo →](12-performance-tuning.md)

---

# Capítulo 11 — Segurança

---

## Modelo de Segurança do RabbitMQ

A segurança no RabbitMQ é estruturada em quatro camadas:

```text
   ┌────────────────────────────────────────────────────────────────┐
   │              CAMADAS DE SEGURANÇA DO RABBITMQ                   │
   │                                                                │
   │  ┌─────────────────────────────────────────────────────────┐  │
   │  │  4. Auditoria e Logging                                  │  │
   │  │  (rabbitmq_event_exchange, logs de auditoria)            │  │
   │  └─────────────────────────────────────────────────────────┘  │
   │  ┌─────────────────────────────────────────────────────────┐  │
   │  │  3. Autorização (Permissões por vhost e recurso)         │  │
   │  │  (configure / write / read)                              │  │
   │  └─────────────────────────────────────────────────────────┘  │
   │  ┌─────────────────────────────────────────────────────────┐  │
   │  │  2. Autenticação (usuário/senha, LDAP, OAuth 2.0)        │  │
   │  └─────────────────────────────────────────────────────────┘  │
   │  ┌─────────────────────────────────────────────────────────┐  │
   │  │  1. Transporte (TLS/AMQPS, mTLS entre nós)               │  │
   │  └─────────────────────────────────────────────────────────┘  │
   └────────────────────────────────────────────────────────────────┘
```

---

## TLS / AMQPS

### Configuração no rabbitmq.conf

```
# rabbitmq.conf
listeners.ssl.default = 5671

ssl_options.cacertfile = /etc/rabbitmq/tls/ca.crt
ssl_options.certfile   = /etc/rabbitmq/tls/tls.crt
ssl_options.keyfile    = /etc/rabbitmq/tls/tls.key
ssl_options.verify     = verify_peer
ssl_options.fail_if_no_peer_cert = true

# Desabilitar TLS legados
ssl_options.versions.1 = tlsv1.3
ssl_options.versions.2 = tlsv1.2
```

### Conexão TLS no Java Client

```java
SSLContext sslContext = SSLContext.getInstance("TLSv1.3");

// Configura TrustManager com o CA do broker
KeyStore ts = KeyStore.getInstance("JKS");
ts.load(new FileInputStream("truststore.jks"), "changeit".toCharArray());
TrustManagerFactory tmf = TrustManagerFactory.getInstance("SunX509");
tmf.init(ts);

// (Opcional) mTLS: configura KeyStore do cliente
KeyStore ks = KeyStore.getInstance("JKS");
ks.load(new FileInputStream("keystore.jks"), "changeit".toCharArray());
KeyManagerFactory kmf = KeyManagerFactory.getInstance("SunX509");
kmf.init(ks, "changeit".toCharArray());

sslContext.init(kmf.getKeyManagers(), tmf.getTrustManagers(), new SecureRandom());

ConnectionFactory factory = new ConnectionFactory();
factory.setHost("rabbitmq.exemplo.com");
factory.setPort(5671);
factory.useSslProtocol(sslContext);
```

---

## Autenticação: Usuários e Senhas

### Gerenciamento de Usuários

```bash
# Criar usuário de aplicação
rabbitmqctl add_user app-pedidos "SenhaForte#2024"

# Definir tags (papel no broker)
rabbitmqctl set_user_tags app-pedidos monitoring

# Remover o usuário padrão guest (OBRIGATÓRIO em produção!)
rabbitmqctl delete_user guest

# Listar usuários
rabbitmqctl list_users

# Alterar senha
rabbitmqctl change_password app-pedidos "NovaSenha#2024"
```

### Tags de Usuário

| Tag | Permissão |
|-----|-----------|
| `administrator` | Acesso completo — Management UI, CLI, API |
| `monitoring` | Leitura de métricas e status via Management API |
| `policymaker` | Criar e modificar policies |
| `management` | Acesso à Management UI sem permissões de admin |
| *(sem tag)* | Apenas conexões AMQP — sem acesso à UI |

---

## Autorização: Permissões por Vhost

As permissões no RabbitMQ são definidas por **tripla (configure, write, read)** em um vhost:

| Permissão | Operações |
|-----------|-----------|
| **configure** | Criar/deletar exchanges e filas; bind/unbind |
| **write** | Publicar mensagens (basicPublish) |
| **read** | Consumir mensagens (basicConsume, basicGet) |

```bash
# Dar permissão total ao usuário "app-pedidos" no vhost "/producao"
rabbitmqctl set_permissions -p /producao app-pedidos ".*" ".*" ".*"

# Permissão restrita: só pode escrever na fila "pedidos" e ler de "pedidos.*"
rabbitmqctl set_permissions -p /producao app-consumer "" "pedidos" "pedidos\.*"

# Verificar permissões
rabbitmqctl list_permissions -p /producao

# Revogar permissões
rabbitmqctl clear_permissions -p /producao app-consumer
```

---

## Autenticação LDAP

O plugin `rabbitmq_auth_backend_ldap` integra o RabbitMQ com diretórios LDAP/Active Directory:

```bash
rabbitmq-plugins enable rabbitmq_auth_backend_ldap
```

```
# rabbitmq.conf — integração LDAP
auth_backends.1 = ldap
auth_backends.2 = internal  # fallback para usuários locais

auth_ldap.servers.1 = ldap.empresa.com
auth_ldap.port = 636
auth_ldap.use_ssl = true
auth_ldap.user_dn_pattern = uid=${username},ou=users,dc=empresa,dc=com

# Mapear grupos LDAP para tags RabbitMQ
auth_ldap.tag_queries.administrator.query = {in_group, "cn=rabbitmq-admins,ou=groups,dc=empresa,dc=com"}
auth_ldap.tag_queries.monitoring.query   = {in_group, "cn=rabbitmq-monitoring,ou=groups,dc=empresa,dc=com"}
```

---

## Autenticação OAuth 2.0

O RabbitMQ 3.11+ suporta autenticação via **JWT tokens OAuth 2.0**, integrando com provedores como Keycloak, Auth0 e Azure AD:

```bash
rabbitmq-plugins enable rabbitmq_auth_backend_oauth2
```

```
# rabbitmq.conf — OAuth2
auth_backends.1 = oauth2
auth_backends.2 = internal

auth_oauth2.resource_server_id = rabbitmq
auth_oauth2.jwks_url = https://keycloak.empresa.com/realms/producao/protocol/openid-connect/certs
auth_oauth2.issuer = https://keycloak.empresa.com/realms/producao
```

```java
// Conexão com token OAuth2 no Java Client
ConnectionFactory factory = new ConnectionFactory();
factory.setHost("rabbitmq.empresa.com");
factory.setCredentialsProvider(new OAuth2ClientCredentialsGrantCredentialsProvider(
    "https://keycloak.empresa.com/realms/producao/protocol/openid-connect/token",
    "rabbitmq-client",
    "client-secret",
    "rabbitmq.read:* rabbitmq.write:* rabbitmq.configure:*"
));
```

---

## Virtual Hosts como Isolamento

Em ambientes com múltiplas equipes ou produtos, use vhosts para isolar completamente os recursos:

```bash
# Criar vhosts por equipe/produto
rabbitmqctl add_vhost /pedidos
rabbitmqctl add_vhost /pagamentos
rabbitmqctl add_vhost /notificacoes

# Cada equipe tem seu próprio usuário e permissões
rabbitmqctl add_user svc-pedidos "SenhaPedidos#123"
rabbitmqctl set_permissions -p /pedidos svc-pedidos ".*" ".*" ".*"

rabbitmqctl add_user svc-pagamentos "SenhaPagamentos#123"
rabbitmqctl set_permissions -p /pagamentos svc-pagamentos ".*" ".*" ".*"
```

---

## Proteção contra Ataques

### Rate Limiting de Conexões

```
# rabbitmq.conf
connection_max = 1000
channel_max = 2000

# Limite por IP (via firewall/load balancer — RabbitMQ não tem rate limit nativo)
```

### Prevenção de Resource Exhaustion

```
# rabbitmq.conf
# Limitar consumo de memória
vm_memory_high_watermark.relative = 0.6

# Limitar consumo de disco
disk_free_limit.relative = 1.5

# Heartbeat — detectar conexões zumbis
heartbeat = 30
```

### Proteção contra Credit Flow

O mecanismo de **credit-based flow control** do RabbitMQ protege automaticamente o broker quando um producer publica mais rápido do que os consumers processam. Conexões são bloqueadas automaticamente quando o broker atinge os limites:

```java
// Detectar quando a conexão está bloqueada
connection.addBlockedListener(
    reason -> log.warn("Conexão bloqueada pelo broker: {}", reason),
    () -> log.info("Conexão desbloqueada")
);
```

---

## Auditoria com Event Exchange

O plugin `rabbitmq_event_exchange` publica eventos internos do broker (conexões, declarações de fila, logins etc.) em uma exchange especial:

```bash
rabbitmq-plugins enable rabbitmq_event_exchange
```

```java
// Consumir eventos de auditoria
channel.queueDeclare("auditoria", true, false, false, null);
channel.queueBind("auditoria", "amq.rabbitmq.event", "user.#");
channel.queueBind("auditoria", "amq.rabbitmq.event", "connection.#");
channel.queueBind("auditoria", "amq.rabbitmq.event", "queue.#");

channel.basicConsume("auditoria", true, (tag, delivery) -> {
    String eventType = delivery.getEnvelope().getRoutingKey();
    Map<String, Object> headers = delivery.getProperties().getHeaders();
    log.info("Evento: type={}, data={}", eventType, headers);
}, tag -> {});
```

---

## Checklist de Segurança para Produção

| Item | Status |
|------|--------|
| Usuário `guest` removido ou desabilitado | ✅ |
| TLS habilitado em todas as comunicações | ✅ |
| Versões TLS 1.0 e 1.1 desabilitadas | ✅ |
| Senhas fortes e rotação periódica | ✅ |
| Um usuário por serviço (princípio do menor privilégio) | ✅ |
| Vhosts separados por domínio/equipe | ✅ |
| Permissões mínimas necessárias por vhost | ✅ |
| Management UI não exposta publicamente | ✅ |
| Firewalls bloqueando portas desnecessárias | ✅ |
| Logging de auditoria habilitado | ✅ |
| Heartbeat configurado | ✅ |

---

## Resumo

| Camada | Mecanismo | Configuração |
|--------|-----------|-------------|
| **Transporte** | TLS/AMQPS (5671) | `ssl_options.certfile/keyfile/cacertfile` |
| **Autenticação** | Usuário/senha, LDAP, OAuth2 | `auth_backends`, plugins |
| **Autorização** | Permissões configure/write/read por vhost | `set_permissions` |
| **Isolamento** | Virtual Hosts | `add_vhost`, um usuário por serviço |
| **Auditoria** | Event Exchange | `rabbitmq_event_exchange` plugin |
| **Resiliência** | Credit flow, heartbeat, limites de memória/disco | `rabbitmq.conf` |

---

[← Capítulo anterior](10-producao-kubernetes.md) | [Próximo capítulo →](12-performance-tuning.md)
