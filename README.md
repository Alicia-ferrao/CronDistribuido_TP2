# Cron Distribuído — TP2 (ISEL) | versão consolidada das fases 1–4

Este ZIP parte do projeto Java/Gradle inicial e integra os artefactos de apoio, as tarefas Docker, os dados, a implementação de coordenação Spread e a documentação de operação do GlusterFS nas três VMs.

**Importante:** “consolidado” não significa que todos os testes de aceitação estejam concluídos. A secção [Estado de validação](#estado-de-validação) separa o que já foi observado do que ainda precisa de demonstração. Não é correto declarar as quatro fases impecáveis antes de executar os testes de integração e falha.

## Estrutura

```text
CronDistribuido_TP2/
├── client/                     # Cliente de consola gRPC + run-client.bat para Windows
├── contracts/                  # scheduler.proto e geração de stubs
├── scheduler/                  # Scheduler, eleição/estado via Spread
│   └── libs/spread-5.0.1.jar   # API Java do Spread
├── worker/                     # Worker RabbitMQ + execução Docker
├── tasks/                      # report, archive e checksum
├── data.zip                    # Dados de entrada fornecidos
├── docs/
│   ├── cron-distribuido-fases-fase-1-2-3.md
│   ├── FASE3_CORRECOES.md
│   ├── FASE4_GLUSTERFS_VALIDACAO.md
│   ├── CLIENTE_LOCAL_WINDOWS.md
│   ├── OPERACAO_3_VMS.md
│   ├── VALIDACAO_TP2.md
│   └── SchedulerMock.java
├── gradle/wrapper/              # Gradle Wrapper
├── deploy/                     # JARs executáveis incluídos neste pacote
└── ficheiros Gradle da raiz
```

## As quatro fases

### Fase 1 — Contratos gRPC, RabbitMQ e fluxo básico
- Cliente gRPC com `RegisterTask`, `TriggerNow`, `ListTasks`, `ListExecutions` e `WatchExecutions`.
- Exchange `jobs` do tipo `direct` e filas `jobs.report`, `jobs.archive` e `jobs.checksum`.
- Exchange `results` do tipo `fanout`.
- Workers em modo de registo/log para validar o fluxo de mensagens.

### Fase 2 — Execução real das tarefas em Docker
- Um contentor `tp2-tasks:1.0` por job.
- Tipos `report`, `archive` e `checksum`.
- Resultados em `/data/results/<taskId>/<scheduledTime>/`.
- Ack manual depois da publicação do resultado; a entrega é *at-least-once*.

### Fase 3 — Três réplicas Scheduler com Spread
- Três réplicas no grupo Spread `sched`.
- Regra determinística de liderança e exigência de quórum (2 em 3).
- Apenas o líder com quórum deve disparar tarefas periódicas e consumir `results`.
- Estado de tarefas e execuções difundido entre réplicas.
- Consumidor RabbitMQ reconciliado com o estado de liderança/quórum; pedido de state transfer repetido enquanto a réplica não estiver sincronizada.
- IDs de tarefas com prefixo da réplica e contador local.

A implementação está no módulo `scheduler`. A documentação de correções está em `docs/FASE3_CORRECOES.md`.

### Fase 4 — GlusterFS e Workers distribuídos pelas três VMs
- Volume GlusterFS replicado com três bricks.
- Montagem partilhada em `/data` nas três VMs.
- Dados de entrada e resultados acessíveis a partir de qualquer nó.
- Workers podem ser distribuídos pelas VMs, mantendo o mesmo broker RabbitMQ e o mesmo armazenamento partilhado.

O estado da infraestrutura observado e os testes ainda em falta estão descritos em `docs/FASE4_GLUSTERFS_VALIDACAO.md`.

## Requisitos

- Linux/Ubuntu nas VMs.
- JDK 21.
- Gradle Wrapper incluído (requer acesso à Internet na primeira utilização se a distribuição Gradle não estiver em cache).
- RabbitMQ acessível por todas as VMs.
- Spread Toolkit 5.0.1 instalado e configurado de forma consistente nas três VMs.
- GlusterFS instalado; volume `tp2vol` montado em `/data`.
- Docker instalado nas VMs que executam Workers.
- Java/JDK 21 nos computadores pessoais que executam o cliente gRPC.

## Compilar

Na raiz do projeto:

```bash
chmod +x gradlew
./gradlew clean build
```

No Windows:

```powershell
.\gradlew.bat clean build
```

Os JARs em `deploy/` são incluídos para execução sem IDE. Depois de qualquer alteração de código, regenerar os artefactos com `./gradlew clean build` e atualizar `deploy/SHA256SUMS`. O JAR do cliente agrega os descritores `META-INF/services` das dependências gRPC, para que o `ServiceLoader` encontre os providers PickFirst e DNS. O cliente é executado nos computadores pessoais, não nas VMs; ver `docs/CLIENTE_LOCAL_WINDOWS.md`.

## Construir a imagem das tarefas

Na raiz do projeto:

```bash
docker build -t tp2-tasks:1.0 ./tasks
```

Extrair os dados para o GlusterFS (uma vez):

```bash
sudo unzip -o data.zip -d /data
```

Confirmar a estrutura:

```bash
find /data/input -maxdepth 2 -type f | head
```

## Estado de validação

| Fase / componente | Evidência disponível | Estado honesto |
|---|---|---|
| Fase 1 — gRPC/RabbitMQ | Cliente, registo, `TriggerNow`, `WatchExecutions`, filas e Workers observados durante os testes nas VMs | Fluxo funcional demonstrado internamente; falta validar a ligação do cliente a partir dos PCs através do IP externo GCP |
| Fase 2 — Docker/tasks | `report`, `archive` e `checksum` produziram os respetivos artefactos e estados `DONE` | Três tipos de tarefa demonstrados; falta demonstrar uma tarefa `FAILED` e a reentrega controlada após interrupção de Worker |
| Fase 3 — Spread | Membership `s1/s2/s3`, quórum, líder e consumidor `results` observados | Coordenação observada; failover do líder e state transfer após reinício ainda requerem demonstração explícita |
| Fase 4 — GlusterFS | `tp2vol` com 3 bricks, `/data` montado nas três VMs, leitura cruzada, Workers e artefactos de resultados observados | Execução funcional com armazenamento partilhado observada; falta provar ausência de diretórios duplicados por `execId` e falha/heal de brick |

### Evidência da infraestrutura GlusterFS recolhida

- Volume `tp2vol`: tipo `Replicate`, `1 x 3 = 3` bricks, transporte TCP e estado `Started`.
- `/data` montado nas VMs com `fuse.glusterfs`.
- Ficheiros de teste escritos num nó foram lidos noutros nós.
- Foi necessário corrigir permissões de escrita em `/data`; o teste de escrita subsequente funcionou.

## Testes obrigatórios antes da entrega

1. **Fase 1:** registar tarefas, usar `TriggerNow`, observar `WatchExecutions` e confirmar distribuição por Workers.
2. **Fase 2:** executar `report`, `archive` e `checksum`; provocar uma falha e terminar um Worker durante uma tarefa longa para demonstrar reentrega.
3. **Fase 3:** iniciar as três réplicas; confirmar líder único e quórum; terminar o líder; confirmar eleição de novo líder, continuidade dos disparos e sincronização de uma réplica que entre mais tarde.
4. **Fase 4:** confirmar `/data` nas três VMs; executar tarefas com Workers em nós diferentes; verificar resultados a partir de todos os nós; testar a falha de um brick e a recuperação/heal.

## Execução e configuração

- O cliente gRPC é executado nos computadores pessoais. Ver `docs/CLIENTE_LOCAL_WINDOWS.md` para Windows, IP externo, firewall e comandos.
- O contrato dos comandos do cliente e da imagem de tarefas está descrito em `tasks/README.md` e nos documentos em `docs/`.
- A configuração concreta das VMs deve manter consistentes: IPs privados, portas Spread, URI RabbitMQ, nome do grupo Spread e ponto de montagem `/data`.
- Não substituir os endereços privados ou nomes de host por IPs públicos no tráfego interno entre VMs.
- Antes de iniciar serviços, confirmar que não ficaram processos antigos de Scheduler/Worker ligados a um RabbitMQ anterior.

## Declaração de uso de IA

A declaração de utilização de ferramentas de IA generativa e as atividades em que foram usadas constam do relatório PDF entregue juntamente com o código-fonte.

## Auditoria técnica

Consultar [`docs/AUDITORIA_TECNICA_2026-12-11.md`](docs/AUDITORIA_TECNICA_2026-12-11.md) e [`docs/VALIDACAO_LOCAL_2026-12-13.md`](docs/VALIDACAO_LOCAL_2026-12-13.md) para o registo das verificações técnicas e limitações conhecidas. Para executar nas três VMs, seguir [`docs/OPERACAO_3_VMS.md`](docs/OPERACAO_3_VMS.md). Para executar o cliente nos computadores pessoais, seguir [`docs/CLIENTE_LOCAL_WINDOWS.md`](docs/CLIENTE_LOCAL_WINDOWS.md).
Os JARs executáveis são incluídos em `deploy/` para facilitar a execução sem IntelliJ. A compilação integral e os testes de aceitação distribuídos devem ser executados e registados antes da apresentação final.

## Fiabilidade de publicação e resultados

A versão atual ativa o consumidor da fila `results` apenas na réplica Scheduler que detém a liderança com quórum. O Scheduler usa Publisher Confirms ao publicar jobs e só depois aplica/difunde `DISPATCHED`. Os resultados incluem `task_id` e `scheduled_time`, permitindo reconstruir uma execução caso o resultado chegue antes da mensagem `DISPATCHED`. Resultados duplicados não substituem um estado terminal já aplicado.

O plano de testes e os critérios de validação distribuída estão em [`docs/VALIDACAO_TP2.md`](docs/VALIDACAO_TP2.md). Os JARs executáveis atuais estão incluídos em `deploy/`; depois de recompilar, atualizar os quatro artefactos e o respetivo `SHA256SUMS`. Na preparação desta cópia, os fontes Java dos módulos `client`, `scheduler` e `worker` foram compilados com JDK 21 (`javac`) contra as dependências empacotadas. O `client.jar` e o `scheduler.jar` foram atualizados com as classes resultantes. O `./gradlew clean build` integral não foi concluído neste ambiente porque o DNS não conseguiu resolver `services.gradle.org`; executar esse comando num ambiente com acesso à distribuição Gradle antes da submissão, se possível.
