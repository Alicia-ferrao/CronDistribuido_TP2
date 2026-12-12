# Cron Distribuído — TP2 (ISEL) | versão consolidada das fases 1–4

Este ZIP parte do projeto Java/Gradle inicial e integra os artefactos de apoio, as tarefas Docker, os dados, a implementação de coordenação Spread e a documentação de operação do GlusterFS nas três VMs.

**Importante:** “consolidado” não significa que todos os testes de aceitação estejam concluídos. A secção [Estado de validação](#estado-de-validação) separa o que já foi observado do que ainda precisa de demonstração. Não é correto declarar as quatro fases impecáveis antes de executar os testes de integração e falha.

## Estrutura

```text
CronDistribuido_TP2/
├── client/                     # Cliente de consola gRPC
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
│   ├── README_IMPLEMENTACAO_ORIGINAL.md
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

A validação desta cópia e as limitações do ambiente estão registadas em `docs/CORRECAO_SPREAD_IDENTIFICACAO.md`. O Gradle Wrapper não conseguiu descarregar Gradle 9.7.1 neste ambiente por indisponibilidade DNS de `services.gradle.org`; por isso, não declaramos um `clean build` Gradle concluído nesta preparação. Os fontes Java dos módulos `scheduler`, `client` e `worker` foram compilados com JDK 21 usando as dependências já empacotadas nos JARs de `deploy/`; o JAR do Scheduler foi atualizado com as classes compiladas a partir dos fontes corrigidos. Antes da entrega, executa `./gradlew clean build` num ambiente com acesso à distribuição Gradle e confirma os testes de integração com Spread, RabbitMQ e Workers.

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
| Fase 1 — gRPC/RabbitMQ/log | Implementação presente e registo de testes na documentação de trabalho | Base implementada; repetir demonstração integrada na versão consolidada |
| Fase 2 — Docker/tasks | Worker Docker, imagem e dados incluídos; documentação de testes anteriores | Implementada; repetir os três tipos e reentrega na infraestrutura atual |
| Fase 3 — Spread | Código de coordenação, eleição, quórum e state transfer incluído | Código integrado; falta validar failover e state transfer com as três réplicas ativas |
| Fase 4 — GlusterFS | Volume `tp2vol` observado como `Started`, 3 bricks; `/data` montado nas três VMs; leitura cruzada de ficheiros de teste | Infraestrutura base validada; faltam testes de Workers distribuídos e falha/recuperação |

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

- O contrato dos comandos do cliente e da imagem de tarefas está descrito em `tasks/README.md` e nos documentos em `docs/`.
- A configuração concreta das VMs deve manter consistentes: IPs privados, portas Spread, URI RabbitMQ, nome do grupo Spread e ponto de montagem `/data`.
- Não substituir os endereços privados ou nomes de host por IPs públicos no tráfego interno entre VMs.
- Antes de iniciar serviços, confirmar que não ficaram processos antigos de Scheduler/Worker ligados a um RabbitMQ anterior.

## Declaração de uso de IA

O relatório final deve incluir a declaração de utilização de ferramentas de IA generativa exigida pelo enunciado, descrevendo de forma transparente as tarefas em que foram utilizadas e o trabalho de validação realizado pela equipa.

## Auditoria técnica

Consultar [`docs/AUDITORIA_TECNICA_2026-12-11.md`](docs/AUDITORIA_TECNICA_2026-12-11.md) para o registo das verificações locais, correções recentes e testes de integração ainda pendentes. Para executar nas três VMs, seguir [`docs/OPERACAO_3_VMS.md`](docs/OPERACAO_3_VMS.md).
Este repositório reúne os ficheiros dos dois ZIPs fornecidos. A inclusão dos ficheiros não significa, por si só, que todas as fases estejam implementadas ou validadas. A implementação, a integração com RabbitMQ, Spread e GlusterFS e os testes distribuídos devem ser verificados fase a fase, de acordo com o enunciado.

## Fiabilidade de publicação e resultados

A versão atual ativa o consumidor da fila `results` apenas na réplica Scheduler que detém a liderança com quórum. O Scheduler usa Publisher Confirms ao publicar jobs e só depois aplica/difunde `DISPATCHED`. Os resultados incluem `task_id` e `scheduled_time`, permitindo reconstruir uma execução caso o resultado chegue antes da mensagem `DISPATCHED`. Resultados duplicados não substituem um estado terminal já aplicado.

O plano de testes e os critérios de validação distribuída estão em [`docs/VALIDACAO_TP2.md`](docs/VALIDACAO_TP2.md). Os JARs não são incluídos nesta árvore-fonte para evitar distribuir binários desatualizados: devem ser regenerados com o Gradle Wrapper.
