# Cron Distribuído — TP2 (fases 1 e 2) — rascunho

Enunciado: https://github.com/isel-distributed-computing/CD-public/tree/main/Trabs/TP2
Entrega: 14/12/2026 (Moodle): código + relatório PDF (máx. 5 págs, com declaração de uso de IA generativa).

## Arquitetura

```
 Client (consola) --gRPC--> Scheduler --exchange "jobs" (direct, chave = tipo)--> jobs.report / jobs.archive / jobs.checksum
        ^                      ^                                                        |  (ack manual, basicQos(1))
        |  WatchExecutions     | fila "results"                                         v
        +----------------------+<---- exchange "results" (fanout) <------------------ Workers (N)
```

| Módulo | Ficheiro a estudar primeiro | O que faz |
|---|---|---|
| `contracts` | `scheduler.proto` | contrato gRPC (5 RPCs, `TaskDef`, `Execution`) |
| `scheduler` | `SchedulerService.java` | estado em memória, tick de 1 s, publicação de jobs, consumo de resultados |
| `worker` | `WorkerMain.java` | consome jobs, executa (modo `log` ou `docker`), publica resultado e **só depois** faz ack |
| `client` | `ClientApp.java` | painel de consola + stream `WatchExecutions` em direto |

Ideias-chave (para o relatório):
- Ocorrência k dispara em `t0 + k*intervalo`; o `while` recupera atrasos. `execId = taskId-scheduledTime`.
- `TriggerNow` não mexe em `nextK`.
- Entrega *at-least-once*: se o worker morre antes do ack, o job é reentregue. Resultado fica sempre na mesma pasta (depende só do `execId`).
- Scheduler trata resultados de forma idempotente (`onResult` ignora duplicados).
- Falhas de tarefa não são repetidas: `FAILED` + ack.

## Como correr

```bash
# 1. RabbitMQ (no nosso WSL o contentor falhou por vezes com `.erlang.cookie: eacces`; basta repetir `docker rm -f` + `docker run`)
docker run -d --name rabbit-tp2 -p 5672:5672 -p 15672:15672 rabbitmq:3-management

# 2. compilar
./gradlew installDist

# 3. cada um num terminal
scheduler/build/install/scheduler/bin/scheduler [amqpUri] [portoGrpc]     # defaults: localhost, 50051
worker/build/install/worker/bin/worker w1 [amqpUri] [log|docker]
worker/build/install/worker/bin/worker w2
client/build/install/client/bin/client [host:porto]
```

Comandos do cliente: `registar report 5 /data/input/sales`, `agora t1`, `tarefas`, `historico t1`, `sair`.
As mudanças de estado aparecem sozinhas (linhas `>>`).

### Fase 2 (contentores reais)
1. Do repositório do enunciado (`Trabs/TP2`): `unzip data.zip -d /data` e `cd tasks && docker build -t tp2-tasks:1.0 .`
2. Worker em modo docker: `worker/build/install/worker/bin/worker w1 amqp://guest:guest@localhost:5672 docker`
3. Demos: `JOB_DURATION=20` (tarefa longa, para matar o worker a meio), `JOB_FAIL=true` (falha forçada), `DATA_DIR=...` (default `/data`).

## Estado

| Item | Estado |
|---|---|
| Fase 1 (log) — registo, TriggerNow, periodicidade, distribuição por workers, Watch | testado |
| Fase 2 (`runDocker`) — report/archive/checksum geram `results/<taskId>/<scheduledTime>/` e `DONE`; `input_dir` inexistente dá `FAILED` com a mensagem do contentor | testado |
| Reentrega: worker morto (`kill -9`) a meio de job de 12 s; outro worker recebe o mesmo job e conclui `DONE` | testado (fase 2) |
| Distribuição por vários workers em modo docker; `JOB_FAIL=true` | por testar |
| Fases 3 e 4 (Spread, GlusterFS) | enunciado ainda não publicado |

## Para pensar / melhorar (TODO da equipa)
- Estado do scheduler só em memória: o que se perde se reiniciar? (fase 3 vai exigir replicação)
- `watchExecutions` só remove o observer quando um envio falha; usar `ServerCallStreamObserver.setOnCancelHandler`.
- `FAILED` quando `input_dir` não existe: confirmar o comportamento com o exit code 1 da imagem.
- Se o worker morrer entre publicar o resultado e fazer ack, o job repete-se: o scheduler tem de aguentar duplicados.
- Relatório: recolher logs/screenshots de cada demo à medida que se testa.
- **Cuidado ao testar:** workers antigos que ficaram vivos reconectam-se sozinhos ao RabbitMQ novo e roubam jobs (aconteceu-nos: `DONE` sem pasta de resultados). Antes de cada teste: `ps -eo pid,args | grep isel.cd`.
