# Operação do TP2 nas três VMs

Este guia usa a topologia observada durante a preparação do ambiente. Os IPs abaixo são **endereços privados** da rede interna:

| VM | IP privado | Nome Spread | Porta gRPC |
|---|---|---|---:|
| VM1 | `10.142.0.2` | `s1` | `50051` |
| VM2 | `10.142.0.3` | `s2` | `50051` |
| VM3 | `10.142.0.4` | `s3` | `50051` |

RabbitMQ está na VM1 (`10.142.0.2:5672`). O daemon Spread escuta localmente em cada VM na porta `4803`; cada Scheduler liga-se ao daemon local através de `4803@localhost`. O grupo da aplicação é `sched` (o grupo `g1` foi apenas usado no teste com `spuser`).

> Os IPs desta tabela são privados e destinam-se apenas à comunicação VM-VM. Conforme o guião do professor, o cliente gRPC deve ser executado nos computadores pessoais e ligado ao IP **externo** da VM Scheduler através da porta 50051. Ver `CLIENTE_LOCAL_WINDOWS.md`. A eleição, o failover, o state transfer e os restantes checkpoints devem ser demonstrados e registados separadamente.

## 1. Preparar o RabbitMQ (executar apenas na VM1)

Criar um utilizador dedicado, sem colocar a palavra-passe no histórico do terminal:

```bash
read -rsp "Password forte para tp2: " RABBITMQ_PASSWORD
echo
sudo rabbitmqctl add_user tp2 "$RABBITMQ_PASSWORD"
sudo rabbitmqctl set_permissions -p / tp2 '.*' '.*' '.*'
unset RABBITMQ_PASSWORD
sudo rabbitmqctl list_permissions -p /
```

Se o utilizador `tp2` já existir, não executar novamente `add_user`; alterar a palavra-passe com `rabbitmqctl change_password tp2` e voltar a aplicar `set_permissions`.

Usar uma palavra-passe forte, preferencialmente apenas com letras, números, `_` e `-`, para evitar caracteres que necessitem de codificação numa URI AMQP. Não usar `guest` a partir das outras VMs.

## 2. Preparar o URI AMQP (em cada VM, na sessão que vai iniciar processos)

```bash
read -rsp "Password RabbitMQ do utilizador tp2: " RABBITMQ_PASSWORD
echo
export AMQP_URI="amqp://tp2:${RABBITMQ_PASSWORD}@10.142.0.2:5672/%2F"
unset RABBITMQ_PASSWORD
```

O `%2F` identifica o vhost `/`. Não guardar a palavra-passe em ficheiros versionados nem em scripts commitados.

A conectividade TCP a partir da VM2 e VM3 pode ser confirmada com:

```bash
nc -vz 10.142.0.2 5672
```

## 3. Confirmar o Spread

O ficheiro `~/spread.conf` deve ser igual nas três VMs:

```conf
Spread_Segment 10.142.0.2:4803 {
    s1 10.142.0.2
}

Spread_Segment 10.142.0.3:4803 {
    s2 10.142.0.3
}

Spread_Segment 10.142.0.4:4803 {
    s3 10.142.0.4
}

EventLogFile = /tmp/spread.log
```

Iniciar apenas se o daemon ainda não estiver em execução. Executar como utilizador normal, **sem `sudo`**:

VM1:
```bash
spread -n s1 -c ~/spread.conf
```

VM2:
```bash
spread -n s2 -c ~/spread.conf
```

VM3:
```bash
spread -n s3 -c ~/spread.conf
```

Manter cada daemon em execução. Confirmar em cada VM com `pgrep -a spread`. Não iniciar uma segunda instância na mesma VM.

## 4. Distribuir o projeto e os JARs

Na VM1, depois de obter a versão final do projeto:

```bash
cd ~/CronDistribuido_TP2
./gradlew clean build
mkdir -p ~/deploy
cp scheduler/build/libs/scheduler.jar worker/build/libs/worker.jar client/build/libs/client.jar ~/deploy/
sha256sum ~/deploy/*.jar
```

Distribuir a mesma pasta `deploy/` para VM2 e VM3 (por `scp`, SFTP/Bitvise ou outro meio seguro). Confirmar os hashes nas três máquinas; os valores devem coincidir.

Os JARs incluídos neste ZIP estão em `deploy/`. São artefactos já gerados nesta cópia, mas devem ser regenerados após qualquer alteração de código.

## 5. Construir a imagem Docker de tarefas

Executar em cada VM que vai executar Workers:

```bash
cd ~/CronDistribuido_TP2
docker build -t tp2-tasks:1.0 ./tasks
```

Confirmar que `/data` está montado no GlusterFS em cada VM:

```bash
findmnt -T /data
ls -la /data/input
```

Os dados devem estar em `/data/input/sales` e `/data/input/documents`. A imagem Docker deve existir localmente em cada nó com Workers.

## 6. Iniciar os três Schedulers

Antes de iniciar, confirmar que não existem Schedulers antigos:

```bash
pgrep -af 'scheduler.jar|SchedulerMain'
```

Iniciar cada réplica num terminal próprio, depois de definir `AMQP_URI` na sessão:

VM1:
```bash
GRPC_BIND_ADDRESS=0.0.0.0 java -jar ~/deploy/scheduler.jar s1 4803@localhost "$AMQP_URI" 50051
```

VM2:
```bash
GRPC_BIND_ADDRESS=0.0.0.0 java -jar ~/deploy/scheduler.jar s2 4803@localhost "$AMQP_URI" 50051
```

VM3:
```bash
GRPC_BIND_ADDRESS=0.0.0.0 java -jar ~/deploy/scheduler.jar s3 4803@localhost "$AMQP_URI" 50051
```

Esperar pelas mensagens de membership e sincronização. Com três réplicas, a política implementada escolhe o nome lexicograficamente menor como líder (`s1`) e exige quórum de duas réplicas. Apenas a réplica que confirma liderança e quórum deve apresentar `consumidor results ATIVO`.

## 7. Iniciar Workers distribuídos

Em cada VM onde o Worker deve correr, definir `AMQP_URI` e iniciar:

VM1:
```bash
DATA_DIR=/data java -jar ~/deploy/worker.jar worker-vm1 "$AMQP_URI" docker
```

VM2:
```bash
DATA_DIR=/data java -jar ~/deploy/worker.jar worker-vm2 "$AMQP_URI" docker
```

VM3:
```bash
DATA_DIR=/data java -jar ~/deploy/worker.jar worker-vm3 "$AMQP_URI" docker
```

Cada Worker consome as filas `jobs.report`, `jobs.archive` e `jobs.checksum`. O RabbitMQ distribui cada mensagem a um dos Workers disponíveis.

## 8. Ligar o cliente a partir do computador pessoal

**Não usar os IPs privados `10.142.0.2`, `10.142.0.3` ou `10.142.0.4` no computador pessoal.** Esses endereços só são acessíveis dentro da rede privada GCP. Obter o IP externo da VM Scheduler e autorizar o IP público do computador na regra de firewall TCP 50051.

No Windows, a partir da pasta do projeto:

```powershell
java -jar .\deploy\client.jar IP_PUBLICO_DA_VM1:50051
```

Também pode executar `client\run-client.bat`, que pede o endereço. Para Linux/macOS:

```bash
java -jar deploy/client.jar IP_PUBLICO_DA_VM1:50051
```

A variável `SCHEDULER_TARGET` também pode conter `IP_PUBLICO_DA_VM1:50051`. Ver `CLIENTE_LOCAL_WINDOWS.md` para requisitos, firewall e diagnóstico.

Comandos disponíveis no cliente:

```text
registar report 30 /data/input/sales
registar archive 60 /data/input/documents
registar checksum 90 /data/input/documents
tarefas
agora <taskId>
historico <taskId>
sair
```

Para testar outra réplica a partir do computador pessoal, reiniciar o cliente usando o IP **externo** correspondente à VM2 ou VM3 e a porta `50051`.

## 9. Testes de aceitação e evidências

Registar logs e capturas para cada teste:

1. **Membership:** as três réplicas Scheduler entram no grupo Spread `sched`.
2. **Líder único:** apenas uma réplica anuncia liderança e ativa o consumidor `results`.
3. **Registo replicado:** registar uma tarefa através de cada endpoint gRPC e confirmar que todas as réplicas apresentam o mesmo estado.
4. **Execução:** usar `TriggerNow`; confirmar `DISPATCHED` e depois `DONE` ou `FAILED` nas réplicas.
5. **Workers:** confirmar que Workers de nós diferentes recebem jobs.
6. **Failover:** terminar o processo Scheduler líder; confirmar eleição do sucessor, consumidor `results` único e continuidade do serviço.
7. **Quórum:** deixar apenas uma réplica ativa; confirmar que não dispara tarefas nem consome `results`. Repor uma segunda réplica e confirmar recuperação.
8. **State transfer:** iniciar uma réplica depois de já existirem tarefas e execuções; confirmar receção do snapshot.
9. **GlusterFS:** escrever ficheiro de teste num nó e lê-lo nos outros; executar `report`, `archive` e `checksum` e confirmar resultados em `/data/results`.
10. **Reentrega:** terminar um Worker durante uma tarefa longa e confirmar reentrega a outro Worker. Verificar também que não há duas execuções concorrentes a escrever no mesmo diretório de resultado.

## 10. Segurança e limpeza

- Não guardar palavras-passe RabbitMQ em README, scripts, commits ou capturas.
- Não usar a palavra-passe fraca usada durante a configuração inicial; alterá-la antes da demonstração/entrega.
- Não expor as portas de Spread/RabbitMQ à Internet; permitir apenas tráfego entre os IPs privados do cluster e os clientes autorizados.
- Para parar um processo iniciado em primeiro plano, usar `Ctrl+C` no terminal respetivo.
- Não apagar sockets, diretórios ou dados Gluster enquanto os serviços estiverem ativos sem diagnosticar primeiro o estado do serviço.
