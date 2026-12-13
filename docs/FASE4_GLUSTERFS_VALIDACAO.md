# Fase 4 — Armazenamento partilhado com GlusterFS (3 VMs)

## Objetivo

Disponibilizar a mesma árvore de ficheiros em `/data` nas três VMs, para que qualquer Worker possa ler os dados de entrada e escrever resultados sem depender do disco local de uma máquina.

## Topologia observada no ambiente

| Nó | Hostname observado | IP privado |
|---|---|---:|
| VM1 | `ubuntu20lts-us-east1` | `10.142.0.2` |
| VM2 | `ubuntu20lts-us-east1-2` | `10.142.0.3` |
| VM3 | `ubuntu20lts-us-east-3` | `10.142.0.4` |

O volume GlusterFS chama-se `tp2vol`, é do tipo `Replicate` e foi apresentado pelo Gluster como `1 x 3 = 3` bricks, com transporte TCP. Os bricks observados foram `10.142.0.4:/bricks/tp2vol`, `10.142.0.2:/bricks/tp2vol` e `10.142.0.3:/bricks/tp2vol`.

> Nota: a ordem apresentada por `gluster volume status` não define a numeração VM1/VM2/VM3.

## Estado validado no terminal

Foram observados:
- `gluster volume status tp2vol`: volume `Started`, três bricks online e sem tarefas de volume ativas.
- Nas três VMs, `/data` foi montado como GlusterFS.
- `findmnt -T /data` e `df -hT /data` identificaram o volume partilhado.
- Ficheiros de teste criados numa VM foram lidos noutras VMs, incluindo `teste-vm2.txt` e `teste-vm3.txt`.
- Foi resolvido o problema inicial de permissões de escrita em `/data`.

Na sessão integrada de 12/12/2026, para além da montagem e partilha de ficheiros, foram observados Workers identificados por nó e a execução dos três tipos de tarefa. Foram inspecionados resultados sob `/data/results`: `report.csv` e `summary.json` para `report`, `documents.tar.gz` e `summary.json` para `archive`, e `SHA256SUMS` e `summary.json` para `checksum`. A listagem RabbitMQ mostrou três consumidores nas filas de jobs quando os três Workers estavam ativos. Esta evidência demonstra execução funcional com o armazenamento partilhado; não substitui os ensaios de interrupção de Worker/reentrega, falha de brick e recuperação/heal.

## Verificações a executar em cada VM

```bash
hostname
findmnt -T /data
df -hT /data
```

Na VM1 (nó Gluster principal observado, `10.142.0.2`):

```bash
sudo gluster volume info tp2vol
sudo gluster volume status tp2vol
sudo gluster volume heal tp2vol info
```

## Teste de escrita/leitura entre nós

Executar na VM1:

```bash
echo "TESTE-GLUSTER-VM1" | sudo tee /data/validacao-vm1.txt
```

Executar na VM2:

```bash
cat /data/validacao-vm1.txt
echo "TESTE-GLUSTER-VM2" | sudo tee /data/validacao-vm2.txt
```

Executar na VM3:

```bash
cat /data/validacao-vm1.txt
cat /data/validacao-vm2.txt
echo "TESTE-GLUSTER-VM3" | sudo tee /data/validacao-vm3.txt
```

Voltar à VM1 e confirmar:

```bash
cat /data/validacao-vm2.txt
cat /data/validacao-vm3.txt
```

O teste só é considerado concluído quando os conteúdos escritos num nó são lidos nos outros dois.

## Montagem persistente

A entrada de `/etc/fstab` deve apontar para o endereço privado do servidor Gluster acessível a partir da VM. No ambiente observado, usar o IP privado da VM1 (`10.142.0.2`) como origem nas três VMs:

```fstab
10.142.0.2:/tp2vol /data glusterfs defaults,_netdev 0 0
```

Antes de alterar `fstab`, confirmar que a linha atual não duplica a montagem:

```bash
grep -nE 'glusterfs|/data' /etc/fstab
```

Depois de corrigir a linha, validar sem reiniciar:

```bash
sudo mount -a
findmnt -T /data
```

Não usar `localhost:/tp2vol` nas VMs que não executam o serviço Gluster localmente.

## Preparação dos dados

Na VM1, extrair os dados fornecidos para o ponto de montagem:

```bash
sudo unzip -o data.zip -d /data
find /data/input -maxdepth 2 -type f | head
```

Confirmar a visibilidade dos mesmos ficheiros na VM2 e VM3:

```bash
ls -la /data/input
```

## Execução distribuída dos Workers

Depois de construir a imagem `tp2-tasks:1.0` em cada VM que executará Workers, iniciar pelo menos um Worker em cada nó. Todos devem usar o mesmo RabbitMQ e o mesmo `/data` partilhado.

Exemplo (definir previamente `AMQP_URI` com o utilizador dedicado `tp2`; não usar `guest` em ligações remotas):

```bash
DATA_DIR=/data java -jar worker.jar worker-vm1 "$AMQP_URI" docker
```

Na VM2 e VM3, alterar apenas o identificador do Worker. `IP_RABBITMQ` é um marcador e deve ser substituído pelo endereço privado real do broker; não o executar literalmente.

## Testes de aceitação da fase 4

1. Confirmar `/data` montado nas três VMs.
2. Confirmar leitura cruzada dos ficheiros de teste.
3. Confirmar que `/data/input/...` é igual nas três VMs.
4. Executar uma tarefa `report`, `archive` e `checksum`.
5. Confirmar que `results/<taskId>/<scheduledTime>/` fica visível nas três VMs.
6. Com uma tarefa longa em execução, terminar o Worker de uma VM e confirmar que o RabbitMQ reentrega o job a outro Worker.
7. Confirmar a saúde do volume após a falha simulada e executar `gluster volume heal tp2vol info`.

## Limites da validação atual

A evidência recolhida confirma a criação do volume replicado, o estado `Started`, a montagem em `/data` nas três VMs, a leitura cruzada de ficheiros, a presença de três consumidores RabbitMQ quando os três Workers estavam ativos e a produção dos três tipos de artefacto sob `/data/results`. Não ficou demonstrado um teste controlado de falha de brick seguido de recuperação/heal. A prova de ausência de diretórios duplicados por `execId` deve ser recolhida através de listagem e contagem explícita antes de ser declarada concluída.
