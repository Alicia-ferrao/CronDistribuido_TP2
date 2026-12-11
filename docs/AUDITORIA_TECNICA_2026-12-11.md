# Auditoria técnica — CronDistribuido_TP2

Data: 11-12-2026

## Âmbito

Auditoria estática do projeto consolidado, compilação Java isolada das fontes existentes e execução direta dos três scripts Python de tarefas. A auditoria usa o enunciado de fases incluído em `docs/cron-distribuido-fases-fase-1-2-3.md` e o guião oficial de apresentação.

## Verificações concluídas neste ambiente

- Fontes Java de `scheduler`, `worker` e `client` compiladas com JDK 21 e `javac -Xlint:all`, usando os JARs executáveis existentes como classpath: sem erros nem avisos.
- Classes atuais do Scheduler incorporadas em `dist/scheduler.jar` e comparadas byte a byte com as classes acabadas de compilar.
- Tarefa `report` executada sobre os dados fornecidos: 3 CSV, 150 linhas, 6 produtos; gerou `report.csv` e `summary.json`.
- Tarefa `archive` executada sobre os documentos fornecidos: 11 ficheiros; gerou arquivo `.tar.gz` e `summary.json`.
- Tarefa `checksum` executada sobre os documentos fornecidos: 11 ficheiros; gerou `SHA256SUMS` e `summary.json`.
- Opção `--fail` testada: terminou com código de saída 1, como esperado.
- Os JARs incluem `Main-Class` para Client, Scheduler e Worker.

## Correções aplicadas nesta revisão

1. O Scheduler passou a utilizar um canal RabbitMQ dedicado ao consumo de `results`, separado do canal de publicação.
2. Quando uma réplica perde liderança/quórum, cancela o consumidor e fecha o canal dedicado. O fecho do canal permite ao RabbitMQ reencaminhar mensagens ainda não confirmadas para o novo líder; `basic.cancel` isolado não garante esse requeue.
3. O ACK do resultado continua a ocorrer apenas depois do multicast Spread `SAFE` do estado final.
4. `RegisterTask` aguarda até cinco segundos pela aplicação local da mensagem ordenada pelo Spread antes de confirmar o ID ao cliente, evitando a corrida imediata com `ListTasks` ou `TriggerNow`.
5. `WatchExecutions` remove o observador quando o cliente cancela o stream.

## Não validado neste ambiente

- Build Gradle integral (`./gradlew clean build`): não executado porque a distribuição configurada no Wrapper não está disponível na cache local e este ambiente não conseguiu descarregá-la.
- Docker: o executável Docker não está instalado neste ambiente; a imagem `tp2-tasks:1.0` e a integração real Worker/Docker têm de ser testadas nas VMs.
- RabbitMQ e Spread em execução: não existem serviços de integração disponíveis neste ambiente; eleição, quórum, state transfer, failover e reentrega têm de ser testados nas três VMs.
- GlusterFS: a validação de montagem e leitura/escrita cruzada foi observada nas VMs durante a sessão, mas a falha de brick, heal e execução distribuída de Workers ainda precisam de evidência.

## Riscos ainda a testar/corrigir se reproduzidos

- Uma falha do líder entre a publicação do job e o multicast `DISPATCHED` pode produzir a mesma ocorrência mais do que uma vez. O enunciado aceita a reexecução com o mesmo `execId` e diretoria determinística; a demonstração deve confirmar que não ficam resultados duplicados.
- Na fase 4, um contentor Docker que continue ativo numa VM depois de o processo Worker terminar pode concorrer com a reentrega noutra VM. O `docker rm -f` local não consegue remover contentores de outro daemon Docker. Este cenário deve ser testado com tarefa longa e, se ocorrer concorrência de escrita, exige coordenação de execução entre VMs.
- O teste de `WatchExecutions` deve incluir cancelamento do cliente e alterações de estado posteriores.

## Conclusão

O código-fonte Java compila isoladamente e as três tarefas Python foram executadas com sucesso. A fase 3 recebeu correções no ciclo de consumo RabbitMQ e na confirmação do registo. O projeto ainda não pode ser declarado integralmente validado nem pronto para entrega enquanto não forem executados os testes de integração nas três VMs e o build Gradle completo.


## Revisão do pacote ZIP (11-12-2026)

- Os três JARs em `deploy/` têm `Main-Class` correto: `SchedulerMain`, `WorkerMain` e `ClientApp`.
- Os JARs em `deploy/` foram comparados byte a byte com os artefactos correspondentes em `scheduler/build/libs`, `worker/build/libs` e `client/build/libs` desta cópia; os três pares coincidem.
- Foi removida a duplicação da pasta `dist/` no pacote de distribuição. A pasta `deploy/` é a localização única dos JARs incluídos.
- A documentação operacional foi consolidada em `docs/OPERACAO_3_VMS.md`, usando os IPs privados observados, o grupo Spread `sched`, o broker RabbitMQ na VM1 e o ponto de montagem `/data`.
- Os exemplos operacionais passaram a usar um URI AMQP fornecido em variável de ambiente e o utilizador dedicado `tp2`, em vez de sugerirem `guest` para ligações remotas.
- O ZIP de distribuição não inclui `.git`, caches Gradle/IDE nem diretórios `build/`; esses elementos não fazem parte do código-fonte necessário para reconstruir o projeto.
- Não foi feita alteração à lógica Java nesta revisão: os riscos de failover/reentrega e concorrência de contentores permanecem explicitamente como testes de aceitação, não como problemas já corrigidos.
- Esta revisão de empacotamento não substitui a execução de `./gradlew clean build` e dos testes integrados nas três VMs.
