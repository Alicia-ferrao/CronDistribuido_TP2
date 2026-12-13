# Registo de validação local — 13/12/2026

Este registo distingue as verificações realizadas no pacote de código da validação de integração que depende da infraestrutura GCP e dos computadores pessoais.

## Verificações concluídas nesta cópia

| Verificação | Resultado |
|---|---|
| Compilação dos fontes Java `client`, `scheduler` e `worker` com JDK 21 (`javac --release 21`) contra as dependências empacotadas | Sucesso |
| Arranque do cliente com `java -jar deploy/client.jar --help` | Sucesso |
| Criação de canal gRPC pelo cliente após corrigir os descritores `ServiceLoader` de LoadBalancer e NameResolver | Sucesso; canal criado e estado inicial `IDLE` |
| Arranque de um servidor Netty gRPC de teste com bind `0.0.0.0` | Sucesso |
| Atualização das classes compiladas nos JARs `client.jar`, `scheduler.jar` e `worker.jar` | Concluída |
| Verificação de `deploy/SHA256SUMS` para os quatro JARs | Todos os hashes OK |
| Execução direta das tarefas Python `report`, `archive` e `checksum` sobre os dados incluídos | Sucesso |
| Validação do conteúdo TAR.GZ | 11 membros lidos com sucesso |
| Verificação `sha256sum -c` dos três ficheiros de vendas | Três ficheiros OK |
| Limpeza da documentação de rascunho inicial e inclusão do guia do cliente local | Concluída |

## Limitação do build Gradle

O comando `./gradlew clean build --no-daemon` foi tentado, mas não concluiu porque o ambiente não conseguiu resolver `services.gradle.org` (`UnknownHostException`). Assim, não se declara um build Gradle integral nem a execução da suite JUnit nesta preparação. A compilação Java isolada dos três módulos e os testes acima não substituem o build Gradle completo.

## Validações ainda necessárias na infraestrutura real

1. Executar `./gradlew clean test build` num ambiente com acesso à distribuição Gradle 9.7.1 e confirmar `BUILD SUCCESSFUL`.
2. Iniciar o Scheduler atualizado na VM GCP e confirmar `gRPC em 0.0.0.0:50051`.
3. Criar uma regra de firewall GCP TCP/50051 restrita aos IPs públicos dos computadores do grupo; não expor RabbitMQ, Spread ou GlusterFS à Internet.
4. Executar o `client.jar` num computador pessoal Windows e confirmar a ligação ao IP externo da VM Scheduler, registo de tarefa, `TriggerNow` e `WatchExecutions`.
5. Cumprir os checkpoints de demonstração do guião: jobs pendentes sem Workers, arranque de três Workers, estado `FAILED`, failover do líder, sincronização após reinício e ausência de diretórios duplicados por `execId`.
6. Se for apresentado como capacidade validada, executar e registar a falha de brick e o respetivo heal GlusterFS.

## Observação de rede

Os endereços `10.142.0.2`, `10.142.0.3` e `10.142.0.4` são endereços privados da VPC e servem para comunicação entre VMs. O computador pessoal deve ligar-se ao endereço IP externo ou DNS da VM, na porta TCP 50051. O cliente usa gRPC plaintext nesta versão; por isso, a regra de firewall deve ser limitada às origens autorizadas e removida/restringida após a demonstração.
