# Revisão técnica do TP2 — 11-12-2026

## Correções aplicadas nesta cópia de revisão

1. `ElectionPolicy.extractReplicaName()` passou a interpretar a representação observada no Spread (`#user#privateName`), extraindo o nome privado da réplica. Exemplo: `#u1#s1` -> `s1`.
2. O teste unitário de extração foi atualizado para incluir os nomes observados no laboratório (`#u1#s1`, `#u2#s2`, `#u3#s3`).
3. `SchedulerMain` deixou de imprimir o URI AMQP completo no log, evitando expor a palavra-passe RabbitMQ na consola.
4. O `deploy/scheduler.jar` foi atualizado com as classes Java compiladas desta cópia, incluindo a correção da eleição.

## Verificações efetuadas

- Fontes Java de Scheduler, Worker e Client compiladas com JDK 21 e `javac -Xlint:all`: sem erros ou avisos.
- Teste direto da política de eleição: `#u1#s1` -> `s1`; líder `s1`; quórum com 3/3 e 2/3 membros; sem quórum com 1/3.
- Tarefa `report`: sucesso, 3 CSV, 150 linhas, 6 produtos.
- Tarefa `archive`: sucesso, 11 ficheiros.
- Tarefa `checksum`: sucesso, 11 ficheiros.
- Falha por diretório de entrada inexistente: código de saída 1.
- Falha simulada com `--fail`: código de saída 1.
- Manifestos dos três JARs confirmam os `Main-Class` esperados.

## O que ainda não está validado

- `./gradlew clean test`: não foi possível executar neste ambiente porque o Wrapper necessita de descarregar Gradle 9.7.1 e a resolução DNS para `services.gradle.org` falhou.
- Testes JUnit através do Gradle: por executar num ambiente com acesso à distribuição Gradle.
- Construção e execução da imagem Docker: Docker não está disponível neste ambiente.
- Integração real Scheduler Java + Spread + RabbitMQ nas três VMs: por executar. A evidência atual do `spuser` valida membership do middleware, mas não valida ainda a eleição feita pela aplicação Java.
- Failover do Scheduler, state transfer, reentrega e execução dos três Workers sobre GlusterFS: por demonstrar nas VMs.
- Na fase 4, se um Worker morrer enquanto o contentor Docker continua ativo noutra VM, o Worker que recebe a reentrega não consegue remover um contentor do daemon Docker remoto. É necessário testar este cenário e garantir que não há duas execuções concorrentes a escrever na mesma diretoria partilhada.

## Conclusão

A base do projeto está implementada e os componentes Java compilam isoladamente. As tarefas Python passam os testes funcionais locais. A correção da extração do nome Spread é obrigatória para que a eleição reconheça `s1`, `s2` e `s3`.

O projeto ainda não deve ser declarado integralmente conforme nem pronto para entrega até concluir o build Gradle e os testes de integração nas três VMs, especialmente eleição, failover, state transfer, execução Docker distribuída e recuperação do GlusterFS.
