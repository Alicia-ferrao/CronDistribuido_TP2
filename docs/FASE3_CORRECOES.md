# Fase 3 — Correções de coordenação Spread/RabbitMQ

## Alterações

1. O `SchedulerMain` já não inicia incondicionalmente um consumidor da fila `results`.
2. O `SchedulerService` ativa o consumidor apenas quando `isLeaderWithQuorum()` é verdadeiro.
3. Ao perder liderança ou quórum, a réplica cancela o consumidor.
4. A confirmação (`basicAck`) de um resultado continua a ocorrer apenas depois do broadcast `FINAL_STATE` pelo Spread. Se a réplica já não for líder/quórum, a mensagem é devolvida à fila (`basicNack` com requeue).
5. O pedido `STATE_REQ` é repetido a cada 2 segundos enquanto a réplica não estiver sincronizada e existir quórum.
6. Qualquer réplica sincronizada pode responder a `STATE_REQ`; não se exige que seja líder. Isto evita bloquear o state transfer quando um novo membro passa a ser o líder por ter o nome mais baixo.
7. O contador local de IDs é recuperado a partir dos IDs das tarefas presentes no snapshot, preservando o formato exigido `nomeDaReplica-contador`.
8. O líder avança `nextK` localmente depois de publicar o job e difundir `DISPATCHED`, evitando republicações causadas apenas por atraso no processamento da mensagem de loopback.

## Verificações efetuadas

- Compilação das quatro classes Scheduler alteradas com `javac` e o JAR existente como classpath: concluída sem erros.
- Compilação Gradle completa: não executada neste ambiente porque o Gradle Wrapper necessita de descarregar Gradle 9.7.1 e o ambiente não tem acesso DNS/rede a `services.gradle.org`.
- Testes de integração Spread/RabbitMQ nas três VMs: por executar.

## Testes de aceitação a executar nas VMs

1. Arrancar as três réplicas e confirmar que apenas a réplica líder com quórum apresenta `consumidor results ATIVO`.
2. Terminar o Scheduler líder e confirmar que a réplica promovida ativa o consumidor e que a réplica antiga deixa de o ter.
3. Deixar apenas uma réplica ativa e confirmar que nenhuma réplica consome `results` nem dispara ocorrências.
4. Arrancar uma réplica nova depois de existirem tarefas e execuções; confirmar `snapshot recebido e aplicado` e validar `ListTasks`/`ListExecutions`.
5. Registar tarefas através de réplicas diferentes e confirmar IDs distintos no formato `sN-contador`.
6. Confirmar que os estados finais chegam a todas as réplicas e que o líder só faz ACK depois do broadcast Spread.
