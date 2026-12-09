package isel.cd.client;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import isel.cd.cron.*;

import java.util.Iterator;
import java.util.Scanner;

/**
 * Painel de consola do cron distribuído (ao estilo do ChatV1 do lab06).
 * Uso: ClientApp [host:porto]
 * Mostra em direto (WatchExecutions) todas as mudanças de estado enquanto se escrevem comandos.
 */
public class ClientApp {

    public static void main(String[] args) {
        String alvo = args.length > 0 ? args[0] : "localhost:50051";
        ManagedChannel channel = ManagedChannelBuilder.forTarget(alvo).usePlaintext().build();
        SchedulerGrpc.SchedulerBlockingStub stub = SchedulerGrpc.newBlockingStub(channel);
        SchedulerGrpc.SchedulerStub async = SchedulerGrpc.newStub(channel);

        // Painel em direto: stream aberto em segundo plano
        async.watchExecutions(Empty.getDefaultInstance(), new StreamObserver<Execution>() {
            public void onNext(Execution e) {
                System.out.println("  >> " + e.getExecId() + " " + e.getState()
                        + (e.getResultPath().isEmpty() ? "" : " " + e.getResultPath())
                        + (e.getError().isEmpty() ? "" : " erro: " + e.getError()));
            }
            public void onError(Throwable t) { System.out.println("  >> watch terminou: " + t.getMessage()); }
            public void onCompleted() {}
        });

        System.out.println("Comandos:");
        System.out.println("  registar <report|archive|checksum> <segundos> <input_dir>");
        System.out.println("  agora <taskId>      | tarefas      | historico <taskId>      | sair");

        Scanner in = new Scanner(System.in);
        while (in.hasNextLine()) {
            String[] p = in.nextLine().trim().split("\\s+");
            try {
                switch (p[0]) {
                    case "registar" -> {
                        TaskDef d = TaskDef.newBuilder().setType(p[1])
                                .setIntervalSeconds(Integer.parseInt(p[2])).setInputDir(p[3]).build();
                        System.out.println("tarefa " + stub.registerTask(d).getId());
                    }
                    case "agora" -> System.out.println("execução " +
                            stub.triggerNow(TaskId.newBuilder().setId(p[1]).build()).getId());
                    case "tarefas" -> {
                        Iterator<TaskDef> it = stub.listTasks(Empty.getDefaultInstance());
                        while (it.hasNext()) {
                            TaskDef t = it.next();
                            System.out.println(t.getId() + " " + t.getType() + " cada " + t.getIntervalSeconds() + "s " + t.getInputDir());
                        }
                    }
                    case "historico" -> {
                        Iterator<Execution> it = stub.listExecutions(TaskId.newBuilder().setId(p[1]).build());
                        while (it.hasNext()) {
                            Execution e = it.next();
                            System.out.println(e.getExecId() + " " + e.getState() + " " + e.getResultPath() + " " + e.getError());
                        }
                    }
                    case "sair" -> { channel.shutdownNow(); return; }
                    case "" -> {}
                    default -> System.out.println("comando desconhecido");
                }
            } catch (StatusRuntimeException e) {
                System.out.println("erro: " + e.getStatus().getDescription());
            } catch (ArrayIndexOutOfBoundsException | NumberFormatException e) {
                System.out.println("argumentos inválidos");
            }
        }
        channel.shutdownNow();
    }
}
