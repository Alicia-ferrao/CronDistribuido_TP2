package isel.cd.client;

import java.net.InetSocketAddress;

import io.grpc.ManagedChannel;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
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
        String alvo = args.length > 0
                ? args[0].trim()
                : System.getenv().getOrDefault("SCHEDULER_TARGET", "localhost:50051").trim();

        if (alvo.isEmpty() || alvo.equalsIgnoreCase("--help") || alvo.equalsIgnoreCase("-h")) {
            System.out.println("Uso: java -jar client.jar <host:porto>");
            System.out.println("Ou definir SCHEDULER_TARGET (ex.: 203.0.113.10:50051).");
            return;
        }

        final String host;
        final int port;
        try {
            String parsedHost;
            String parsedPort;
            if (alvo.startsWith("[")) {
                int end = alvo.indexOf(']');
                if (end < 0 || end + 1 >= alvo.length() || alvo.charAt(end + 1) != ':') {
                    throw new IllegalArgumentException("IPv6 deve usar o formato [endereco]:porto");
                }
                parsedHost = alvo.substring(1, end);
                parsedPort = alvo.substring(end + 2);
            } else {
                int separator = alvo.lastIndexOf(':');
                if (separator <= 0 || separator == alvo.length() - 1) {
                    throw new IllegalArgumentException("Use o formato host:porto, por exemplo 203.0.113.10:50051");
                }
                parsedHost = alvo.substring(0, separator);
                parsedPort = alvo.substring(separator + 1);
            }
            host = parsedHost;
            port = Integer.parseInt(parsedPort);
            if (port < 1 || port > 65535) throw new IllegalArgumentException("Porto fora do intervalo 1-65535");
        } catch (RuntimeException e) {
            System.err.println("Destino gRPC inválido: " + e.getMessage());
            System.err.println("Exemplo: java -jar client.jar 203.0.113.10:50051");
            return;
        }

        System.out.println("A ligar ao Scheduler em " + alvo + " ...");
        ManagedChannel channel = NettyChannelBuilder
                .forAddress(new InetSocketAddress(host, port))
                .usePlaintext()
                .build();
        SchedulerGrpc.SchedulerBlockingStub stub = SchedulerGrpc.newBlockingStub(channel);
        SchedulerGrpc.SchedulerStub async = SchedulerGrpc.newStub(channel);

        // Painel em direto: stream aberto em segundo plano
        async.watchExecutions(Empty.getDefaultInstance(), new StreamObserver<Execution>() {
            public void onNext(Execution e) {
                System.out.println("  >> " + e.getExecId() + " " + e.getState()
                        + (e.getResultPath().isEmpty() ? "" : " " + e.getResultPath())
                        + (e.getError().isEmpty() ? "" : " erro: " + e.getError()));
            }
            public void onError(Throwable t) { System.err.println("  >> notificações em direto indisponíveis: " + t.getMessage()); }
            public void onCompleted() { System.out.println("  >> fluxo de notificações terminado."); }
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
                    case "ajuda", "help" -> {
                        System.out.println("registar <report|archive|checksum> <segundos> <input_dir>");
                        System.out.println("agora <taskId> | tarefas | historico <taskId> | sair");
                    }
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
