package isel.cd.scheduler;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.MessageProperties;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import isel.cd.cron.*;

import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;

/**
 * Estado (em memória) e implementação do contrato gRPC.
 * Regra de disparo: scheduledTime(k) = t0 + k * interval, k = 1, 2, 3...
 */
public class SchedulerService extends SchedulerGrpc.SchedulerImplBase {

    /** Tarefa registada + o seu relógio (t0 fixo, próximo k por disparar). */
    private static class Task {
        final TaskDef def;
        final long t0;
        long nextK = 1;
        Task(TaskDef def, long t0) { this.def = def; this.t0 = t0; }
        long scheduledTime(long k) { return t0 + k * def.getIntervalSeconds(); }
    }

    private final Channel ch;
    private final Gson gson = new Gson();

    // Todo o estado é protegido por "synchronized (this)"
    private final Map<String, Task> tasks = new LinkedHashMap<>();
    private final Map<String, Execution> executions = new LinkedHashMap<>();
    private final List<StreamObserver<Execution>> watchers = new CopyOnWriteArrayList<>();
    private int nextTaskNumber = 1;

    public SchedulerService(Channel ch) { this.ch = ch; }

    public void start() {
        ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
        timer.scheduleAtFixedRate(this::tick, 1, 1, TimeUnit.SECONDS);
    }

    // ---------------------------------------------------------------- disparo

    private synchronized void tick() {
        try {
            long now = System.currentTimeMillis() / 1000;
            for (Task t : tasks.values()) {
                // recupera ocorrências em atraso: dispara todas com scheduledTime <= agora
                while (t.scheduledTime(t.nextK) <= now) {
                    dispatch(t.def, t.scheduledTime(t.nextK));
                    t.nextK++;
                }
            }
        } catch (Exception e) {
            e.printStackTrace();   // o timer não pode morrer por causa de uma exceção
        }
    }

    /** Cria a execução (DISPATCHED) e publica o job no RabbitMQ. */
    private Execution dispatch(TaskDef def, long scheduledTime) throws Exception {
        String execId = def.getId() + "-" + scheduledTime;

        JsonObject job = new JsonObject();
        job.addProperty("exec_id", execId);
        job.addProperty("task_id", def.getId());
        job.addProperty("type", def.getType());
        job.addProperty("scheduled_time", scheduledTime);
        job.addProperty("input_dir", def.getInputDir());

        // mensagem persistente numa fila durável: o job não se perde
        ch.basicPublish(Topology.JOBS, def.getType(), MessageProperties.PERSISTENT_TEXT_PLAIN,
                gson.toJson(job).getBytes(StandardCharsets.UTF_8));

        Execution e = Execution.newBuilder()
                .setExecId(execId).setTaskId(def.getId())
                .setScheduledTime(scheduledTime).setState("DISPATCHED").build();
        executions.put(execId, e);
        notifyWatchers(e);
        System.out.println("[scheduler] job enviado: " + execId + " (" + def.getType() + ")");
        return e;
    }

    // ---------------------------------------------------------------- resultados

    /** Mensagem da fila "results". Idempotente: o mesmo estado pode chegar repetido. */
    public synchronized void onResult(String json) {
        JsonObject r = gson.fromJson(json, JsonObject.class);
        String execId = r.get("exec_id").getAsString();
        Execution atual = executions.get(execId);
        if (atual == null) {
            System.out.println("[scheduler] resultado de execução desconhecida: " + execId);
            return;
        }
        Execution novo = atual.toBuilder()
                .setState(r.get("state").getAsString())
                .setResultPath(str(r, "result_path"))
                .setError(str(r, "error"))
                .build();
        if (novo.equals(atual)) return;          // duplicado: nada a fazer
        executions.put(execId, novo);
        notifyWatchers(novo);
        System.out.println("[scheduler] " + execId + " -> " + novo.getState() + " (" + str(r, "worker") + ")");
    }

    private static String str(JsonObject o, String k) {
        return o.has(k) && !o.get(k).isJsonNull() ? o.get(k).getAsString() : "";
    }

    private void notifyWatchers(Execution e) {
        for (StreamObserver<Execution> w : watchers) {
            try {
                synchronized (w) { w.onNext(e); }
            } catch (Exception ex) {
                watchers.remove(w);              // cliente desligou-se
            }
        }
    }

    // ---------------------------------------------------------------- gRPC

    @Override
    public synchronized void registerTask(TaskDef req, StreamObserver<TaskId> out) {
        if (!Arrays.asList(Topology.TYPES).contains(req.getType()) || req.getIntervalSeconds() <= 0) {
            out.onError(Status.INVALID_ARGUMENT.withDescription("tipo inválido ou intervalo <= 0").asRuntimeException());
            return;
        }
        String id = "t" + (nextTaskNumber++);
        long t0 = System.currentTimeMillis() / 1000;
        tasks.put(id, new Task(req.toBuilder().setId(id).build(), t0));
        System.out.println("[scheduler] tarefa registada: " + id + " " + req.getType() + " cada " + req.getIntervalSeconds() + "s");
        out.onNext(TaskId.newBuilder().setId(id).build());
        out.onCompleted();
    }

    @Override
    public synchronized void triggerNow(TaskId req, StreamObserver<ExecId> out) {
        Task t = tasks.get(req.getId());
        if (t == null) {
            out.onError(Status.NOT_FOUND.withDescription("tarefa inexistente").asRuntimeException());
            return;
        }
        try {
            Execution e = dispatch(t.def, System.currentTimeMillis() / 1000);   // não mexe em nextK
            out.onNext(ExecId.newBuilder().setId(e.getExecId()).build());
            out.onCompleted();
        } catch (Exception ex) {
            out.onError(Status.INTERNAL.withDescription(ex.getMessage()).asRuntimeException());
        }
    }

    @Override
    public synchronized void listTasks(Empty req, StreamObserver<TaskDef> out) {
        for (Task t : tasks.values()) out.onNext(t.def);
        out.onCompleted();
    }

    @Override
    public synchronized void listExecutions(TaskId req, StreamObserver<Execution> out) {
        for (Execution e : executions.values())
            if (e.getTaskId().equals(req.getId())) out.onNext(e);
        out.onCompleted();
    }

    @Override
    public void watchExecutions(Empty req, StreamObserver<Execution> out) {
        watchers.add(out);   // fica aberto; é removido quando um envio falhar
    }
}
