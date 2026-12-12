package isel.cd.scheduler;

import com.google.gson.*;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.MessageProperties;
import com.rabbitmq.client.DeliverCallback;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import io.grpc.stub.ServerCallStreamObserver;
import isel.cd.cron.*;

import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;

public class SchedulerService extends SchedulerGrpc.SchedulerImplBase
        implements SpreadCoordinator.Listener {

    private static class Task {
        final TaskDef def;
        final long t0;
        long nextK;

        Task(TaskDef def, long t0, long nextK) {
            this.def = def;
            this.t0 = t0;
            this.nextK = nextK;
        }

        long scheduledTime(long k) {
            return t0 + k * def.getIntervalSeconds();
        }
    }

<<<<<<< HEAD
    private final Connection rabbitConnection;
    private final Channel rabbitCh; // canal de publicação/declaração; não é usado para consumir results
    private Channel resultsConsumerChannel;
=======
    private final Channel publisherCh;
    private final Channel consumerCh;
    private String resultsConsumerTag = null;
>>>>>>> f750e8b (Finaliza melhorias de fiabilidade e canais RabbitMQ)
    private final Gson gson = new Gson();
    private SpreadCoordinator spread;

    private final Map<String, Task> tasks = new LinkedHashMap<>();
    private final Map<String, Execution> executions = new LinkedHashMap<>();
    private final List<StreamObserver<Execution>> watchers = new CopyOnWriteArrayList<>();

    private int localTaskCounter = 0;
    private boolean hasQuorum = false;
    private String currentLeader = null;
    private boolean stateSynced = false;
    private long lastStateRequestMillis = 0L;
    private String resultsConsumerTag = null;
    private static final long STATE_REQUEST_RETRY_MILLIS = 2_000L;

<<<<<<< HEAD
    public SchedulerService(Connection rabbitConnection, Channel rabbitCh) {
        this.rabbitConnection = Objects.requireNonNull(rabbitConnection, "rabbitConnection");
        this.rabbitCh = Objects.requireNonNull(rabbitCh, "rabbitCh");
=======
    public SchedulerService(Channel publisherCh, Channel consumerCh) {
        this.publisherCh = publisherCh;
        this.consumerCh = consumerCh;
>>>>>>> f750e8b (Finaliza melhorias de fiabilidade e canais RabbitMQ)
    }

    public void setSpread(SpreadCoordinator spread) {
        this.spread = spread;
    }

    public synchronized boolean isLeaderWithQuorum() {
        return stateSynced && hasQuorum && spread != null
                && spread.getReplicaName().equals(currentLeader);
    }

    public void start() {
        ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "scheduler-maintenance-" +
                    (spread == null ? "unknown" : spread.getReplicaName()));
            t.setDaemon(true);
            return t;
        });
        timer.scheduleAtFixedRate(this::maintenance, 1, 1, TimeUnit.SECONDS);
    }

    /** Executa tarefas periódicas e recupera pedidos de state transfer perdidos. */
    private void maintenance() {
        try {
            synchronized (this) {
                requestStateIfNeeded();
                reconcileResultsConsumer();
            }
            tick();
        } catch (Exception e) {
            System.err.println("[scheduler] erro na manutenção: " + e.getMessage());
            e.printStackTrace();
        }
    }

    @Override
    public synchronized void onMembershipChanged(boolean quorum, String leader, List<String> members, boolean isNewJoiner) {
        boolean wasLeader = isLeaderWithQuorum();
        this.hasQuorum = quorum;
        this.currentLeader = leader;

        System.out.println("[spread] vista=" + members + " quorum=" + hasQuorum + " lider=" + currentLeader);

        if (!stateSynced && members.size() == 1 && members.contains(spread.getReplicaName())) {
            // Primeiro membro: não existe ainda outra réplica de onde obter estado.
            stateSynced = true;
            System.out.println("[state] primeira réplica do grupo; estado inicial vazio validado.");
        }
        requestStateIfNeeded();
        reconcileResultsConsumer();

        updateResultsConsumer();

        boolean nowLeader = isLeaderWithQuorum();
        if (!wasLeader && nowLeader) {
            System.out.println("[leader] esta réplica (" + spread.getReplicaName() + ") assumiu a liderança com quórum.");
        } else if (wasLeader && !nowLeader) {
            System.out.println("[leader] esta réplica perdeu liderança ou quórum.");
        }
    }

    @Override
    public synchronized void onSpreadMessage(JsonObject msg) {
        String kind = str(msg, "kind");
        switch (kind) {
            case "REGISTER" -> applyRegister(msg);
            case "DISPATCHED" -> applyDispatched(msg);
            case "FINAL_STATE" -> applyFinalState(msg);
            case "TRIGGER" -> {
                if (isLeaderWithQuorum()) {
                    handleTriggerAsLeader(msg);
                }
            }
            case "STATE_REQ" -> {
                // Qualquer membro sincronizado pode fornecer o snapshot. Isto evita
                // deadlock quando um novo membro passa a ser líder pela regra do menor nome.
                if (stateSynced && spread != null) {
                    sendStateSnapshot(str(msg, "requester"));
                }
            }
            case "STATE_SNAP" -> {
                if (!stateSynced && str(msg, "target").equals(spread.getReplicaName())) {
                    applyStateSnapshot(msg);
                }
            }
            default -> System.out.println("[spread] mensagem desconhecida: " + kind);
        }
    }

    private void requestStateIfNeeded() {
        if (stateSynced || spread == null || !hasQuorum) return;
        long now = System.currentTimeMillis();
        if (now - lastStateRequestMillis < STATE_REQUEST_RETRY_MILLIS) return;

        JsonObject req = new JsonObject();
        req.addProperty("kind", "STATE_REQ");
        req.addProperty("requester", spread.getReplicaName());
        spread.broadcast(req);
        lastStateRequestMillis = now;
        System.out.println("[state] pedido de state transfer enviado; aguarda snapshot.");
    }

    /** Mantém um canal de consumo dedicado apenas na réplica líder com quórum.
     * Fechar esse canal ao perder liderança devolve ao RabbitMQ qualquer mensagem
     * ainda não confirmada, permitindo que o novo líder a receba.
     */
    private void reconcileResultsConsumer() {
        boolean shouldConsume = isLeaderWithQuorum();
        try {
            if (shouldConsume && (resultsConsumerChannel == null || !resultsConsumerChannel.isOpen())) {
                Channel consumerChannel = rabbitConnection.createChannel();
                consumerChannel.basicQos(1);
                resultsConsumerChannel = consumerChannel;
                resultsConsumerTag = consumerChannel.basicConsume(Topology.RESULTS, false,
                        (consumerTag, delivery) -> {
                            try {
                                onResultFromRabbit(
                                        new String(delivery.getBody(), StandardCharsets.UTF_8),
                                        delivery.getEnvelope().getDeliveryTag(), consumerChannel);
                            } catch (Exception e) {
                                System.err.println("[rabbit] erro ao processar resultado: " + e.getMessage());
                                e.printStackTrace();
                                try {
                                    if (consumerChannel.isOpen()) {
                                        consumerChannel.basicNack(delivery.getEnvelope().getDeliveryTag(), false, true);
                                    }
                                } catch (Exception nackError) {
                                    System.err.println("[rabbit] não foi possível devolver resultado à fila: " + nackError.getMessage());
                                }
                            }
                        }, consumerTag -> {
                            synchronized (SchedulerService.this) {
                                if (consumerChannel == resultsConsumerChannel && consumerTag.equals(resultsConsumerTag)) {
                                    resultsConsumerTag = null;
                                }
                            }
                        });
                System.out.println("[rabbit] consumidor results ATIVO nesta réplica líder.");
            } else if (!shouldConsume && resultsConsumerChannel != null) {
                Channel oldChannel = resultsConsumerChannel;
                String oldTag = resultsConsumerTag;
                resultsConsumerChannel = null;
                resultsConsumerTag = null;
                try {
                    if (oldChannel.isOpen()) {
                        if (oldTag != null) oldChannel.basicCancel(oldTag);
                        // Fechar o canal é essencial: basic.cancel, isoladamente,
                        // não reencaminha entregas que ainda estejam unacked.
                        oldChannel.close();
                    }
                } catch (Exception closeError) {
                    System.err.println("[rabbit] erro ao fechar canal antigo de results: " + closeError.getMessage());
                    try { if (oldChannel.isOpen()) oldChannel.abort(); } catch (Exception ignored) { }
                }
                System.out.println("[rabbit] consumidor results CANCELADO; canal fechado para requeue (sem liderança/quórum).");
            }
        } catch (Exception e) {
            System.err.println("[rabbit] falha ao ajustar consumidor results: " + e.getMessage());
            e.printStackTrace();
            Channel failedChannel = resultsConsumerChannel;
            resultsConsumerChannel = null;
            resultsConsumerTag = null;
            try { if (failedChannel != null && failedChannel.isOpen()) failedChannel.abort(); } catch (Exception ignored) { }
        }
    }

    private void applyRegister(JsonObject msg) {
        String id = str(msg, "task_id");
        if (tasks.containsKey(id)) return;
        long t0 = msg.get("t0").getAsLong();
        TaskDef def = TaskDef.newBuilder()
                .setId(id)
                .setType(str(msg, "type"))
                .setIntervalSeconds(msg.get("interval_seconds").getAsInt())
                .setInputDir(str(msg, "input_dir"))
                .build();
        tasks.put(id, new Task(def, t0, 1L));
        updateLocalTaskCounter(id);
        System.out.println("[state] REGISTER aplicado: " + id + " (t0=" + t0 + ")");
        notifyAll();
    }

    private void updateLocalTaskCounter(String taskId) {
        if (spread == null) return;
        String prefix = spread.getReplicaName() + "-";
        if (!taskId.startsWith(prefix)) return;
        try {
            int value = Integer.parseInt(taskId.substring(prefix.length()));
            localTaskCounter = Math.max(localTaskCounter, value);
        } catch (NumberFormatException ignored) {
            // IDs antigos ou externos não alteram o contador local.
        }
    }

    private void handleTriggerAsLeader(JsonObject triggerMsg) {
        String taskId = str(triggerMsg, "task_id");
        long scheduledTime = triggerMsg.get("scheduled_time").getAsLong();
        Task t = tasks.get(taskId);
        if (t == null) return;
        try {
            publishJobAndBroadcastDispatched(t.def, scheduledTime, false);
        } catch (Exception e) {
            System.err.println("[leader] erro ao publicar job de TRIGGER: " + e.getMessage());
        }
    }

    private void applyDispatched(JsonObject msg) {
        String execId = str(msg, "exec_id");
        String taskId = str(msg, "task_id");
        long scheduledTime = msg.get("scheduled_time").getAsLong();
        boolean periodic = msg.has("periodic") && msg.get("periodic").getAsBoolean();

        Execution e = executions.get(execId);
        if (e == null) {
            e = Execution.newBuilder()
                    .setExecId(execId)
                    .setTaskId(taskId)
                    .setScheduledTime(scheduledTime)
                    .setState("DISPATCHED")
                    .build();
            executions.put(execId, e);
            notifyWatchers(e);
        }

        if (periodic) {
            Task t = tasks.get(taskId);
            if (t != null && t.scheduledTime(t.nextK) == scheduledTime) {
                t.nextK++;
            }
        }
        System.out.println("[state] DISPATCHED aplicado: " + execId + " (periodic=" + periodic + ")");
    }

    private void applyFinalState(JsonObject msg) {
        String execId = str(msg, "exec_id");
        Execution atual = executions.get(execId);
        if (atual == null) {
            // O Worker pode terminar antes de a mensagem DISPATCHED chegar por Spread.
            // Criar a execução a partir dos metadados do resultado evita perder o estado final.
            String taskId = str(msg, "task_id");
            long scheduledTime = msg.has("scheduled_time")
                    ? msg.get("scheduled_time").getAsLong() : 0L;
            if (taskId.isBlank()) {
                System.err.println("[state] resultado sem task_id; não é possível reconstruir " + execId);
                return;
            }
            atual = Execution.newBuilder()
                    .setExecId(execId)
                    .setTaskId(taskId)
                    .setScheduledTime(scheduledTime)
                    .setState("DISPATCHED")
                    .build();
        }
        // O primeiro resultado terminal aceite vence. Mensagens duplicadas (por
        // reentrega RabbitMQ ou execução repetida) não podem regredir/substituir
        // um estado final já aplicado.
        if (!"DISPATCHED".equals(atual.getState())) {
            System.out.println("[state] resultado duplicado ignorado: " + execId
                    + " (estado atual=" + atual.getState() + ")");
            return;
        }

        Execution novo = atual.toBuilder()
                .setState(str(msg, "state"))
                .setResultPath(str(msg, "result_path"))
                .setError(str(msg, "error"))
                .build();
        if (novo.equals(atual)) return;
        executions.put(execId, novo);
        notifyWatchers(novo);
        System.out.println("[state] " + execId + " -> " + novo.getState());
    }

    private void sendStateSnapshot(String requester) {
        JsonObject snap = new JsonObject();
        snap.addProperty("kind", "STATE_SNAP");
        snap.addProperty("target", requester);

        JsonArray tArr = new JsonArray();
        for (Task t : tasks.values()) {
            JsonObject o = new JsonObject();
            o.addProperty("id", t.def.getId());
            o.addProperty("type", t.def.getType());
            o.addProperty("interval_seconds", t.def.getIntervalSeconds());
            o.addProperty("input_dir", t.def.getInputDir());
            o.addProperty("t0", t.t0);
            o.addProperty("nextK", t.nextK);
            tArr.add(o);
        }
        snap.add("tasks", tArr);

        JsonArray eArr = new JsonArray();
        for (Execution e : executions.values()) {
            JsonObject o = new JsonObject();
            o.addProperty("exec_id", e.getExecId());
            o.addProperty("task_id", e.getTaskId());
            o.addProperty("scheduled_time", e.getScheduledTime());
            o.addProperty("state", e.getState());
            o.addProperty("result_path", e.getResultPath());
            o.addProperty("error", e.getError());
            eArr.add(o);
        }
        snap.add("executions", eArr);

        spread.broadcast(snap);
        System.out.println("[state] snapshot enviado para " + requester);
    }

    private void applyStateSnapshot(JsonObject snap) {
        tasks.clear();
        for (JsonElement el : snap.getAsJsonArray("tasks")) {
            JsonObject o = el.getAsJsonObject();
            String id = str(o, "id");
            TaskDef def = TaskDef.newBuilder()
                    .setId(id)
                    .setType(str(o, "type"))
                    .setIntervalSeconds(o.get("interval_seconds").getAsInt())
                    .setInputDir(str(o, "input_dir"))
                    .build();
            tasks.put(id, new Task(def, o.get("t0").getAsLong(), o.get("nextK").getAsLong()));
            updateLocalTaskCounter(id);
        }

        executions.clear();
        for (JsonElement el : snap.getAsJsonArray("executions")) {
            JsonObject o = el.getAsJsonObject();
            String execId = str(o, "exec_id");
            Execution e = Execution.newBuilder()
                    .setExecId(execId)
                    .setTaskId(str(o, "task_id"))
                    .setScheduledTime(o.get("scheduled_time").getAsLong())
                    .setState(str(o, "state"))
                    .setResultPath(str(o, "result_path"))
                    .setError(str(o, "error"))
                    .build();
            executions.put(execId, e);
        }

        stateSynced = true;
        System.out.println("[state] snapshot recebido e aplicado (" + tasks.size() + " tarefas, " + executions.size() + " execuções).");
        updateResultsConsumer();
    }

    private synchronized void tick() {
        if (!isLeaderWithQuorum() || spread == null) return;
        try {
            long now = System.currentTimeMillis() / 1000L;
            for (Task t : tasks.values()) {
                long k = t.nextK;
                while (t.scheduledTime(k) <= now) {
                    long scheduledTime = t.scheduledTime(k);
                    publishJobAndBroadcastDispatched(t.def, scheduledTime, true);
                    // Avança localmente após o broadcast ter sido aceite. O DISPATCHED
                    // replicado nas restantes réplicas mantém o mesmo k; no líder, a
                    // aplicação posterior da própria mensagem é idempotente.
                    k++;
                    t.nextK = k;
                }
            }
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    private String publishJobAndBroadcastDispatched(TaskDef def, long scheduledTime, boolean periodic) throws Exception {
        String execId = def.getId() + "-" + scheduledTime;

        JsonObject job = new JsonObject();
        job.addProperty("exec_id", execId);
        job.addProperty("task_id", def.getId());
        job.addProperty("type", def.getType());
        job.addProperty("scheduled_time", scheduledTime);
        job.addProperty("input_dir", def.getInputDir());

        JsonObject dispatched = new JsonObject();
        dispatched.addProperty("kind", "DISPATCHED");
        dispatched.addProperty("exec_id", execId);
        dispatched.addProperty("task_id", def.getId());
        dispatched.addProperty("scheduled_time", scheduledTime);
        dispatched.addProperty("periodic", periodic);
        // Publicar primeiro e aguardar confirmação do RabbitMQ. Se a publicação
        // falhar, não deixamos uma execução fantasma em DISPATCHED.
        // O Worker pode terminar antes do broadcast; nesse caso FINAL_STATE inclui
        // task_id/scheduled_time e permite reconstruir a execução nas réplicas.
        synchronized (publisherCh) {
            publisherCh.basicPublish(Topology.JOBS, def.getType(),
                    MessageProperties.PERSISTENT_TEXT_PLAIN,
                    gson.toJson(job).getBytes(StandardCharsets.UTF_8));
            publisherCh.waitForConfirmsOrDie(10_000);
        }

        applyDispatched(dispatched);
        spread.broadcast(dispatched);

        System.out.println("[leader] job confirmado pelo RabbitMQ e DISPATCHED difundido: " + execId);
        return execId;
    }

<<<<<<< HEAD
    public void onResultFromRabbit(String json, long deliveryTag, Channel deliveryChannel) throws Exception {
        synchronized (this) {
            if (!isLeaderWithQuorum() || spread == null) {
                if (deliveryChannel.isOpen()) deliveryChannel.basicNack(deliveryTag, false, true);
=======

    private synchronized void updateResultsConsumer() {
        boolean shouldConsume = isLeaderWithQuorum();

        try {
            if (shouldConsume && resultsConsumerTag == null) {
                synchronized (consumerCh) {
                    resultsConsumerTag = consumerCh.basicConsume(
                            Topology.RESULTS,
                            false,
                            (tag, msg) -> {
                                try {
                                    onResultFromRabbit(
                                            new String(msg.getBody(), StandardCharsets.UTF_8),
                                            msg.getEnvelope().getDeliveryTag());
                                } catch (Exception e) {
                                    System.err.println("[results] erro: " + e.getMessage());
                                    e.printStackTrace();
                                    try {
                                        synchronized (consumerCh) {
                                            consumerCh.basicNack(msg.getEnvelope().getDeliveryTag(), false, true);
                                        }
                                    } catch (Exception nackError) {
                                        System.err.println("[results] não foi possível reencaminhar a mensagem: " + nackError.getMessage());
                                    }
                                }
                            },
                            tag -> System.out.println("[results] consumidor cancelado: " + tag)
                    );
                }
                System.out.println("[results] consumidor ativado: " + spread.getReplicaName());

            } else if (!shouldConsume && resultsConsumerTag != null) {
                synchronized (consumerCh) {
                    consumerCh.basicCancel(resultsConsumerTag);
                }
                System.out.println("[results] consumidor desativado: " + spread.getReplicaName());
                resultsConsumerTag = null;
            }
        } catch (Exception e) {
            System.err.println("[results] erro ao atualizar consumidor: " + e.getMessage());
        }
    }

    public void onResultFromRabbit(String json, long deliveryTag) throws Exception {
        synchronized (this) {
            if (!isLeaderWithQuorum() || spread == null) {
                synchronized (consumerCh) {
                    consumerCh.basicNack(deliveryTag, false, true);
                }
>>>>>>> f750e8b (Finaliza melhorias de fiabilidade e canais RabbitMQ)
                return;
            }
            JsonObject r = gson.fromJson(json, JsonObject.class);
            JsonObject msg = new JsonObject();
            msg.addProperty("kind", "FINAL_STATE");
            msg.addProperty("exec_id", str(r, "exec_id"));
            msg.addProperty("task_id", str(r, "task_id"));
            if (r.has("scheduled_time")) msg.add("scheduled_time", r.get("scheduled_time"));
            msg.addProperty("state", str(r, "state"));
            msg.addProperty("result_path", str(r, "result_path"));
            msg.addProperty("error", str(r, "error"));
<<<<<<< HEAD
            // SAFE multicast antes do ACK: se o canal fechar durante failover,
            // o resultado pode ser reentregue e a aplicação é idempotente.
            spread.broadcast(msg);
        }
        if (deliveryChannel.isOpen()) deliveryChannel.basicAck(deliveryTag, false);
=======
            // Atualizar a réplica líder antes do ACK; o broadcast SAFE replica a alteração.
            applyFinalState(msg);
            spread.broadcast(msg);
        }
        synchronized (consumerCh) {
            consumerCh.basicAck(deliveryTag, false);
        }
>>>>>>> f750e8b (Finaliza melhorias de fiabilidade e canais RabbitMQ)
    }

    private void notifyWatchers(Execution e) {
        for (StreamObserver<Execution> w : watchers) {
            try {
                synchronized (w) { w.onNext(e); }
            } catch (Exception ex) {
                watchers.remove(w);
            }
        }
    }

    private static String str(JsonObject o, String k) {
        return o.has(k) && !o.get(k).isJsonNull() ? o.get(k).getAsString() : "";
    }

    private boolean ensureReady(StreamObserver<?> out) {
        if (!stateSynced) {
            out.onError(Status.UNAVAILABLE.withDescription("Réplica ainda a sincronizar estado").asRuntimeException());
            return false;
        }
        return true;
    }

    @Override
    public void registerTask(TaskDef req, StreamObserver<TaskId> out) {
        final String id;
        synchronized (this) {
            if (!ensureReady(out)) return;
            if (!Arrays.asList(Topology.TYPES).contains(req.getType()) || req.getIntervalSeconds() <= 0) {
                out.onError(Status.INVALID_ARGUMENT.withDescription("tipo inválido ou intervalo <= 0").asRuntimeException());
                return;
            }
            String prefix = spread != null ? spread.getReplicaName() : "s0";
            id = prefix + "-" + (++localTaskCounter);
            long t0 = System.currentTimeMillis() / 1000L;

            JsonObject reg = new JsonObject();
            reg.addProperty("kind", "REGISTER");
            reg.addProperty("task_id", id);
            reg.addProperty("type", req.getType());
            reg.addProperty("interval_seconds", req.getIntervalSeconds());
            reg.addProperty("input_dir", req.getInputDir());
            reg.addProperty("t0", t0);
            spread.broadcast(reg);
        }

        // Só confirmar ao cliente depois de a réplica local aplicar a mensagem
        // ordenada pelo Spread. Evita RegisterTask seguido imediatamente de
        // ListTasks/TriggerNow antes de existir estado local.
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        synchronized (this) {
            while (!tasks.containsKey(id)) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    out.onError(Status.UNAVAILABLE.withDescription(
                            "REGISTER difundido mas ainda não aplicado pela réplica local").asRuntimeException());
                    return;
                }
                try {
                    TimeUnit.NANOSECONDS.timedWait(this, remaining);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    out.onError(Status.CANCELLED.withDescription("pedido de registo interrompido").asRuntimeException());
                    return;
                }
            }
        }
        out.onNext(TaskId.newBuilder().setId(id).build());
        out.onCompleted();
    }

    @Override
    public void triggerNow(TaskId req, StreamObserver<ExecId> out) {
        synchronized (this) {
            if (!ensureReady(out)) return;
            Task t = tasks.get(req.getId());
            if (t == null) {
                out.onError(Status.NOT_FOUND.withDescription("tarefa inexistente").asRuntimeException());
                return;
            }
            long scheduledTime = System.currentTimeMillis() / 1000L;
            String execId = t.def.getId() + "-" + scheduledTime;

            JsonObject trig = new JsonObject();
            trig.addProperty("kind", "TRIGGER");
            trig.addProperty("task_id", t.def.getId());
            trig.addProperty("scheduled_time", scheduledTime);

            spread.broadcast(trig);
            out.onNext(ExecId.newBuilder().setId(execId).build());
            out.onCompleted();
        }
    }

    @Override
    public void listTasks(Empty req, StreamObserver<TaskDef> out) {
        synchronized (this) {
            if (!ensureReady(out)) return;
            for (Task t : tasks.values()) out.onNext(t.def);
            out.onCompleted();
        }
    }

    @Override
    public void listExecutions(TaskId req, StreamObserver<Execution> out) {
        synchronized (this) {
            if (!ensureReady(out)) return;
            for (Execution e : executions.values()) {
                if (e.getTaskId().equals(req.getId())) out.onNext(e);
            }
            out.onCompleted();
        }
    }

    @Override
    public void watchExecutions(Empty req, StreamObserver<Execution> out) {
        watchers.add(out);
        if (out instanceof ServerCallStreamObserver<?> serverOut) {
            serverOut.setOnCancelHandler(() -> watchers.remove(out));
        }
    }
}