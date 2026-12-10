package isel.cd.scheduler;

import com.google.gson.*;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.MessageProperties;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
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

    private final Channel rabbitCh;
    private final Gson gson = new Gson();
    private SpreadCoordinator spread;

    private final Map<String, Task> tasks = new LinkedHashMap<>();
    private final Map<String, Execution> executions = new LinkedHashMap<>();
    private final List<StreamObserver<Execution>> watchers = new CopyOnWriteArrayList<>();

    private int localTaskCounter = 0;
    private boolean hasQuorum = false;
    private String currentLeader = null;
    private boolean stateSynced = false;
    private boolean stateRequested = false;

    public SchedulerService(Channel rabbitCh) {
        this.rabbitCh = rabbitCh;
    }

    public void setSpread(SpreadCoordinator spread) {
        this.spread = spread;
    }

    public boolean isLeaderWithQuorum() {
        return stateSynced && hasQuorum && spread != null
                && spread.getReplicaName().equals(currentLeader);
    }

    public void start() {
        ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
        timer.scheduleAtFixedRate(this::tick, 1, 1, TimeUnit.SECONDS);
    }

    @Override
    public synchronized void onMembershipChanged(boolean quorum, String leader, List<String> members, boolean isNewJoiner) {
        boolean wasLeader = isLeaderWithQuorum();
        this.hasQuorum = quorum;
        this.currentLeader = leader;

        System.out.println("[spread] vista=" + members + " quorum=" + hasQuorum + " lider=" + currentLeader);

        if (!stateSynced && members.size() > 1 && !stateRequested && spread != null) {
            stateRequested = true;
            JsonObject req = new JsonObject();
            req.addProperty("kind", "STATE_REQ");
            req.addProperty("requester", spread.getReplicaName());
            spread.broadcast(req);
        } else if (!stateSynced && members.size() == 1 && members.contains(spread.getReplicaName())) {
            stateSynced = true;
        }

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
                if (stateSynced && spread != null && spread.getReplicaName().equals(currentLeader)) {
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
        System.out.println("[state] REGISTER aplicado: " + id + " (t0=" + t0 + ")");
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
            System.out.println("[state] resultado de execução desconhecida: " + execId);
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
    }

    private synchronized void tick() {
        if (!isLeaderWithQuorum() || spread == null) return;
        try {
            long now = System.currentTimeMillis() / 1000L;
            for (Task t : tasks.values()) {
                long k = t.nextK;
                while (t.scheduledTime(k) <= now) {
                    publishJobAndBroadcastDispatched(t.def, t.scheduledTime(k), true);
                    k++;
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

        synchronized (rabbitCh) {
            rabbitCh.basicPublish(Topology.JOBS, def.getType(),
                    MessageProperties.PERSISTENT_TEXT_PLAIN,
                    gson.toJson(job).getBytes(StandardCharsets.UTF_8));
        }

        JsonObject dispatched = new JsonObject();
        dispatched.addProperty("kind", "DISPATCHED");
        dispatched.addProperty("exec_id", execId);
        dispatched.addProperty("task_id", def.getId());
        dispatched.addProperty("scheduled_time", scheduledTime);
        dispatched.addProperty("periodic", periodic);
        spread.broadcast(dispatched);

        System.out.println("[leader] job publicado e DISPATCHED difundido: " + execId);
        return execId;
    }

    public void onResultFromRabbit(String json, long deliveryTag) throws Exception {
        synchronized (this) {
            if (!isLeaderWithQuorum() || spread == null) {
                synchronized (rabbitCh) {
                    rabbitCh.basicNack(deliveryTag, false, true);
                }
                return;
            }
            JsonObject r = gson.fromJson(json, JsonObject.class);
            JsonObject msg = new JsonObject();
            msg.addProperty("kind", "FINAL_STATE");
            msg.addProperty("exec_id", str(r, "exec_id"));
            msg.addProperty("state", str(r, "state"));
            msg.addProperty("result_path", str(r, "result_path"));
            msg.addProperty("error", str(r, "error"));
            spread.broadcast(msg);
        }
        synchronized (rabbitCh) {
            rabbitCh.basicAck(deliveryTag, false);
        }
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
        synchronized (this) {
            if (!ensureReady(out)) return;
            if (!Arrays.asList(Topology.TYPES).contains(req.getType()) || req.getIntervalSeconds() <= 0) {
                out.onError(Status.INVALID_ARGUMENT.withDescription("tipo inválido ou intervalo <= 0").asRuntimeException());
                return;
            }
            String prefix = spread != null ? spread.getReplicaName() : "s0";
            String id = prefix + "-" + (++localTaskCounter);
            long t0 = System.currentTimeMillis() / 1000L;

            JsonObject reg = new JsonObject();
            reg.addProperty("kind", "REGISTER");
            reg.addProperty("task_id", id);
            reg.addProperty("type", req.getType());
            reg.addProperty("interval_seconds", req.getIntervalSeconds());
            reg.addProperty("input_dir", req.getInputDir());
            reg.addProperty("t0", t0);

            spread.broadcast(reg);
            out.onNext(TaskId.newBuilder().setId(id).build());
            out.onCompleted();
        }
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
    }
}