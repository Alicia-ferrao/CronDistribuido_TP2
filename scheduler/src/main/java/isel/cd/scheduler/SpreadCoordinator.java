package isel.cd.scheduler;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import spread.*;

import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.util.*;

/**
 * Coordenação das réplicas do Scheduler no grupo Spread "sched".
 * - Eleição determinística: menor nome na vista atual.
 * - Quórum: pelo menos 2 réplicas na vista atual (maioria de 3).
 * - Ordem total para alterações de estado e state transfer.
 */
public class SpreadCoordinator implements BasicMessageListener {

    public interface Listener {
        void onSpreadMessage(JsonObject msg);
        void onMembershipChanged(boolean hasQuorum, String leaderName, List<String> members, boolean isNewJoiner);
    }

    private final String replicaName;
    private final String spreadDaemon; // ex.: "4803@localhost"
    private final String groupName;
    private final Listener listener;
    private final Gson gson = new Gson();

    private SpreadConnection conn;
    private SpreadGroup group;
    private boolean joinedOnce = false;

    public SpreadCoordinator(String replicaName, String spreadDaemon, String groupName, Listener listener) {
        this.replicaName = replicaName;
        this.spreadDaemon = spreadDaemon;
        this.groupName = groupName;
        this.listener = listener;
    }

    public void connectAndJoin() throws Exception {
        conn = new SpreadConnection();
        conn.connect(
                InetAddress.getByName(hostPart(spreadDaemon)),
                portPart(spreadDaemon),
                replicaName,
                false,
                true
        );
        conn.add(this);

        group = new SpreadGroup();
        group.join(conn, groupName);
    }

    public void broadcast(JsonObject payload) {
        try {
            SpreadMessage msg = new SpreadMessage();
            msg.setSafe();
            msg.addGroup(groupName);
            msg.setData(gson.toJson(payload).getBytes(StandardCharsets.UTF_8));
            conn.multicast(msg);
        } catch (SpreadException e) {
            throw new RuntimeException("Falha ao difundir mensagem no Spread", e);
        }
    }

    public void sendDirectTo(String privateGroupName, JsonObject payload) {
        try {
            SpreadMessage msg = new SpreadMessage();
            msg.setAgreed();
            msg.addGroup(privateGroupName);
            msg.setData(gson.toJson(payload).getBytes(StandardCharsets.UTF_8));
            conn.multicast(msg);
        } catch (SpreadException e) {
            throw new RuntimeException("Falha ao enviar mensagem direta no Spread", e);
        }
    }

    @Override
    public void messageReceived(SpreadMessage msg) {
        if (msg.isMembership()) {
            handleMembership(msg);
        } else if (msg.isRegular()) {
            handleRegular(msg);
        }
    }

    private void handleRegular(SpreadMessage msg) {
        String raw = new String(msg.getData(), StandardCharsets.UTF_8);
        JsonObject obj = gson.fromJson(raw, JsonObject.class);
        if (obj == null) return;
        if (msg.getSender() != null && !obj.has("_sender")) {
            obj.addProperty("_sender", msg.getSender().toString());
        }
        listener.onSpreadMessage(obj);
    }

    private void handleMembership(SpreadMessage msg) {
        MembershipInfo info = msg.getMembershipInfo();
        if (info == null || !info.isRegularMembership()) return;

        List<String> members = new ArrayList<>();
        SpreadGroup[] rawMembers = info.getMembers();
        if (rawMembers != null) {
            for (SpreadGroup g : rawMembers) {
                String name = extractReplicaName(g.toString());
                if (!members.contains(name)) {
                    members.add(name);
                }
            }
        }
        Collections.sort(members);

        boolean hasQuorum = members.size() >= 2;
        String leader = members.isEmpty() ? null : members.get(0);

        boolean isNewJoiner = !joinedOnce && members.contains(replicaName);
        if (members.contains(replicaName)) {
            joinedOnce = true;
        }

        listener.onMembershipChanged(hasQuorum, leader, members, isNewJoiner);
    }

    public String getReplicaName() {
        return replicaName;
    }

    static String extractReplicaName(String spreadGroupName) {
        if (spreadGroupName.startsWith("#")) {
            int idx = spreadGroupName.indexOf('#', 1);
            if (idx > 1) return spreadGroupName.substring(1, idx);
        }
        return spreadGroupName;
    }

    private static String hostPart(String spec) {
        int at = spec.indexOf('@');
        return at >= 0 ? spec.substring(at + 1) : "localhost";
    }

    private static int portPart(String spec) {
        int at = spec.indexOf('@');
        String portStr = at >= 0 ? spec.substring(0, at) : spec;
        return Integer.parseInt(portStr);
    }
}