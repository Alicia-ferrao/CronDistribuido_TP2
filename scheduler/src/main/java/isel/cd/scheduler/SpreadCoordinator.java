
package isel.cd.scheduler;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import spread.*;

import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Coordenação das réplicas do Scheduler através do Spread.
 *
 * - Eleição determinística: menor nome lexicográfico.
 * - Quórum: pelo menos duas réplicas.
 * - Comunicação com ordem segura.
 * - Transferência de estado entre réplicas.
 */
public class SpreadCoordinator implements BasicMessageListener {

    public interface Listener {

        void onSpreadMessage(JsonObject msg);

        void onMembershipChanged(
                boolean hasQuorum,
                String leaderName,
                List<String> members,
                boolean isNewJoiner
        );
    }

    private final String replicaName;
    private final String spreadDaemon;
    private final String groupName;
    private final Listener listener;

    private final Gson gson = new Gson();
    private final ElectionPolicy electionPolicy;

    private SpreadConnection conn;
    private SpreadGroup group;

    public SpreadCoordinator(
            String replicaName,
            String spreadDaemon,
            String groupName,
            Listener listener
    ) {
        this.replicaName = replicaName;
        this.spreadDaemon = spreadDaemon;
        this.groupName = groupName;
        this.listener = listener;

        this.electionPolicy = new ElectionPolicy(replicaName);
    }

    /**
     * Estabelece a ligação ao daemon Spread
     * e entra no grupo de coordenação.
     */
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

    /**
     * Difunde uma mensagem para todas as réplicas.
     */
    public void broadcast(JsonObject payload) {

        try {
            SpreadMessage msg = new SpreadMessage();

            msg.setSafe();
            msg.addGroup(groupName);

            msg.setData(
                    gson.toJson(payload).getBytes(StandardCharsets.UTF_8)
            );

            conn.multicast(msg);

        } catch (SpreadException e) {
            throw new RuntimeException(
                    "Falha ao difundir mensagem no Spread", e
            );
        }
    }

    /**
     * Envia uma mensagem para um grupo privado.
     */
    public void sendDirectTo(
            String privateGroupName,
            JsonObject payload
    ) {

        try {
            SpreadMessage msg = new SpreadMessage();

            msg.setAgreed();
            msg.addGroup(privateGroupName);

            msg.setData(
                    gson.toJson(payload).getBytes(StandardCharsets.UTF_8)
            );

            conn.multicast(msg);

        } catch (SpreadException e) {
            throw new RuntimeException(
                    "Falha ao enviar mensagem direta no Spread", e
            );
        }
    }

    /**
     * Recebe mensagens e eventos de membership.
     */
    @Override
    public void messageReceived(SpreadMessage msg) {

        if (msg.isMembership()) {
            handleMembership(msg);

        } else if (msg.isRegular()) {
            handleRegular(msg);
        }
    }

    /**
     * Processa mensagens regulares.
     */
    private void handleRegular(SpreadMessage msg) {

        String raw = new String(
                msg.getData(),
                StandardCharsets.UTF_8
        );

        JsonObject obj = gson.fromJson(raw, JsonObject.class);

        if (obj == null) {
            return;
        }

        if (msg.getSender() != null && !obj.has("_sender")) {
            obj.addProperty(
                    "_sender",
                    msg.getSender().toString()
            );
        }

        listener.onSpreadMessage(obj);
    }

    /**
     * Processa alterações na membership do grupo.
     */
    private void handleMembership(SpreadMessage msg) {

        MembershipInfo info = msg.getMembershipInfo();

        if (info == null || !info.isRegularMembership()) {
            return;
        }

        List<String> members = new ArrayList<>();

        SpreadGroup[] rawMembers = info.getMembers();

        if (rawMembers != null) {

            for (SpreadGroup member : rawMembers) {

                String rawName = member.toString();

                String extractedName =
                        ElectionPolicy.extractReplicaNameFromPrivateGroup(
                                rawName
                        );

                if (extractedName != null
                        && !extractedName.isBlank()) {

                    members.add(extractedName);
                }

                System.out.println(
                        "[DEBUG SPREAD] membro recebido: ["
                                + rawName + "]"
                );

                System.out.println(
                        "[DEBUG SPREAD] nome extraído: ["
                                + extractedName + "]"
                );
            }
        }

        ElectionPolicy.Decision decision =
                electionPolicy.evaluate(members);

        System.out.println(
                "[spread] vista=" + decision.members()
                        + " quorum=" + decision.hasQuorum()
                        + " lider=" + decision.leaderName()
        );

        listener.onMembershipChanged(
                decision.hasQuorum(),
                decision.leaderName(),
                decision.members(),
                decision.isNewJoiner()
        );
    }

    public String getReplicaName() {
        return replicaName;
    }

    /**
     * Extrai o endereço do daemon Spread.
     *
     * Exemplo: 4803@localhost
     */
    private static String hostPart(String spec) {

        int at = spec.indexOf('@');

        return at >= 0
                ? spec.substring(at + 1)
                : "localhost";
    }

    /**
     * Extrai a porta do daemon Spread.
     */
    private static int portPart(String spec) {

        int at = spec.indexOf('@');

        String portStr = at >= 0
                ? spec.substring(0, at)
                : spec;

        return Integer.parseInt(portStr);
    }
}
